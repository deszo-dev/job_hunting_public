"""Из корня проекта. T4 по умолчанию, либо TEST_T5, TEST_T6, TEST_RATE или TEST_PROFILE = 1."""
import os
import socket
import subprocess
import time
import uuid
from contextlib import ExitStack
from pathlib import Path

POSTGRES = "postgres:18.6@sha256:e3d24f6906d0760bf4da0dae872415391ededefad23fd471c47dc53b0ddf3c42"
NATS = "nats:2.15.4-alpine@sha256:fa092d225d8f01cf6a2e8dd0cb51f2dc9457a4cabc47996c18eb1c0bd79aa523"


def docker(*args, data=None):
    return subprocess.check_output(["docker", *args], input=data).decode().strip()


def port(container, internal):
    host, number = docker("port", container, str(internal)).rsplit(":", 1)
    if host != "127.0.0.1":
        raise RuntimeError("Ожидался loopback")
    return int(number)


def run():
    name = "telegram-t4-" + uuid.uuid4().hex
    env = {k: v for k, v in os.environ.items()
           if not k.upper().startswith(("TG_", "TELEGRAM_", "OPERATIONS_", "SOURCES_", "NATS_", "ORIGINALS_"))}
    packages = ["-p", "operations-app", "-p", "sources-app", "-p", "originals-app"]
    subprocess.run(["cargo", "build", "--locked", *packages],
                   check=True, env=env)
    with ExitStack() as cleanup:
        def start(suffix, *args):
            container = docker("run", "-d", "--name", name + suffix, *args)
            cleanup.callback(docker, "rm", "-fv", container)
            return container

        print(name, flush=True)
        pg = start("-pg", "-p", "127.0.0.1::5432", "-e", "POSTGRES_PASSWORD=t4-test", POSTGRES)
        js = start("-js", "-p", "127.0.0.1::4222", NATS, "-js", "--name", name)
        for _ in range(120):
            if subprocess.run(["docker", "exec", pg, "pg_isready", "-q", "-h", "127.0.0.1",
                               "-U", "postgres"]).returncode == 0:
                break
            time.sleep(0.25)
        else:
            raise RuntimeError("PostgreSQL не готов")
        env.update(NATS_URL=f"nats://127.0.0.1:{port(js, 4222)}", T4_SERVER=name, T5_PG=name + "-pg")
        profile = env.get("TEST_PROFILE") == "1"
        bulk = env.get("TEST_THROUGHPUT")
        t6 = env.get("TEST_T6") == "1" or profile or bool(bulk)
        if t6:
            storage_js = start("-storage-js", "-p", "127.0.0.1::4222", NATS)
            env["T6_STORAGE_NATS"] = f"nats://127.0.0.1:{port(storage_js, 4222)}"
            access, secret = uuid.uuid4().hex[:16], uuid.uuid4().hex
            s3 = start("-s3", "-p", "127.0.0.1::9000", "-e", f"RUSTFS_ACCESS_KEY={access}",
                       "-e", f"RUSTFS_SECRET_KEY={secret}", "-e", "RUSTFS_CONSOLE_ENABLE=false",
                       "rustfs/rustfs:1.1.0@sha256:2b7ab5b97481d4670de29826b09999ec809ad94e1825cec39642023477742620")
            for _ in range(90):
                if subprocess.run(["docker", "exec", s3, "curl", "-fs", "http://127.0.0.1:9000/health/ready"],
                                  stdout=subprocess.DEVNULL).returncode == 0:
                    break
                time.sleep(0.5)
            else:
                raise RuntimeError("RustFS не готов")
            env.update(ORIGINALS_S3_ENDPOINT=f"http://127.0.0.1:{port(s3, 9000)}",
                       ORIGINALS_S3_ACCESS_KEY=access, ORIGINALS_S3_SECRET_KEY=secret,
                       ORIGINALS_S3_BUCKET="files-" + uuid.uuid4().hex,
                       RUST_S3_SKIP_LOCATION_CONSTRAINT="1")
        sql = ["exec", "-i", pg, "psql", "-X", "-v", "ON_ERROR_STOP=1", "-U"]
        for service in ("operations", "sources", "telegram", "originals"):
            docker(*sql, "postgres", data=f"""
                CREATE ROLE {service} LOGIN PASSWORD 't4';
                CREATE DATABASE {service} OWNER {service};
                REVOKE ALL ON DATABASE {service} FROM PUBLIC;
            """.encode())
            for migration in sorted(Path(f"services/{service}/adapters/migrations").glob("*/up.sql")):
                docker(*sql, service, data=migration.read_bytes())
            key = service.upper()
            env[key + "_DATABASE_URL"] = f"postgres://{service}:t4@127.0.0.1:{port(pg, 5432)}/{service}"
            env[key + "_NATS_URL"] = env["NATS_URL"]
            with socket.socket() as sock:
                sock.bind(("127.0.0.1", 0))
                env[key + "_READINESS_ADDR"] = f"127.0.0.1:{sock.getsockname()[1]}"
        subprocess.run(["cargo", "run", "--locked", "-p", "messaging", "--example", "nats-streams"],
                       check=True, env=env)
        test = "history::history" if os.environ.get("TEST_T5") == "1" else "synthetic_load"
        if bulk:
            if bulk not in ("0", "3", "restart", "serial", "window"):
                raise ValueError("TEST_THROUGHPUT")
            test = "history::attachments::throughput::bulk"
            env["TELEGRAM_RPC_INTERVAL_SECONDS"] = "3" if bulk == "3" else "0"
            log = Path(env["BENCH_DIR"]).resolve() / f"{name}-{bulk}.jsonl"
            log.parent.mkdir(parents=True, exist_ok=True)
            log.touch(exist_ok=False)
            env["BENCH_LOG"] = str(log)
        elif profile:
            test = "history::attachments::profile"
            env["TELEGRAM_RPC_INTERVAL_SECONDS"] = "3"
        elif env.get("TEST_RATE") == "1":
            test = "history::pacing_checkpoint"
        elif t6:
            test = "history::attachments::s9"
        subprocess.run(["cargo", "test", "--locked", "-p", "telegram-app", "--test", "load",
                        "--", "--exact", test, "--ignored", "--nocapture"], check=True, env=env)
        if bulk == "serial":
            # Вход только от собственного синтетического теста, в том же новом контейнере.
            # Печатаем только числовые агрегаты после сверки обоих проходов.
            import json
            script = Path(__file__).with_name("throughput.sql").read_text(encoding="utf8")
            migration = Path("services/originals/adapters/migrations/2026-12-28-000053_originals/up.sql")
            fixture = log.with_suffix(".ndjson")
            rows = fixture.read_text(encoding="utf8").splitlines()
            if len(rows) != 10_000 or any("\\" in line or not line.startswith("{") for line in rows):
                raise RuntimeError("invalid synthetic COPY input")
            first, second = script.split("-- RECONNECT")
            first = first.replace("-- MIGRATION", migration.read_text(encoding="utf8"))
            docker(*sql, "postgres", "-qAt", data=first.replace("-- FIXTURE", "\n".join(rows)).encode())
            output = docker(*sql, "postgres", "-qAt", data=second.encode()).splitlines()
            if len(output) != 4:
                raise RuntimeError("missing batch results")
            with log.open("a", encoding="utf8") as report:
                for line in output:
                    sample = json.loads(line)
                    print("bench", json.dumps(sample))
                    print(json.dumps(sample), file=report)
                report.flush()
                os.fsync(report.fileno())
            fixture.unlink()
        if t6 or test == "history::pacing_checkpoint":
            return
        if test == "history::history":
            states = docker(*sql, "telegram", "-Atc", """
                SELECT state, count(*) FROM telegram_load GROUP BY state ORDER BY state
            """)
            print(states)
            expected = ["completed|10", "failed|2", "interrupted|2", "partial|4"]
            if states.splitlines() != expected:
                raise RuntimeError("Не пройдены все сценарии T5")
            return
        report = docker(*sql, "telegram", "-Atc", """
            SELECT registry_version, state, jsonb_array_length(report), processed
            FROM telegram_load WHERE state <> 'prevented' ORDER BY accepted_at
        """)
        print(report)
        if report.splitlines() != ["a|completed|2|2", "b|interrupted|1|0", "b|completed|1|1", "b|failed|1|0"]:
            raise RuntimeError("Неверный отчёт исполнителя")


if __name__ == "__main__":
    run()
