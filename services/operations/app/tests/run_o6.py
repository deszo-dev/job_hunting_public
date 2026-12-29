"""Одноразовая инфраструктура O6. Запускать из корня репозитория."""

import os
from contextlib import ExitStack
from pathlib import Path
import subprocess
import time
import urllib.request
import uuid


POSTGRES = "postgres:18.6@sha256:e3d24f6906d0760bf4da0dae872415391ededefad23fd471c47dc53b0ddf3c42"
NATS = "nats:2.15.4-alpine@sha256:fa092d225d8f01cf6a2e8dd0cb51f2dc9457a4cabc47996c18eb1c0bd79aa523"


def docker(*args):
    return subprocess.check_output(["docker", *args], text=True).strip()


def port(container, internal):
    host, number = docker("port", container, f"{internal}/tcp").rsplit(":", 1)
    if host != "127.0.0.1":
        raise RuntimeError("Ожидался локальный порт Docker")
    return int(number)


def wait_ready(postgres, monitor):
    for _ in range(120):
        if subprocess.run(
            ["docker", "exec", postgres, "pg_isready", "-q", "-h", "127.0.0.1", "-U", "o6"]
        ).returncode == 0:
            try:
                with urllib.request.urlopen(
                    f"http://127.0.0.1:{monitor}/healthz?js-enabled-only=true", timeout=1
                ) as response:
                    if response.status == 200:
                        return
            except OSError:
                pass
        time.sleep(0.25)
    raise RuntimeError("PostgreSQL или JetStream не готовы")


def run():
    name = "operations-o6-" + uuid.uuid4().hex
    print(f"O6 containers {name}-pg {name}-js", flush=True)
    with ExitStack() as cleanup:
        def start(suffix, *args):
            container = docker("run", "-d", "--name", name + suffix, *args)
            cleanup.callback(docker, "rm", "-fv", container)
            return container

        pg = start("-pg", "-p", "127.0.0.1::5432", "-e", "POSTGRES_USER=o6",
                   "-e", "POSTGRES_PASSWORD=o6-test", POSTGRES)
        js = start("-js", "-p", "127.0.0.1::4222", "-p", "127.0.0.1::8222",
                   NATS, "-js", "-sd", "/data", "-m", "8222", "--name", name)
        wait_ready(pg, port(js, 8222))
        migrations = Path(__file__).resolve().parents[2] / "adapters/migrations"
        for sql in sorted(migrations.glob("*/up.sql")):
            subprocess.run(
                ["docker", "exec", "-i", pg, "psql", "-X", "-v", "ON_ERROR_STOP=1", "-U", "o6"],
                input=sql.read_bytes(), check=True,
            )
        inherited = {k: v for k, v in os.environ.items() if not k.upper().startswith("OPERATIONS_")}
        env = dict(inherited, NATS_URL=f"nats://127.0.0.1:{port(js, 4222)}",
                   NATS_STREAM_BYTES="67108864", O6_SERVER=name, O6_PG_PORT=str(port(pg, 5432)))
        subprocess.run(["cargo", "run", "--locked", "-p", "messaging", "--example", "nats-streams"],
                       check=True, env=env)
        subprocess.run(["cargo", "test", "--locked", "-p", "operations-app", "--test", "o6",
                        "--", "--ignored", "--nocapture"], check=True, env=env)


if __name__ == "__main__":
    run()
