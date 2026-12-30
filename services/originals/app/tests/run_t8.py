"""T8. Запускать из корня. Каждый тест получает новый проект Compose."""
import hashlib
import os
import subprocess
import time
import uuid
from pathlib import Path


def run(test, size=None):
    env = {k: v for k, v in os.environ.items() if not k.upper().startswith(
        ("COMPOSE_", "TELEGRAM_", "TG_", "ORIGINALS_", "NATS_", "RUSTFS_", "PG"))}
    env.update(COMPOSE_DISABLE_ENV_FILE="1", RUSTFS_ACCESS_KEY=uuid.uuid4().hex[:16],
               RUSTFS_SECRET_KEY=uuid.uuid4().hex, RUST_S3_SKIP_LOCATION_CONSTRAINT="1",
               ORIGINALS_TEST_DB_PORT="0", ORIGINALS_TEST_NATS_PORT="0")
    name = "t8-" + uuid.uuid4().hex

    def compose(*args, data=None):
        return subprocess.check_output(
            ["docker", "compose", "--progress", "quiet", "-p", name,
             "-f", "services/originals/compose.test.yaml",
             "-f", "crates/file-storage/tests/compose.yaml", *args],
            env=env, input=data)

    def port(service, number):
        host, value = compose("port", service, str(number)).decode().strip().rsplit(":", 1)
        if host != "127.0.0.1" or int(value) <= 0:
            raise RuntimeError("Нужен loopback")
        return value

    def pg(*args, data=None):
        return compose("exec", "-T", "db", *args, data=data)

    def sql(db, query):
        return pg("psql", "-XqAt", "-U", "postgres", "-v", "ON_ERROR_STOP=1",
                  "-d", db, data=query.encode())

    def manifest(db):
        digest = hashlib.sha256()
        for table in ("originals", "original_contents", "original_attachments"):
            digest.update(sql(db, f"COPY (SELECT * FROM {table} ORDER BY 1) TO STDOUT"))
        return digest.digest()

    db = "originals_test"
    print(test, size or "", name, flush=True)
    try:
        compose("up", "-d", "--wait", "--wait-timeout", "120", "db", "nats", "rustfs")
        for migration in sorted(Path("services/originals/adapters/migrations").glob("*/up.sql")):
            sql(db, migration.read_text(encoding="utf8"))
        settings = dict(env, ORIGINALS_TEST_DB_PORT=port("db", 5432),
                        ORIGINALS_TEST_NATS_PORT=port("nats", 4222),
                        TEST_S3_ENDPOINT="http://127.0.0.1:" + port("rustfs", 9000))
        if size:
            settings["T8_SIZE"] = str(size)
        target = "rpc" if test == "st01_to_st04" else "attachments"
        output = subprocess.check_output(
            ["cargo", "test", "--locked", "-p", "originals-app", "--test", target,
             "--", "--ignored", "--exact", test, "--nocapture"], env=settings)
        if b"test result: ok. 1 passed;" not in output:
            raise RuntimeError(f"Не выполнен тест {test}")
        for line in output.decode().splitlines():
            if line.startswith(("T8 ", "S3 ", "PG ", "test result:")):
                print(line)
        if not size:
            return

        # После остановки писателей. Копии не покидают память и временный стенд.
        before = manifest(db)
        start = time.perf_counter()
        dump = pg("pg_dump", "-U", "postgres", "-Fc", db)
        saved = time.perf_counter()
        pg("createdb", "-U", "postgres", "restored")
        pg("pg_restore", "--exit-on-error", "-U", "postgres", "-d", "restored", data=dump)
        restored = time.perf_counter()
        if before != manifest("restored") or int(sql("restored", """
            SELECT count(DISTINCT (platform, source, external_id))
            FROM originals JOIN original_contents ON original_id=id
            WHERE hash=sha256(content) AND size=octet_length(content)
        """)) != size:
            raise RuntimeError("Расхождение после восстановления")
        print(f"PG dump_bytes={len(dump)} backup_s={saved-start:.3f} restore_s={restored-saved:.3f}")
    finally:
        compose("down", "--volumes")


if __name__ == "__main__":
    run("st01_to_st04")
    run("st05_st06")
    for count in (1000, 10000):
        run("st08", count)
