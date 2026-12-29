"""Из корня checkout после pnpm --filter bff... build. Только одноразовые ресурсы."""
from contextlib import ExitStack
import json
import os
import urllib.error
import urllib.request
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import uuid

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "services/operations/app/tests"))
from run_o6 import POSTGRES, NATS, docker, port, wait_ready


def local_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return str(s.getsockname()[1])


def stop(process):
    if process.poll() is None:
        process.kill()
    process.wait(timeout=10)


def run():
    os.chdir(ROOT)
    env = {k: v for k, v in os.environ.items()
           if not k.upper().startswith(("OPERATIONS_", "ORIGINALS_", "BFF_", "NATS_"))}
    subprocess.run(["cargo", "build", "--locked", "-p", "operations-app", "-p", "originals-app"],
                   env=env, check=True)
    target = Path(env.get("CARGO_TARGET_DIR", "target")) / "debug"
    name = "bff-p19-" + uuid.uuid4().hex
    with ExitStack() as cleanup:
        def start(*args):
            container = docker("run", "-d", *args)
            cleanup.callback(docker, "rm", "-fv", container)
            return container

        def process(args, output, **settings):
            child = subprocess.Popen(args, env=dict(env, **settings), stdout=output,
                                     stderr=subprocess.STDOUT)
            cleanup.callback(stop, child)
            return child

        pg = start("-p", "127.0.0.1::5432", "-e", "POSTGRES_USER=o6",
                   "-e", "POSTGRES_PASSWORD=o6-test", POSTGRES)
        js = start("-p", "127.0.0.1::4222", "-p", "127.0.0.1::8222",
                   NATS, "-js", "-sd", "/data", "-m", "8222", "--name", name)
        wait_ready(pg, port(js, 8222))
        nats = f"nats://127.0.0.1:{port(js, 4222)}"
        db = f"postgres://o6:o6-test@127.0.0.1:{port(pg, 5432)}"
        for service in ("operations", "originals"):
            docker("exec", pg, "createdb", "-U", "o6", service)
            for sql in sorted(Path(f"services/{service}/adapters/migrations").glob("*/up.sql")):
                subprocess.run(["docker", "exec", "-i", pg, "psql", "-Xq", "-v", "ON_ERROR_STOP=1",
                                "-U", "o6", "-d", service], input=sql.read_bytes(), check=True)
        subprocess.run(["cargo", "run", "--locked", "-p", "messaging", "--example", "nats-streams"],
                       env=dict(env, NATS_URL=nats), check=True)
        log = cleanup.enter_context(tempfile.TemporaryFile())
        http = local_port()
        bff = process(["node", "apps/bff/dist/main.js"], log, BFF_NATS_URL=nats,
                      BFF_PORT=http, BFF_RPC_TIMEOUT_MS="1000")
        for service in ("operations", "originals"):
            app = process([str(target / (service + "-app" + (".exe" if os.name == "nt" else "")))],
                          None, **{service.upper() + "_DATABASE_URL": f"{db}/{service}",
                                   service.upper() + "_NATS_URL": nats,
                                   "OPERATIONS_READINESS_ADDR": "127.0.0.1:" + local_port()})
            subprocess.run(["node", "apps/bff/test/live.mjs", service, nats, name, http],
                           env=env, check=True, timeout=60)
            assert app.poll() is None and bff.poll() is None
            stop(app)
        docker("stop", "--time", "2", js)
        try:
            urllib.request.urlopen(f"http://127.0.0.1:{http}/api/storage/summary", timeout=4)
        except urllib.error.HTTPError as response:
            assert response.code == 503, response.code
            diagnostic = json.load(response)
            assert diagnostic["code"] == "UNAVAILABLE"
        else:
            raise AssertionError("Ожидалась ошибка недоступного брокера")
        stop(bff)
        log.seek(0)
        output = log.read()
        assert b"Nest application successfully started" in output
        entries = [json.loads(line) for line in output.splitlines()]
        matching = [row for row in entries if row.get("request_id") == diagnostic["request_id"]]
        assert len(matching) == 1
        entry = matching[0]
        assert (entry["event"], entry["status"], entry["code"]) == ("http_error", 503, "UNAVAILABLE")
        assert not set(entry).intersection(("req", "res", "err", "url", "headers", "body"))
        for marker in (b"p19-private", b"X-Amz-", b"nats://", b"postgres://", b"o6-test"):
            assert marker not in output
        print("BFF HTTP + Core NATS + Operations + Original Storage OK, log markers=0")


if __name__ == "__main__":
    run()
