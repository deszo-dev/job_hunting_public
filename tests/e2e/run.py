"""Одноразовый стенд P21. Вызывается из корня через just platform-e2e."""
from contextlib import ExitStack
import json
import os
from pathlib import Path
import secrets
import socket
import subprocess
import sys
import tempfile
import time
import urllib.request
import uuid

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "services/operations/app/tests"))
from run_o6 import NATS, POSTGRES, port

SERVICES = ("sources", "originals", "operations")
TARGET = Path(os.getenv("CARGO_TARGET_DIR", "target")).resolve() / "debug"
LOCAL = urllib.request.build_opener(urllib.request.ProxyHandler({}))


def binary(name):
    return TARGET / (name + (".exe" if os.name == "nt" else ""))


def local_port():
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return str(probe.getsockname()[1])


def ready(child, name, probe):
    for _ in range(150):
        if child.poll() is not None:
            raise RuntimeError(f"{name} завершился до ready")
        try:
            if probe():
                return
        except OSError:
            pass
        time.sleep(0.1)
    raise RuntimeError(f"{name} не готов")


def tcp(number):
    with socket.create_connection(("127.0.0.1", int(number)), 1) as sock:
        return sock.makefile("rb").readline() == b"ready\n"


def http(number, path):
    with LOCAL.open(f"http://127.0.0.1:{number}/api/{path}", timeout=2) as reply:
        return reply.status == 200


def stop(child):
    if child.poll() is None:
        child.kill()
    child.wait(timeout=10)


def migrate(pg, service):
    scripts = sorted(Path(f"services/{service}/adapters/migrations").glob("*/up.sql"))
    if not scripts:
        raise RuntimeError(f"Нет миграций {service}")
    for script in scripts:
        subprocess.run(["docker", "exec", "-i", pg, "psql", "-Xq", "-v", "ON_ERROR_STOP=1",
                        "-U", service, "-d", service, "--single-transaction", "-f", "-"],
                       input=script.read_bytes(), check=True)
    print(f"{service} migrations={len(scripts)}", flush=True)


def check_logs(logs, passwords, report):
    markers = [*passwords.values(), "postgres://", "nats://", "p21-private", "X-Amz-"]
    for name, log in logs.items():
        log.seek(0)
        raw = log.read()
        if any(marker.encode() in raw for marker in markers):
            raise RuntimeError(f"{name}: приватные данные в журнале")
        rows = [json.loads(line) for line in raw.splitlines()]
        if name in ("sources", "operations") and not any(r.get("event") == "ready" for r in rows):
            raise RuntimeError(f"{name}: отсутствует ready")
        if name == "operations":
            applied = [r for r in rows if r.get("event") == "snapshot_applied"]
            if (not applied or any(r.get("operation_id") != report["id"] for r in applied)
                    or [r.get("message_id") for r in applied] != report["events"]):
                raise RuntimeError("Operations: нет соответствия operation_id и message_id")
    print(f"operation={report['id']} snapshot_applied={len(report['events'])} log_markers=0",
          flush=True)


def phase(compose, name, passwords, registry, previous):
    compose("up", "-d", "--wait", "--wait-timeout", "100")
    pg = compose("ps", "-q", "postgres")
    pg_port = port(pg, 5432)
    nats = f"nats://127.0.0.1:{port(compose('ps', '-q', 'nats'), 4222)}"
    # Только системные настройки. Сервисы не наследуют конфигурацию рабочего стенда.
    env = {k: v for k, v in os.environ.items() if k.upper() in {
        "PATH", "HOME", "TEMP", "TMP", "TMPDIR", "SYSTEMROOT", "USERPROFILE",
        "APPDATA", "LOCALAPPDATA", "PLAYWRIGHT_BROWSERS_PATH", "COMSPEC", "PATHEXT",
    }}
    if not previous:
        for service in SERVICES:
            migrate(pg, service)
    subprocess.run([binary("examples/nats-streams")], env=dict(env, NATS_URL=nats), check=True)
    with ExitStack() as files, ExitStack() as processes:
        logs = {}
        children = []

        def launch(service, args, settings):
            logs[service] = files.enter_context(tempfile.TemporaryFile())
            child = subprocess.Popen(args, env=settings, stdout=logs[service],
                                     stderr=subprocess.STDOUT)
            children.append(child)
            processes.callback(stop, child)
            return child

        for service in SERVICES:
            key = service.upper()
            password = passwords[key + "_PASSWORD"]
            db = f"postgres://{service}:{password}@127.0.0.1:{pg_port}/{service}"
            settings = dict(env, **{key + "_DATABASE_URL": db, key + "_NATS_URL": nats,
                                    key + "_LOG_FORMAT": "json"})
            app = binary(service + "-app")
            if service == "sources":
                subprocess.run([app, "import", "-"], input=json.dumps(registry).encode(),
                               env=settings, check=True, capture_output=True, timeout=15)
            if service != "originals":
                number = local_port()
                settings[key + "_READINESS_ADDR"] = "127.0.0.1:" + number
            child = launch(service, [app], settings)
            if service != "originals":
                ready(child, service, lambda: tcp(number))
        bff = local_port()
        child = launch("bff", ["node", "apps/bff/dist/main.js"],
                       dict(env, BFF_PORT=bff, BFF_NATS_URL=nats))
        for path in ("operations/active", "storage/summary"):
            ready(child, path, lambda: http(bff, path))
        print(f"{registry['version']} ready, browser", flush=True)
        result = subprocess.run(["node", "tests/e2e/browser.ts"], env=dict(
            env, P21_NAME=name, NATS_URL=nats, BFF_PORT=bff, WEB_PORT=local_port()),
            input=json.dumps(previous).encode(), stdout=subprocess.PIPE, check=True, timeout=90)
        report = json.loads(result.stdout)
        if any(c.poll() is not None for c in children):
            raise RuntimeError("Сервис остановился во время проверки")
        processes.close()
        check_logs(logs, passwords, report)
        return report


def run():
    os.chdir(ROOT)
    name = "p21-" + uuid.uuid4().hex
    passwords = {k.upper() + "_PASSWORD": secrets.token_hex(24)
                 for k in (*SERVICES, "postgres", "telegram")}
    settings = {k: v for k, v in os.environ.items() if not k.upper().startswith("COMPOSE_")}
    settings.update(passwords, P21_NAME=name, P21_NATS=NATS, P21_POSTGRES=POSTGRES,
                    COMPOSE_DISABLE_ENV_FILE="1")

    def compose(*args):
        return subprocess.check_output(
            ["docker", "compose", "--progress", "quiet", "-p", name, "-f", "tests/e2e/compose.yaml", *args],
            env=settings, text=True).strip()

    print(f"P21 project={name}", flush=True)
    first, second = json.loads(Path("tests/e2e/registry.json").read_bytes())
    try:
        result = phase(compose, name, passwords, first, None)
        compose("down")  # сохраняем оба тома, заново определяем порты после up
        phase(compose, name, passwords, second, result)
    finally:
        compose("down", "--volumes")
    print("P21 OK")


if __name__ == "__main__":
    run()
