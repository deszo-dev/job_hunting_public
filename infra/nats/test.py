"""Проверка на двух запусках отдельного локального NATS."""
import os
from pathlib import Path
import socket
import subprocess
import tempfile
import time


def phase(directory, name):
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        port = listener.getsockname()[1]
    env = dict(os.environ, NATS_URL=f"nats://127.0.0.1:{port}", PHASE=name)
    with subprocess.Popen([
        "nats-server", "-js", "-sd", directory, "-a", "127.0.0.1", "-p", str(port)
    ]) as server:
        try:
            for _ in range(100):
                if server.poll() is not None:
                    raise RuntimeError("NATS завершился при запуске")
                try:
                    with socket.create_connection(("127.0.0.1", port), timeout=1):
                        break
                except OSError:
                    time.sleep(0.1)
            else:
                raise TimeoutError("NATS не готов")
            if name == "before":
                for _ in range(2):
                    subprocess.run(["cargo", "run", "--locked", "-p", "messaging",
                                    "--example", "nats-streams"], env=env, check=True)
            subprocess.run(["cargo", "test", "--locked", "-p", "messaging", "--test",
                            "nats", "--", "--ignored", "--nocapture"], env=env, check=True)
        finally:
            server.terminate()
            server.wait(timeout=10)


if __name__ == "__main__":
    os.chdir(Path(__file__).resolve().parents[2])
    with tempfile.TemporaryDirectory(prefix="messaging-") as data:
        phase(data, "before")
        phase(data, "after")
