"""Создать четыре пакета сервиса из корня workspace."""

import argparse
import json
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import tomllib

ROOT = Path(__file__).resolve().parents[2]
TEMPLATE = ROOT / "templates/rust-service/skeleton"
LAYERS = ("domain", "application", "adapters", "app")


def main():
    sys.stdout.reconfigure(encoding="utf-8")
    sys.stderr.reconfigure(encoding="utf-8")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("name", help="например, sample-worker")
    name = parser.parse_args().name
    if not re.fullmatch(r"[a-z][a-z0-9]*(?:-[a-z0-9]+)*", name) or len(name) > 64:
        parser.error("Ожидается имя из строчных латинских букв, цифр и дефисов")
    if re.fullmatch(r"con|prn|aux|nul|com[1-9]|lpt[1-9]", name):
        parser.error("Имя зарезервировано в Windows")

    if Path.cwd().resolve() != ROOT:
        parser.error("Запустите генератор из корня той же копии job_hunting")
    destination = Path("services") / name
    if not TEMPLATE.is_dir() or not destination.parent.is_dir() or not Path("Cargo.toml").is_file():
        parser.error("Запустите скрипт из корня job_hunting")
    if destination.exists():
        parser.error(f"Каталог {destination} уже существует")

    metadata = subprocess.check_output(["cargo", "metadata", "--no-deps", "--format-version=1"])
    existing = {p["name"].replace("_", "-") for p in json.loads(metadata)["packages"]}
    if existing.intersection(f"{name}-{layer}" for layer in LAYERS):
        parser.error("Имя пакета уже занято")

    manifest = Path("Cargo.toml")
    original = manifest.read_bytes()
    member = f"services/{name}/*"
    updated = original.replace(b"members = [", f'members = ["{member}", '.encode(), 1)
    members = tomllib.loads(original.decode())["workspace"]["members"]
    if tomllib.loads(updated.decode())["workspace"]["members"] != [member, *members]:
        parser.error("Не удалось добавить сервис в список members")

    crate = name.replace("-", "_")
    with tempfile.TemporaryDirectory(dir="services") as temp:
        service = Path(temp) / name
        for source in TEMPLATE.rglob("*"):
            if source.suffix not in (".rs", ".toml"):
                continue
            target = service / source.relative_to(TEMPLATE)
            target.parent.mkdir(parents=True, exist_ok=True)
            body = source.read_text(encoding="utf-8")
            body = body.replace("__service__", name).replace("__crate__", crate)
            target.write_text(body.replace("__PREFIX__", crate.upper()), encoding="utf-8")
        # Длина имени меняет переносы строк. Форматируем только новые пакеты.
        sources = [*service.glob("*/src/lib.rs"), service / "app/src/main.rs",
                   *service.glob("*/tests/*.rs")]
        subprocess.run(["rustfmt", "--edition", "2024", *sources], check=True)
        service.rename(destination)
    manifest.write_bytes(updated)
    print(f"Создан {destination}. Обновите Cargo.lock командой cargo build -p {name}-app")


if __name__ == "__main__":
    main()
