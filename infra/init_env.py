"""Создать локальные реквизиты один раз, не перезаписывая файл."""
import os
from pathlib import Path
from secrets import token_hex


def owner_only(path, flags):
    return os.open(path, flags, 0o600)


template = Path(__file__).with_name(".env.example")
with open(template.with_name(".env"), "x", encoding="ascii", opener=owner_only) as output:
    for line in template.read_text().splitlines():
        name = line.split("=")[0]
        value = token_hex(10 if name == "RUSTFS_ACCESS_KEY" else 24)
        print(f"{name}={value}", file=output)
