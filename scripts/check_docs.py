"""Проверяет локальные Markdown-ссылки и якоря заголовков в файлах Git."""

import re
import subprocess
import sys
from pathlib import Path
from urllib.parse import unquote, urlsplit

ROOT = Path(__file__).resolve().parents[1]
LINK = re.compile(r"\]\(([^)\s]+)(?:\s+\"[^\"]*\")?\)")
HEADING = re.compile(r"^#{1,6}\s+(.+)$", re.MULTILINE)


def anchors(body):
    result = set()
    for title in HEADING.findall(body):
        slug = re.sub(r"[^\w -]", "", title.lower().strip()).replace(" ", "-")
        name = slug
        index = 0
        while name in result:
            index += 1
            name = f"{slug}-{index}"
        result.add(name)
    return result


def main():
    output = subprocess.check_output(
        ["git", "ls-files", "-z", "--cached", "--others", "--exclude-standard"],
        cwd=ROOT,
    )
    files = {name for name in output.decode("utf-8").split("\0")
             if name and (ROOT / name).is_file()}
    paths = files | {p.as_posix() for name in files for p in Path(name).parents}
    docs = {name: (ROOT / name).read_text(encoding="utf-8")
            for name in files if name.endswith(".md")}
    headings = {name: anchors(body) for name, body in docs.items()}
    errors = total = 0
    for name, body in sorted(docs.items()):
        for number, line in enumerate(body.splitlines(), 1):
            for url in LINK.findall(line):
                link = urlsplit(url)
                if link.scheme or link.netloc:
                    continue
                total += 1
                path = ROOT / name
                if link.path:
                    path = path.parent / unquote(link.path)
                try:
                    target = path.resolve().relative_to(ROOT).as_posix()
                except ValueError:
                    target = None
                if target not in paths or (
                    link.fragment and unquote(link.fragment) not in headings.get(target, set())
                ):
                    print(f"{name}:{number} → {url}")
                    errors += 1
    print(f"Markdown: {len(docs)}, ссылок: {total}, ошибок: {errors}")
    return int(errors > 0)


if __name__ == "__main__":
    sys.stdout.reconfigure(encoding="utf-8")
    sys.exit(main())
