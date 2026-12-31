"""Privacy and secret scanner for G-02 public artifacts.

Pure Python 3.11 standard library. Reports ONLY relative file path, line number,
and violation kind — never prints matched sensitive text.
"""
from __future__ import annotations

import argparse
import json
import re
from pathlib import Path
from typing import Any

WORD_RE = re.compile(r"[0-9A-Za-zА-Яа-яЁё_+#.]+")
RULES: list[tuple[str, re.Pattern[str]]] = [
    ("local_path", re.compile(r"(?:(?<![A-Za-z0-9])[A-Za-z]:[\\/][^\s\"'<>]{2,}|(?<![A-Za-z0-9:])/(?:Users|home)/[^\s\"'<>]{2,})")),
    ("email", re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}")),
    ("phone", re.compile(r"(?<!\d)(?:\+7|8)[\s(-]*\d{3}[\s)-]*\d{3}[\s-]*\d{2}[\s-]*\d{2}(?!\d)")),
    ("telegram_url", re.compile(r"(?:https?://)?(?:t\.me|telegram\.me)/[A-Za-z0-9_+/-]+", re.IGNORECASE)),
    ("hh_url", re.compile(r"(?:https?://)?(?:[a-z]+\.)?hh\.ru/vacancy/\d+", re.IGNORECASE)),
    ("real_dev_id", re.compile(r"\b(?:HH|TG)-\d{3}\b")),
    ("secret_token", re.compile(r"\b(?:sk-[A-Za-z0-9]{16,}|ghp_[A-Za-z0-9]{20,}|AKIA[0-9A-Z]{16}|AIza[0-9A-Za-z_-]{20,})\b")),
]

TEXT_EXTS = {".md", ".py", ".json", ".jsonl", ".txt", ".yaml", ".yml", ".toml"}


def _word_ngrams(text: str, n: int = 6) -> set[tuple[str, ...]]:
    words = [w.lower() for w in WORD_RE.findall(text)]
    if len(words) < n:
        return set()
    return {tuple(words[i : i + n]) for i in range(len(words) - n + 1)}


def _load_forbidden_ngrams(corpus_path: Path, n: int = 6) -> set[tuple[str, ...]]:
    ngrams: set[tuple[str, ...]] = set()
    for line in corpus_path.read_text(encoding="utf-8").splitlines():
        if not line.strip():
            continue
        rec = json.loads(line)
        text = rec.get("text") or ""
        ngrams.update(_word_ngrams(text, n=n))
    return ngrams


def scan_directory(
    repo_dir: Path,
    forbidden_corpus: Path | None = None,
    ngram_size: int = 6,
) -> list[dict[str, Any]]:
    findings: list[dict[str, Any]] = []
    forbidden_ngrams = _load_forbidden_ngrams(forbidden_corpus, n=ngram_size) if forbidden_corpus else set()

    for path in sorted(repo_dir.rglob("*")):
        if not path.is_file():
            continue
        if "__pycache__" in path.parts or path.suffix.lower() not in TEXT_EXTS:
            continue
        rel = path.relative_to(repo_dir).as_posix()
        content = path.read_text(encoding="utf-8", errors="replace")
        for lineno, line in enumerate(content.splitlines(), 1):
            for kind, pat in RULES:
                if pat.search(line):
                    findings.append({"file": rel, "line": lineno, "kind": kind})
            if forbidden_ngrams:
                line_ngrams = _word_ngrams(line, n=ngram_size)
                if line_ngrams & forbidden_ngrams:
                    findings.append({"file": rel, "line": lineno, "kind": "forbidden_ngram_overlap"})
    return findings


def _main() -> int:
    parser = argparse.ArgumentParser(description="Scan public research directory for PII, secrets, local paths, and real-corpus overlaps")
    parser.add_argument("--repo-dir", type=Path, required=True)
    parser.add_argument("--forbidden-corpus", type=Path, default=None)
    parser.add_argument("--ngram-size", type=int, default=6)
    args = parser.parse_args()

    findings = scan_directory(args.repo_dir, forbidden_corpus=args.forbidden_corpus, ngram_size=args.ngram_size)
    print(json.dumps({
        "ok": len(findings) == 0,
        "finding_count": len(findings),
        "findings": findings[:50],
    }, sort_keys=True))
    return 0 if not findings else 1


if __name__ == "__main__":
    raise SystemExit(_main())
