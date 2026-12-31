"""Условный вход. Вся опора — блок синтетического документа, включая дерево."""

import json
import sys
from dataclasses import asdict, dataclass
from hashlib import sha256
from pathlib import Path
from types import MappingProxyType

# G-04 загружает соседний cover абсолютным импортом.
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "g04"))
try:
    import experiment as g4
finally:
    sys.path.pop(0)


@dataclass(frozen=True)
class Fact:
    term: str
    mode: str = "required"
    limit: tuple = ()
    scope: str = "tech"
    confirmed: bool = True
    also: str = ""  # В самом блоке явно указано второе имя.


@dataclass(frozen=True)
class Offer:
    name: str
    kind: str
    facts: tuple[Fact, ...]
    roots: tuple
    rev: int = 1


@dataclass(frozen=True)
class Evidence:
    body: bytes
    digest: str
    start: int
    end: int


def block(row):
    return (
        "Блок " + json.dumps(asdict(row), ensure_ascii=False, sort_keys=True)
    ).encode()


def freeze(rows):
    body = bytearray()
    spans = {}
    for row in rows:
        if row.name in spans:
            raise ValueError("Повтор оффера")
        start = len(body)
        body.extend(block(row))
        spans[row.name] = (start, len(body))
        body.extend(b"\n")
    data = bytes(body)
    digest = sha256(data).hexdigest()
    return MappingProxyType(
        {name: Evidence(data, digest, *span) for name, span in spans.items()}
    )


def text(value):
    return isinstance(value, str) and bool(value.strip())


def tree(node, leaf):
    if type(node) is int:
        return leaf(node)
    if isinstance(node, tuple) and node:
        op, *args = node
        if op in ("or", "and") and len(args) >= 2:
            return {op: [tree(x, leaf) for x in args]}
        if op == "not" and len(args) == 1:
            return {op: tree(args[0], leaf)}
        if op == "if" and len(args) == 2 and text(args[0]):
            return {op: [args[0], tree(args[1], leaf)]}
    raise ValueError("Неполная структура")


def valid(row, snapshot):
    e = snapshot.get(row.name)
    if not (
        e
        and 0 <= e.start < e.end <= len(e.body)
        and sha256(e.body).hexdigest() == e.digest
        and e.body[e.start : e.end] == block(row)
        and text(row.name)
        and type(row.rev) is int
        and row.rev > 0
        and row.kind in ("vacancy", "project")
        and isinstance(row.facts, tuple)
        and row.facts
        and isinstance(row.roots, tuple)
    ):
        return False
    seen = []
    try:
        for root in row.roots:
            tree(root, seen.append)
    except ValueError:
        return False
    if sorted(seen) != list(range(len(row.facts))):
        return False
    for i, f in enumerate(row.facts):
        if not (
            isinstance(f, Fact)
            and f.confirmed is True
            and text(f.term)
            and text(f.scope)
            and (f.also == "" or text(f.also))
            and (f.mode == "required" or (f.mode == "optional" and i in row.roots))
        ):
            return False
        if f.limit != () and not (
            isinstance(f.limit, tuple)
            and len(f.limit) == 3
            and f.limit[0] in (">=", "=", "<=")
            and type(f.limit[1]) is int
            and f.limit[1] >= 0
            and text(f.limit[2])
        ):
            return False
    return True


def export(row, links):
    """После valid. None блокирует весь оффер, включая частично разобранный."""
    if not links or len(links) != len(row.facts) or not all(links):
        return g4.Offer(row.name, row.kind, ({"unknown": None},))
    required, details, optional = [], [], []

    def scoped(i):
        limit = row.facts[i].limit
        return {"concept": links[i], "limit": list(limit)} if limit else links[i]

    for root in row.roots:
        if type(root) is not int:
            required.append(tree(root, scoped))
            continue
        fact = row.facts[root]
        if fact.mode == "optional":
            optional.append(scoped(root))
            continue
        required.append(links[root])
        if fact.limit:
            details.append(
                json.dumps(
                    [links[root], *fact.limit],
                    ensure_ascii=False,
                    separators=(",", ":"),
                )
            )
    return g4.Offer(
        row.name, row.kind, tuple(required), tuple(details), tuple(optional)
    )
