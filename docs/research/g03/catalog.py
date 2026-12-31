"""Однопоточный журнал. Срез и поиск целиком выводятся из действующих решений."""

from dataclasses import dataclass, field
import re
from adapter import Fact, text


@dataclass(frozen=True)
class Decision:
    id: str
    previous: int
    op: str
    source: str
    target: str
    reason: str
    author: str
    reviewer: str


def entry(log, op, source, target, reason):
    version = len({d.id for d in log})
    return Decision(
        f"d{version + 1}", version, op, source, target, reason, "proposal", "review"
    )


def key(s):
    return " ".join(s.split())


@dataclass(frozen=True)
class Form:
    name: str
    scope: str
    target: str
    origin: str
    alias: bool


@dataclass(frozen=True)
class View:
    version: int
    forms: tuple[Form, ...]
    bindings: dict
    relations: tuple
    suspended: dict[str, Decision] = field(default_factory=dict)


def replay(log, facts):
    seen, forms, links, concepts, relations = {}, {}, {}, {}, {}
    for d in log:
        if d.id in seen:
            if d != seen[d.id]:
                raise ValueError("Изменён повтор")
            continue
        if (
            type(d.previous) is not int
            or d.previous != len(seen)
            or not all(map(text, (d.id, d.author, d.reviewer, d.reason)))
            or key(d.author) == key(d.reviewer)
        ):
            raise ValueError("Ревизия или проверяющий")
        src, dst = d.source, d.target
        if d.op == "revoke":
            if dst or src not in {*links, *relations, *forms}:
                raise ValueError("Нет действующего решения")
            if src in forms:
                if not forms[src].alias:
                    raise ValueError("В пилоте понятие неизменно")
                del forms[src]
                links = {i: p for i, p in links.items() if p[1] != src}
            else:
                links.pop(src, None)
                relations.pop(src, None)
        elif d.op == "related":
            if not {src, dst} <= concepts.keys() or src == dst:
                raise ValueError("Отношение без двух понятий")
            relations[d.id] = (src, d.op, dst)
        else:
            f = facts.get(src)
            if not (
                f
                and f.confirmed is True
                and text(f.term)
                and text(f.scope)
                and text(dst)
            ):
                raise ValueError("Нет подтверждённой опоры")
            if d.op == "concept":
                if dst in concepts:
                    raise ValueError("Повтор понятия")
                concepts[dst] = f.scope
            elif d.op == "alias":
                if concepts.get(dst) != f.scope:
                    raise ValueError("Нет понятия в области")
            elif d.op == "bind":
                if dst not in forms or any(s == src for s, _ in links.values()):
                    raise ValueError("Нет основания или уже привязано")
                form = forms[dst]
                current = View(len(seen), tuple(forms.values()), {}, ())
                if proof(current, f) != form:
                    raise ValueError("Форма не подтверждена")
                links[d.id] = (src, dst)
            else:
                raise ValueError("Операция")
            if d.op in ("concept", "alias"):
                forms[d.id] = Form(key(f.term), f.scope, dst, d.id, d.op == "alias")
        seen[d.id] = d

    # Конфликт меняет только видимость на данном срезе. Исходное решение
    # остаётся доступным для прямого отзыва до снятия конфликта.
    current = View(len(seen), tuple(forms.values()), {}, tuple(relations.values()))
    for decision, (source, witness) in links.items():
        if proof(current, facts[source]) == forms[witness]:
            current.bindings[source] = forms[witness].target
        else:
            current.suspended[source] = seen[decision]
    return current


def grams(s):
    # Для ASCII-панели. Знаки-разделители здесь намеренно теряются.
    result = set()
    for word in re.findall("[a-z0-9]+", s.lower()):
        padded = "  " + word + " "
        result.update(padded[i : i + 3] for i in range(len(word) + 1))
    return result


def similarity(a, b):
    x, y = grams(a), grams(b)
    return len(x & y) / len(x | y) if x or y else 0


def rank(view, f: Fact, arm, k):
    if arm not in ("A0", "A1", "B") or k not in (1, 3):
        raise ValueError("Метод или k")
    forms = [
        x for x in view.forms if x.scope == f.scope and (arm != "A0" or not x.alias)
    ]
    exact = {x.target for x in forms if x.name == key(f.term)}
    if exact or arm != "B":
        return [(target, 1, "name") for target in sorted(exact)[:k]]
    scores = {}
    for x in forms:
        scores[x.target] = max(scores.get(x.target, 0), similarity(f.term, x.name))
    return [
        (t, scores[t], "trgm")
        for t in sorted(scores, key=lambda t: (-scores[t], t))
        if scores[t] > 0
    ][:k]


def proof(view, f: Fact):
    """Без ранга, оценки и эталона. Основание — однозначная подтверждённая форма."""
    matches = [x for x in view.forms if x.scope == f.scope and x.name == key(f.term)]
    if f.also:
        second = [x for x in view.forms if x.scope == f.scope and x.name == key(f.also)]
        if not second:
            return None
        matches += second
    if len({x.target for x in matches}) == 1:
        return matches[0]
    return None


def accept(view, f, hits):
    witness = proof(view, f)
    if witness and witness.target in {t for t, _, _ in hits}:
        return witness.target
    return None
