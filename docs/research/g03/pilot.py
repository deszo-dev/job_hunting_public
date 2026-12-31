"""Синтетический G-02 → G-03 → G-04. Вход фиксирован, параметр — каталог вывода."""

import argparse
from dataclasses import asdict
from hashlib import sha256
from itertools import combinations
import json
from pathlib import Path

from adapter import export, freeze, g4, valid
from catalog import accept, entry, proof, rank, replay
from panel import HISTORY, ALIAS, QUERIES, GOLD, offer


def metrics(rows):
    positives = sum(t is not None for t, _, _ in rows)
    returned = sum(len(hits) for _, hits, _ in rows)
    found = sum(t in hits for t, hits, _ in rows if t is not None)
    linked = sum(choice is not None for _, _, choice in rows)
    correct = sum(choice == t for t, _, choice in rows if t is not None)
    null_hints = sum(bool(hits) for t, hits, _ in rows if t is None)
    merged = split = actual = expected = 0
    for (a, _, x), (b, _, y) in combinations(rows, 2):
        same = a is not None and a == b
        together = x is not None and x == y
        merged += together and not same
        split += same and not together
        actual += together
        expected += same
    return dict(
        candidate=[found, returned, positives],
        accepted=[correct, linked, positives],
        merge=[merged, actual],
        split=[split, expected],
        unresolved=len(rows) - linked,
        null_hints=[null_hints, len(rows) - positives],
    )


def ref(row, i):
    return f"{row.name}@{row.rev}/{i}"


def seed():
    log = ()
    for row in HISTORY:
        log += (
            entry(log, "concept", ref(row, 0), row.name, "Подтверждённое наблюдение"),
        )
    log += (entry(log, "alias", ref(ALIAS, 0), "k", "Два имени в одной опоре"),)
    log += (entry(log, "related", "pg", "sql", "Смежные понятия"),)
    return log


def trial(arm, k, facts, log):
    view = replay(log, facts)
    trace = {}
    choices = {}
    additions = []
    exports = []
    for row in QUERIES:
        links = []
        for i, f in enumerate(row.facts):
            name = ref(row, i)
            hits = rank(view, f, arm, k) if name in facts else []
            target = accept(view, f, hits) if hits else None
            reason = (
                "invalid"
                if name not in facts
                else "no_match"
                if not hits
                else "unverified"
            )
            if target is not None:
                witness = proof(view, f)
                reason = (
                    "explicit"
                    if witness.name != " ".join(f.term.split())
                    else "alias"
                    if witness.alias
                    else "exact"
                )
                additions.append(
                    entry(log + tuple(additions), "bind", name, witness.origin, reason)
                )
            links.append(target)
            trace[name] = dict(hits=hits, target=target, reason=reason)
        choices[row.name] = links
        exports.append(export(row, links))
    final = replay(log + tuple(additions), facts)
    if final.bindings != {
        name: x["target"] for name, x in trace.items() if x["target"]
    }:
        raise ValueError("Ошибка повторного применения")
    groups = {}
    for kind in ("vacancy", "project"):
        result = g4.evaluate(exports, kind, "base", "F1")
        groups[kind] = {
            field: result[field] for field in ("offers", "excluded", "profiles")
        }
    return dict(
        version=view.version,
        trace=trace,
        choices=choices,
        decisions=[asdict(d) for d in additions],
        g04=groups,
        projection=[asdict(x) for x in exports],
    )


def score(runs):
    # Эталон открываем после всех решений. Один остаток A1 на обе глубины.
    truth = {
        ref(row, i): target
        for row in QUERIES
        for i, target in enumerate(GOLD[row.name])
    }
    baseline = runs["A1/3"]["trace"]
    for run in runs.values():
        if truth.keys() != run["trace"].keys():
            raise ValueError("Неполная панель")
        rows = {
            name: (truth[name], [hit[0] for hit in x["hits"]], x["target"])
            for name, x in run["trace"].items()
        }
        run["all"] = metrics(list(rows.values()))
        run["rest"] = metrics(
            [r for n, r in rows.items() if baseline[n]["target"] is None]
        )


def digest(obj):
    return sha256(
        json.dumps(obj, ensure_ascii=False, sort_keys=True).encode()
    ).hexdigest()


def rollback(log, facts, snap):
    """Отдельная ветка ошибки рецензента. Никогда не участвует в сравнении."""
    stable = "base@1/0"
    disputed = "controls@1/1"

    def observe(prefix):
        view = replay(prefix, facts)
        return dict(
            version=view.version,
            index=digest([asdict(f) for f in view.forms]),
            evidence=sha256(snap["controls"].body).hexdigest(),
            stable=view.bindings[stable],
            choice=view.bindings.get(disputed),
            hits=rank(view, facts[disputed], "A1", 3),
        )

    py = proof(replay(log, facts), facts[stable])
    before = log + (entry(log, "bind", stable, py.origin, "Точная форма"),)
    mistake = entry(before, "alias", "mistake@1/0", "java", "Внесённая ошибка JavaFX")
    wrong = before + (mistake,)
    wrong += (entry(wrong, "bind", disputed, mistake.id, "Ошибочный алиас"),)
    after = wrong + (entry(wrong, "revoke", mistake.id, "", "Отмена ошибки"),)
    states = [observe(x) for x in (before, wrong, after)]
    if (
        observe(after[: len(wrong)]) != states[1]
        or replay(before, facts).forms != replay(after, facts).forms
    ):
        raise ValueError("Ошибка исторического среза")
    return states, [asdict(d) for d in after[len(log) :]]


def run():
    rows = (*HISTORY, ALIAS, *QUERIES, offer("mistake", "JavaFX"))
    snap = freeze(rows)
    facts = {
        ref(r, i): f for r in rows if valid(r, snap) for i, f in enumerate(r.facts)
    }
    log = seed()
    runs = {
        f"{arm}/{k}": trial(arm, k, facts, log)
        for arm in ("A0", "A1", "B")
        for k in (1, 3)
    }
    score(runs)
    events = [asdict(d) for d in log]
    states, edits = rollback(log, facts, snap)
    return dict(
        inputs=[asdict(row) for row in rows],
        gold=GOLD,
        log=events,
        rollback=states,
        corrections=edits,
        runs=runs,
        spans={n: [e.start, e.end] for n, e in snap.items()},
        manifest=dict(
            rules="synthetic/2",
            version=len(log),
            input=snap[ALIAS.name].digest,
            log=digest(events),
            gold=digest(GOLD),
            result=digest([runs, states, edits]),
        ),
    )


def ratio(n, d):
    return f"{n}/{d}" if d else "—"


def markdown(report):
    lines = [
        "# G-03. Синтетическая панель",
        "",
        "Дроби приведены без сокращения. Прочерк означает нулевой знаменатель.",
        "",
    ]
    for part, title in (("all", "Весь поток"), ("rest", "Остаток после A1/3")):
        lines.extend(
            [
                f"## {title}",
                "",
                "| Метод/k | P поиска | R поиска | P связей | R связей | Ложные объединения | Разрывы | Без связи | Подсказка без цели |",
                "| --- | --- | --- | --- | --- | --- | --- | --- | --- |",
            ]
        )
        for label, run in report["runs"].items():
            m = run[part]
            values = [label]
            for key in ("candidate", "accepted"):
                tp, n, total = m[key]
                values.extend([ratio(tp, n), ratio(tp, total)])
            values.extend(
                [
                    ratio(*m["merge"]),
                    ratio(*m["split"]),
                    str(m["unresolved"]),
                    ratio(*m["null_hints"]),
                ]
            )
            lines.append("| " + " | ".join(values) + " |")
        lines.append("")
    return "\n".join(lines)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    out = parser.parse_args().output
    report = run()
    out.mkdir(parents=True, exist_ok=True)
    (out / "report.json").write_text(
        json.dumps(report, sort_keys=True, ensure_ascii=False, indent=2) + "\n",
        encoding="utf8",
        newline="\n",
    )
    (out / "results.md").write_text(markdown(report), encoding="utf8", newline="\n")
