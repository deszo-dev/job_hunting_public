"""Проверка синтетического среза A1/3 принятого пилота G-03."""

import sys
from dataclasses import asdict
from pathlib import Path

from experiment import project

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "g03"))
try:
    import adapter
    import catalog
    import panel
    import pilot
finally:
    sys.path.pop(0)


def snapshot(rows, evidence, events, manifest):
    """Отдельная проверка опоры и журнала перед каждой проекцией."""
    if (
        manifest["rules"] != "synthetic/2"
        or pilot.digest([asdict(d) for d in events]) != manifest["log"]
        or adapter.freeze(rows) != evidence
        or any(e.digest != manifest["input"] for e in evidence.values())
    ):
        raise ValueError("Изменён вход, журнал или формат G-03")
    facts = {
        pilot.ref(row, i): fact
        for row in rows
        if adapter.valid(row, evidence)
        for i, fact in enumerate(row.facts)
    }
    view = catalog.replay(events, facts)
    if view.version != manifest["version"]:
        raise ValueError("Другая версия каталога")
    projection = []
    excluded = {}
    levels = {level: {"vacancy": {}, "project": {}} for level in ("base", "detail")}
    by_name = {row.name: row for row in rows}
    for query in panel.QUERIES:
        if query.name not in by_name:
            raise ValueError("Неполная панель")
        row = by_name[query.name]
        links = [view.bindings.get(pilot.ref(row, i)) for i in range(len(row.facts))]
        offer = adapter.export(row, links)
        projection.append(asdict(offer))
        for level, by_kind in levels.items():
            profile, reasons = project(offer, level)
            if reasons:
                excluded[row.name] = reasons
            else:
                by_kind[row.kind][row.name] = sorted(profile)
    return dict(
        version=view.version,
        log=manifest["log"],
        suspended=sorted(view.suspended),
        projection=projection,
        excluded=excluded,
        **levels,
    )


def check_panel():
    data = pilot.run()
    manifest = data["manifest"]
    rows = (
        *panel.HISTORY,
        panel.ALIAS,
        *panel.QUERIES,
        panel.offer("mistake", "JavaFX"),
    )
    evidence = adapter.freeze(rows)
    run = data["runs"]["A1/3"]
    if run["version"] != manifest["version"]:
        raise ValueError("Другая версия поиска")
    seed = tuple(catalog.Decision(**item) for item in data["log"])
    snapshot(rows, evidence, seed, manifest)
    events = seed + tuple(catalog.Decision(**item) for item in run["decisions"])
    binding = next(d.id for d in events if d.op == "bind" and d.source == "alias@1/0")
    conflict = catalog.entry(events, "alias", "short@1/0", "py", "Контроль конфликта")
    events += (conflict,)
    events += (catalog.entry(events, "revoke", conflict.id, "", "Снять конфликт"),)
    events += (catalog.entry(events, "revoke", binding, "", "Отозвать привязку"),)

    journal = [asdict(d) for d in events]
    states = []
    for version in range(len(events) - 3, len(events) + 1):
        current = dict(manifest, version=version, log=pilot.digest(journal[:version]))
        states.append(snapshot(rows, evidence, events[:version], current))
    if states[0]["projection"] != run["projection"]:
        raise ValueError("Проекция расходится с G-03")
    return dict(
        rules=manifest["rules"],
        input=manifest["input"],
        search_version=run["version"],
        spans=data["spans"],
        inputs=data["inputs"],
        journal=journal,
        states=states,
    )
