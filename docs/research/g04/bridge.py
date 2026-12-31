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


# Опора synthetic/2 и допустимые префиксы A1/3 с контролем конфликта.
# Значения сверены с исходным прогоном 726e02f и хранятся вне манифеста.
PANEL_DIGEST = "030cafe84a6a57371e03e2d3b301228213a874c4c91f05c708507bda91ae7663"
TRUSTED_CUTS = frozenset(
    {
        (
            PANEL_DIGEST,
            19,
            "0b820453553aba31c4f999e2de58019f05b326f12e3ff372634040224ed6e372",
        ),
        (
            PANEL_DIGEST,
            41,
            "ec95592bb07bd20f9d318287600472755fe6f4cb513dcc6c6c5404b5340f1b7e",
        ),
        (
            PANEL_DIGEST,
            42,
            "1b21f11a61bd3315f90b8ef78014c1eb78ca744f83e8e53150ec7ad9fae73fbb",
        ),
        (
            PANEL_DIGEST,
            43,
            "6ca10bf6fc8e1fbccbc774ad1b1ebef599c04c5185b1cbb1e011d43ba6c4b787",
        ),
        (
            PANEL_DIGEST,
            44,
            "653dd15f23752ae68fbe1e7fa481e25e31127439df2d189081bf244ccb8e4699",
        ),
    }
)


def snapshot(rows, evidence, events, manifest):
    """Отдельная проверка опоры и журнала перед каждой проекцией."""
    if (
        manifest["rules"] != "synthetic/2"
        or pilot.digest([asdict(d) for d in events]) != manifest["log"]
        or adapter.freeze(rows) != evidence
        or any(e.digest != manifest["input"] for e in evidence.values())
    ):
        raise ValueError("Изменён вход, журнал или формат G-03")
    cut = (manifest["input"], manifest["version"], manifest["log"])
    if cut not in TRUSTED_CUTS:
        raise ValueError("Нет подтверждения журнала для этого снимка G-03")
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
