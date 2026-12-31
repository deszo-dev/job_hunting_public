import unittest
from dataclasses import asdict, replace

from bridge import adapter, catalog, check_panel, panel, pilot, snapshot


class Bridge(unittest.TestCase):
    def setUp(self):
        data = pilot.run()
        self.rows = (
            *panel.HISTORY,
            panel.ALIAS,
            *panel.QUERIES,
            panel.offer("mistake", "JavaFX"),
        )
        self.manifest = data["manifest"]
        journal = data["log"] + data["runs"]["A1/3"]["decisions"]
        self.events = tuple(catalog.Decision(**item) for item in journal)

    def replay_supplied(self, rows, events):
        evidence = adapter.freeze(rows)
        manifest = dict(
            self.manifest,
            input=evidence["base"].digest,
            version=len(events),
            log=pilot.digest([asdict(d) for d in events]),
        )
        return snapshot(rows, evidence, events, manifest)

    def test_projection_and_scope(self):
        report = check_panel()
        self.assertIn("states", report)
        first, conflict, restored, revoked = report["states"]
        expected = pilot.run()["runs"]["A1/3"]
        self.assertEqual(first["projection"], expected["projection"])
        self.assertEqual(
            first["base"], {k: s["offers"] for k, s in expected["g04"].items()}
        )
        self.assertEqual(first["base"]["vacancy"]["wish"], ["nest"])
        self.assertEqual(first["base"]["project"]["order"], ["need", "py"])
        self.assertIn('["py",">=",3,"года"]', first["detail"]["vacancy"]["base"])
        for state in report["states"]:
            for name in ("conditional", "negative", "invalid", "controls", "pending"):
                self.assertIn(name, state["excluded"])
                for level in ("base", "detail"):
                    self.assertNotIn(name, state[level]["vacancy"])
        self.assertEqual(first["base"], restored["base"])
        for state in (conflict, revoked):
            self.assertIn("alias", state["excluded"])
            self.assertNotIn("alias", state["base"]["project"])
            self.assertEqual(state["base"]["vacancy"]["original"], ["k"])
        self.assertIn("alias@1/0", conflict["suspended"])
        self.assertNotIn("alias@1/0", revoked["suspended"])
        self.assertLess(first["version"], restored["version"])

    def test_evidence_and_manifest_must_match(self):
        rows = self.rows
        evidence = dict(adapter.freeze(rows))
        manifest = self.manifest
        events = pilot.seed()
        for patch in (
            dict(version=0),
            dict(log="wrong"),
            dict(input="wrong"),
            dict(rules="other"),
        ):
            with self.assertRaises(ValueError):
                snapshot(rows, evidence, events, dict(manifest, **patch))
        for name in ("base", "py", "short"):
            changed = replace(evidence[name], start=evidence[name].start + 1)
            with self.assertRaises(ValueError):
                snapshot(rows, dict(evidence, **{name: changed}), events, manifest)

    def test_original_snapshot_and_journal_replay(self):
        state = self.replay_supplied(self.rows, self.events)
        self.assertEqual(state["base"]["vacancy"]["base"], ["nest", "py"])
        self.assertEqual(self.replay_supplied(self.rows, self.events), state)

    def test_reissued_manifest_cannot_redefine_concept_or_change_scope(self):
        changed = tuple(
            replace(
                row,
                facts=tuple(
                    replace(f, term="Rust") if f.term == "Python" else f
                    for f in row.facts
                ),
            )
            for row in self.rows
        )
        with self.assertRaises(ValueError):
            self.replay_supplied(changed, self.events)
        for rev in (1, 2):
            with self.subTest(rev=rev):
                negated = tuple(
                    replace(row, rev=rev, roots=(("not", 0), 1))
                    if row.name == "base"
                    else row
                    for row in self.rows
                )
                with self.assertRaises(ValueError):
                    self.replay_supplied(negated, self.events)

    def test_same_document_cannot_authorize_rewritten_decision(self):
        changed = (
            *self.events[:-1],
            replace(self.events[-1], reason="Другое основание"),
        )
        with self.assertRaises(ValueError):
            self.replay_supplied(self.rows, changed)
