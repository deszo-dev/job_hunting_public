import unittest
from dataclasses import replace

from bridge import adapter, panel, pilot, snapshot, check_panel


class Bridge(unittest.TestCase):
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
        rows = (
            *panel.HISTORY,
            panel.ALIAS,
            *panel.QUERIES,
            panel.offer("mistake", "JavaFX"),
        )
        evidence = dict(adapter.freeze(rows))
        manifest = pilot.run()["manifest"]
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
