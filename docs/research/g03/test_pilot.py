import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

import pilot as p

HERE = Path(__file__).resolve().parent


class Pilot(unittest.TestCase):
    def test_metrics_count_pairs_not_queries(self):
        stats = p.metrics(
            [("x", ["x", "z"], "x"), ("x", ["z"], "z"), (None, ["x"], "x")]
        )
        self.assertEqual(stats["candidate"], [1, 4, 2])
        self.assertEqual(stats["accepted"], [1, 3, 2])
        self.assertEqual(stats["merge"], [1, 1])
        self.assertEqual(stats["split"], [1, 1])
        self.assertEqual(stats["null_hints"], [1, 1])
        self.assertEqual(p.metrics([(None, [], None)])["accepted"], [0, 0, 0])

    def test_control_and_recall(self):
        report = p.run()
        for arm, hits in {"A0/3": 20, "A1/3": 22, "B/3": 24}.items():
            run = report["runs"][arm]
            self.assertEqual(run["all"]["accepted"], [hits, hits, 27])
            self.assertEqual(run["all"]["unresolved"], 36 - hits)
            self.assertEqual(run["all"]["merge"][0], 0)
            self.assertEqual(run["choices"]["controls"], [None] * 6)
            self.assertEqual(run["choices"]["invalid"], [None] * 2)
            self.assertEqual(run["choices"]["pending"], [None])
            self.assertEqual(run["choices"]["absent"], [None])
            self.assertEqual(run["choices"]["no-proof"], [None])
        self.assertEqual(report["runs"]["B/1"]["choices"]["rank"], [None])
        b = report["runs"]["B/3"]
        self.assertEqual(b["choices"]["rank"], [None])
        self.assertEqual(
            [x[0] for x in b["trace"]["rank@1/0"]["hits"]], ["node", "java", "nest"]
        )
        self.assertEqual(b["all"]["candidate"], [25, 47, 27])
        self.assertEqual(b["rest"]["accepted"], [2, 2, 5])
        self.assertEqual(b["all"]["split"], [3, 20])

    def test_rollback(self):
        replay = p.run()["rollback"]
        self.assertEqual([x["version"] for x in replay], [20, 22, 23])
        self.assertEqual([x["choice"] for x in replay], [None, "java", None])
        self.assertEqual(len({x["evidence"] for x in replay}), 1)
        self.assertEqual([x["stable"] for x in replay], ["py"] * 3)
        self.assertEqual(replay[0]["index"], replay[-1]["index"])
        self.assertNotEqual(replay[0]["index"], replay[1]["index"])

    def test_real_g04_consumer(self):
        b = p.run()["runs"]["B/3"]["g04"]
        v = b["vacancy"]
        self.assertEqual(v["excluded"]["conditional"], ["if"])
        self.assertEqual(v["excluded"]["negative"], ["not"])
        self.assertEqual(v["excluded"]["invalid"], ["unknown"])
        self.assertEqual(v["offers"]["wish"], ["nest"])
        self.assertEqual(v["offers"]["base"], ["nest", "py"])
        self.assertEqual(
            b["project"]["offers"], {"order": ["need", "py"], "alias": ["k"]}
        )

    def test_cli(self):
        results = []
        for seed in ("1", "73"):
            with tempfile.TemporaryDirectory() as folder:
                subprocess.run(
                    [sys.executable, "-B", str(HERE / "pilot.py"), folder],
                    env=dict(os.environ, PYTHONHASHSEED=seed),
                    check=True,
                )
                results.append((Path(folder) / "report.json").read_bytes())
                self.assertEqual(
                    (Path(folder) / "results.md").read_text(encoding="utf8"),
                    (HERE / "results.md").read_text(encoding="utf8"),
                )
        self.assertEqual(*results)
        self.assertTrue(json.loads(results[0])["runs"])

    def test_qualified_projection_in_report(self):
        projection = {r["id"]: r for r in p.run()["runs"]["B/3"]["projection"]}
        for name, years in [("conditional", 2), ("negative", 1), ("wish", 4)]:
            self.assertEqual(projection[name]["details"], ())
            leaf = {
                "concept": "py",
                "limit": [">=", years, "год" if years == 1 else "года"],
            }
            if name == "wish":
                self.assertEqual(projection[name]["optional"], (leaf,))
            elif name == "negative":
                self.assertEqual(projection[name]["required"], ({"not": leaf},))
            else:
                self.assertEqual(
                    projection[name]["required"][0]["if"][1]["or"][0], leaf
                )
