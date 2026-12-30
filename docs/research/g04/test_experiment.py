import json
import os
import subprocess
import sys
import unittest
from fractions import Fraction
from pathlib import Path
from tempfile import TemporaryDirectory

from experiment import Offer, dominates, evaluate, project

HERE = Path(__file__).resolve().parent


class Projection(unittest.TestCase):
    def test_language_ids_duplicates_and_optional(self):
        offer = Offer("v", "vacancy", ("C", "C++", "C#", "C"), ("d",), ("opt",))
        self.assertEqual(project(offer, "base"), ({"C", "C++", "C#"}, []))
        self.assertEqual(project(offer, "detail"), ({"C", "C++", "C#", "d"}, []))

    def test_reject_whole_expression_even_when_some_facts_are_simple(self):
        for op in ("or", "and", "not", "if", "unknown", "other"):
            tree = {op: ["b", {"or": ["c", "d"]}]}
            offer = Offer("v", "vacancy", ("a", tree))
            self.assertEqual(project(offer, "base"), (None, [op]))
        for req in ((), ("",), (None,)):
            self.assertIsNone(project(Offer("v", "vacancy", req), "base")[0])

    def test_duplicate_offer_id_cannot_hide_an_exclusion(self):
        with self.assertRaises(ValueError):
            evaluate(
                [Offer("v", "vacancy", ()), Offer("v", "vacancy", ("a",))],
                "vacancy",
                "base",
                "F1",
            )

    def test_no_estimate_when_every_offer_is_excluded(self):
        result = evaluate([Offer("p", "project", ())], "project", "base", "F1")
        self.assertEqual(result["excluded"], {"p": ["empty"]})
        self.assertEqual(result["rows"], [])

    def test_same_profile_in_two_types_never_shares_a_group(self):
        inputs = [Offer("v", "vacancy", ("a",)), Offer("p", "project", ("a",))]
        result = evaluate(inputs, "vacancy", "base", "F1")
        self.assertEqual(result["profiles"], [["a"]])
        for row in result["rows"]:
            self.assertEqual(list(row["matches"]), ["v"])


class Results(unittest.TestCase):
    def test_threshold_inclusive_and_errors_over_all_eligible_offers(self):
        inputs = [
            Offer(str(i), "project", tuple(s))
            for i, s in enumerate(("ab", "abc", "abd", "x"))
        ]
        result = evaluate(inputs, "project", "base", "F1")
        row = next(
            r
            for r in result["rows"]
            if r["threshold"] == Fraction(4, 5)
            and r["target"] == 3
            and r["method"] == "exact"
        )
        self.assertEqual((row["count"], row["covered"]), (1, 3))
        self.assertEqual((row["mean"], row["worst"]), (Fraction(13, 20), 0))
        self.assertEqual((row["extra"], row["missing"]), (2, 3))
        self.assertEqual(row["matches"]["3"]["within"], [])

    def test_intersections_help_and_memberships_overlap(self):
        inputs = [
            Offer(str(i), "project", tuple(s))
            for i, s in enumerate(("abc", "abd", "abe"))
        ]
        result = evaluate(inputs, "project", "base", "F1")
        row = next(
            r
            for r in result["rows"]
            if r["threshold"] == Fraction(4, 5) and r["method"] == "exact"
        )
        self.assertEqual((row["observed_min"], row["count"]), (3, 1))
        nested = [
            Offer(str(i), "project", tuple(s))
            for i, s in enumerate(("ab", "abc", "abcd", "abcde"))
        ]
        result = evaluate(nested, "project", "base", "F1")
        row = next(
            r
            for r in result["rows"]
            if r["threshold"] == Fraction(4, 5)
            and r["method"] == "exact"
            and r["target"] == 4
        )
        self.assertEqual(row["covered"], 4)
        self.assertEqual(len(row["matches"]["1"]["within"]), 2)

    def test_pareto_requires_strict_improvement_without_losses(self):
        point = dict(count=2, covered=5, mean=0.7, worst=0.4)
        self.assertFalse(dominates(point, point))
        self.assertFalse(dominates(dict(point, count=1, worst=0.3), point))
        self.assertTrue(dominates(dict(point, count=1), point))

    def test_cli_reproduces_tables_and_json_across_hash_seeds(self):
        with TemporaryDirectory() as tmp:
            runs = []
            for seed in ("11", "42"):
                folder = Path(tmp) / seed
                subprocess.run(
                    [sys.executable, str(HERE / "experiment.py"), str(folder)],
                    env=dict(os.environ, PYTHONHASHSEED=seed),
                    check=True,
                )
                runs.append(
                    (
                        (folder / "results.md").read_bytes(),
                        (folder / "report.json").read_bytes(),
                    )
                )
            self.assertEqual(*runs)
            self.assertEqual(runs[0][0], (HERE / "results.md").read_bytes())
            report = json.loads(runs[0][1])
            self.assertEqual(len(report["series"]), 8)
            for series in report["series"]:
                self.assertTrue(series["excluded"])
                self.assertTrue(any(row["pareto"] for row in series["rows"]))
                for row in series["rows"]:
                    self.assertEqual(row["optimal"], row["method"] == "exact")
                    self.assertGreaterEqual(row["covered"], row["target"])
