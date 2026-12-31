import json
import os
import subprocess
import sys
import unittest
from collections import Counter
from fractions import Fraction
from itertools import combinations
from pathlib import Path
from tempfile import TemporaryDirectory

from stability import compare, control, masks_for, pools, prune, score_matrix, solve


class Stability(unittest.TestCase):
    def test_all_small_optima_against_independent_subset_search(self):
        data = {
            str(i): frozenset("abcdef" + triple)
            for i, triple in enumerate(
                ("123", "145", "167", "246", "257", "347", "356")
            )
        }
        spaces = pools(data)
        self.assertEqual([len(p) for p in spaces.values()], [7, 14, 15])
        for name, profiles in spaces.items():
            for threshold in (
                Fraction(3, 5),
                Fraction(4, 5),
                Fraction(9, 10),
                Fraction(1),
            ):
                for target in range(1, 8):
                    # Без масок, fit и оптимизатора. Отдельно проверяем обе шкалы.
                    hits = [
                        {
                            key
                            for key, o in data.items()
                            if 2 * len(p & o) * threshold.denominator
                            >= threshold.numerator * (len(p) + len(o))
                        }
                        for p in profiles
                    ]
                    expected = min(
                        (n, -len(covered), choice)
                        for n in range(1, len(profiles) + 1)
                        for choice in combinations(range(len(profiles)), n)
                        if len(covered := set().union(*(hits[i] for i in choice)))
                        >= target
                    )
                    matrix = score_matrix(data, profiles)
                    results = solve(
                        matrix,
                        masks_for(matrix, threshold),
                        threshold,
                        target,
                        small=True,
                    )
                    self.assertEqual(
                        [row["method"] for row in results], ["exact", "greedy", "prune"]
                    )
                    best, raw, reduced = results
                    self.assertEqual(
                        (best["count"], -best["covered"], best["selected"]), expected
                    )
                    self.assertLessEqual(reduced["count"], raw["count"])
                    for row in results:
                        self.assertLessEqual(row["lower"], expected[0])
                        self.assertGreaterEqual(row["count"], expected[0])
                        self.assertEqual(row["optimal"], row is best)
                        self.assertGreaterEqual(row["covered"], target)
                        self.assertEqual(sum(row["histogram"].values()), len(data))
                        self.assertEqual(row["jaccard"], threshold / (2 - threshold))
                        for key, m in row["matches"].items():
                            p = profiles[m["best"]]
                            self.assertEqual(
                                m["j"], Fraction(len(p & data[key]), len(p | data[key]))
                            )
                            self.assertEqual(
                                set(m["within"]),
                                {i for i in row["selected"] if key in hits[i]},
                            )
                    if threshold == Fraction(4, 5) and target == 7:
                        self.assertEqual(
                            best["count"], dict(observed=7, pairs=3, closure=1)[name]
                        )

    def test_reverse_deletion_and_limits(self):
        self.assertEqual(prune([15, 19, 44], 6), (1, 2))
        data = {str(i): frozenset("a") for i in range(16)}
        for n in (0, 17):
            with self.assertRaises(ValueError):
                solve(data, [65535], Fraction(1), n, small=False)
        with self.assertRaises(ValueError):
            solve(data, [65535], Fraction(1), 16, small=True)
        with self.assertRaises(ValueError):
            pools(
                {str(i): frozenset("abc") - {atom} for i, atom in enumerate("abc")},
                limit=4,
            )

    def test_stability_on_common_ids_with_overlap_and_no_pairs(self):
        def match(**groups):
            return {k: dict(within=v) for k, v in groups.items()}

        a = match(x=[1], y=[1, 2], z=[2], w=[1])
        b = match(x=[8], y=[8], z=[], v=[8])
        self.assertEqual(
            compare(a, b), dict(shared=3, retained=2, lost=1, gained=0, pairs=[1, 2])
        )
        self.assertEqual(compare(b, b)["pairs"], [3, 3])
        self.assertEqual(compare(match(a=[]), match(a=[0]))["pairs"], [0, 0])

    def test_incompatible_specialties_survive_common_core(self):
        self.assertEqual(control(), dict(unguarded=1, guarded=2))

    def test_matrix_uses_small_exact_and_separate_large_heuristics(self):
        from stability import run

        report = run()
        self.assertIn("series", report)
        series = report["series"]
        self.assertEqual(len(series), 2 * (2 + 2 + 4))
        for s in series:
            data = s["data"]
            self.assertTrue(data)
            large = s["panel"] == "large"
            if large:
                self.assertGreater(len(data), 100)
                self.assertTrue(all(key.startswith(s["kind"]) for key in data))
            self.assertEqual(len(s["rows"]), 3 * 4 * 2 * (2 if large else 3))
            for r in s["rows"]:
                self.assertEqual(r["optimal"], r["method"] == "exact")
                self.assertFalse(large and r["optimal"])
                self.assertLessEqual(r["lower"], r["count"])
                self.assertGreaterEqual(r["covered"], r["target"])
                self.assertEqual(
                    r["covered"], sum(bool(m["within"]) for m in r["matches"].values())
                )
                self.assertEqual(set(data), set(r["matches"]))
                self.assertEqual(sum(r["histogram"].values()), len(data))
                if s["variant"] != "base":
                    self.assertGreater(r["change"]["shared"], 0)
                if s["variant"] == "frequency":
                    self.assertEqual(r["change"]["shared"], 126)
                if (
                    s["panel"] == "baseline"
                    and s["kind"] == "vacancy"
                    and s["variant"] == "base"
                    and r["space"] == "pairs"
                    and r["f1"] == Fraction(4, 5)
                    and r["target"] == 8
                ):
                    self.assertEqual(
                        r["count"], dict(exact=4, greedy=5, prune=4)[r["method"]]
                    )
        self.assertEqual(
            report["bridge"]["states"][0]["base"]["project"],
            next(
                s["data"]
                for s in series
                if s["kind"] == "project"
                and s["panel"] == "g03"
                and s["variant"] == "base"
            ),
        )

    def test_cli_reports_are_reproducible_and_traceable(self):
        here = Path(__file__).resolve().parent
        with TemporaryDirectory() as tmp:
            folder = Path(tmp)
            outputs = []
            for seed in ("15", "29"):
                subprocess.run(
                    [
                        sys.executable,
                        "-B",
                        "-X",
                        "utf8",
                        str(here / "stability.py"),
                        str(folder / seed),
                    ],
                    env=dict(os.environ, PYTHONHASHSEED=seed),
                    check=True,
                )
                path = folder / seed / "stability.json"
                self.assertTrue(path.is_file())
                outputs.append(
                    (path.read_bytes(), path.with_suffix(".md").read_bytes())
                )
            self.assertEqual(*outputs)
            self.assertEqual(outputs[0][1], (here / "stability.md").read_bytes())
            report = json.loads(outputs[0][0])
            self.assertEqual(sum(len(s["rows"]) for s in report["series"]), 960)
            for s in report["series"]:
                data = s["data"]
                for row in s["rows"]:
                    profiles = s["profiles"][row["space"]]
                    self.assertEqual(len(row["selected"]), row["count"])
                    self.assertEqual(
                        row["target"], (row["percent"] * len(data) + 99) // 100
                    )
                    extras = missing = 0
                    hist = Counter()
                    for name, m in row["matches"].items():
                        p = set(profiles[m["best"]])
                        o = set(data[name])
                        self.assertIn(m["best"], row["selected"])
                        extras += len(p - o)
                        missing += len(o - p)
                        hist[str(Fraction(2 * len(p & o), len(p) + len(o)))] += 1
                    self.assertEqual(
                        (extras, missing, hist),
                        (row["extra"], row["missing"], row["histogram"]),
                    )
