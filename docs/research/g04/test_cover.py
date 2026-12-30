import unittest
from fractions import Fraction
from itertools import combinations
from random import Random

from cover import candidates, exact, fit, greedy


class Matching(unittest.TestCase):
    def test_symmetric_fit_and_directional_errors(self):
        for metric, score in (("Jaccard", Fraction(2, 3)), ("F1", Fraction(4, 5))):
            self.assertEqual(fit(set("abc"), set("ab"), metric), (score, 1, 0))
            self.assertEqual(fit(set("ab"), set("abc"), metric), (score, 0, 1))
            self.assertEqual(fit({"C#"}, {"C++"}, metric), (0, 1, 1))
            for s in (set(), {"C"}):
                self.assertEqual(fit(s, s, metric), (1, 0, 0))
            self.assertEqual(fit(set(), {"C"}, metric), (0, 0, 1))
            self.assertEqual(fit({"C"}, set(), metric), (0, 1, 0))

    def test_observed_and_nonempty_intersections_only(self):
        offers = [frozenset(x) for x in ("ac", "ab", "ab", "d", "abc")]
        expected = [frozenset(x) for x in ("ab", "abc", "ac", "d", "a")]
        self.assertEqual(candidates(offers), expected)
        self.assertEqual(candidates(offers[::-1]), expected)


def brute_force(masks, target):
    sets = [{i for i in range(mask.bit_length()) if mask & (1 << i)} for mask in masks]
    for size in range(len(sets) + 1):
        for group in combinations(sets, size):
            if len(set().union(*group)) >= target:
                return size
    return None


class Search(unittest.TestCase):
    def test_greedy_takes_a_central_profile_and_needs_both_sides(self):
        masks = [0b001111, 0b010011, 0b101100]
        self.assertEqual(exact(masks, 6), (1, 2))
        self.assertEqual(greedy(masks, 6), (0, 1, 2))
        self.assertEqual(exact(masks, 4), (0,))
        self.assertEqual(greedy(masks, 4), (0,))

    def test_impossible_and_empty_targets(self):
        for solve in (exact, greedy):
            self.assertEqual(solve([], 0), ())
            with self.assertRaises(ValueError):
                solve([1, 1], 2)

    def test_exact_vs_enumerating_all_subsets(self):
        rng = Random(11)
        for _ in range(60):
            masks = [rng.randrange(64) for _ in range(7)]
            for target in range(7):
                size = brute_force(masks, target)
                if size is None:
                    with self.assertRaises(ValueError):
                        exact(masks, target)
                    continue
                selected = exact(masks, target)
                self.assertEqual(len(selected), size)
                covered = 0
                for i in selected:
                    covered |= masks[i]
                self.assertGreaterEqual(covered.bit_count(), target)
