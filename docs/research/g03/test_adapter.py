import unittest
from dataclasses import replace

import adapter as a


class Input(unittest.TestCase):
    def setUp(self):
        self.row = a.Offer(
            "v",
            "vacancy",
            (a.Fact("язык", limit=(">=", 3, "года")), a.Fact("B"), a.Fact("C")),
            (("if", "дежурства", ("or", 0, ("and", 1, 2))),),
        )
        self.snap = a.freeze((self.row, replace(self.row, name="w")))

    def test_tree_and_qualifiers_survive(self):
        row = self.row
        self.assertTrue(a.valid(row, self.snap))
        out = a.export(row, ("a", "b", "c"))
        self.assertEqual(
            out.required, ({"if": ["дежурства", {"or": ["a", {"and": ["b", "c"]}]}]},)
        )
        self.assertEqual(out.details, ('["a",">=",3,"года"]',))
        self.assertEqual(a.g4.project(out, "base"), (None, ["if"]))

    def test_reject_incomplete_even_if_frozen(self):
        for roots in [
            (),
            (0, 1),
            (0, 0, 1, 2),
            (True, 1, 2),
            (("or", 0), 1, 2),
            (("if", "", 0), 1, 2),
            (("not", 0, 1), 2),
            (("xor", 0, 1), 2),
            (("and", 0, 1, 9),),
            (None, 1, 2),
        ]:
            row = replace(self.row, roots=roots)
            self.assertFalse(a.valid(row, a.freeze((row,))), roots)

    def test_reject_unconfirmed_and_unknown(self):
        for change in [
            dict(confirmed=False),
            dict(mode="?"),
            dict(term=" "),
            dict(limit=(">", None, "")),
        ]:
            fact = replace(self.row.facts[0], **change)
            row = replace(self.row, facts=(fact, *self.row.facts[1:]))
            self.assertFalse(a.valid(row, a.freeze((row,))))

    def test_reject_substitution(self):
        for change in [dict(rev=2), dict(roots=(0, 1, 2)), dict(kind="project")]:
            self.assertFalse(a.valid(replace(self.row, **change), self.snap))
        e = self.snap["v"]
        for bad in [
            self.snap["w"],
            replace(e, body=e.body + b"!"),
            replace(e, start=e.start + 1),
        ]:
            self.assertFalse(a.valid(self.row, {"v": bad}))

    def test_unknown_excludes_entire_offer(self):
        self.assertEqual(
            a.g4.project(a.export(self.row, ("a", None, "c")), "base"),
            (None, ["unknown"]),
        )

    def test_missing_fact(self):
        row = replace(self.row, facts=(None,), roots=(0,))
        self.assertFalse(a.valid(row, a.freeze((row,))))

    def test_empty_structure_remains_unknown(self):
        empty = replace(self.row, facts=(), roots=(0,))
        self.assertEqual(a.g4.project(a.export(empty, ()), "base"), (None, ["unknown"]))
