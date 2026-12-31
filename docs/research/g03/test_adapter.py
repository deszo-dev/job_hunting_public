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
        leaf = {"concept": "a", "limit": [">=", 3, "года"]}
        self.assertEqual(
            out.required, ({"if": ["дежурства", {"or": [leaf, {"and": ["b", "c"]}]}]},)
        )
        self.assertEqual(out.details, ())
        for level in ("base", "detail"):
            self.assertEqual(a.g4.project(out, level), (None, ["if"]))

    def test_limit_stays_under_operator(self):
        leaf = {"concept": "a", "limit": [">=", 3, "года"]}
        for root, expected in [
            (("not", 0), {"not": leaf}),
            (("if", "дежурства", 0), {"if": ["дежурства", leaf]}),
            (("or", 0, 1), {"or": [leaf, "b"]}),
            (("and", 1, 0), {"and": ["b", leaf]}),
        ]:
            with self.subTest(root=root):
                n = 2 if root[0] in ("or", "and") else 1
                row = replace(self.row, facts=self.row.facts[:n], roots=(root,))
                self.assertTrue(a.valid(row, a.freeze((row,))))
                out = a.export(row, ("a", "b")[:n])
                self.assertEqual(out.details, ())
                self.assertEqual(out.required, (expected,))
                for level in ("base", "detail"):
                    self.assertEqual(a.g4.project(out, level), (None, [root[0]]))

    def test_optional_limit_does_not_change_required_profile(self):
        fact = replace(self.row.facts[0], mode="optional")
        row = replace(self.row, facts=(fact, a.Fact("B")), roots=(0, 1))
        self.assertTrue(a.valid(row, a.freeze((row,))))
        out = a.export(row, ("a", "b"))
        self.assertEqual(out.optional, ({"concept": "a", "limit": [">=", 3, "года"]},))
        self.assertEqual(out.details, ())
        for level in ("base", "detail"):
            self.assertEqual(a.g4.project(out, level), (frozenset({"b"}), []))

    def test_direct_required_limit_only_affects_detail(self):
        row = replace(self.row, facts=self.row.facts[:1], roots=(0,))
        self.assertTrue(a.valid(row, a.freeze((row,))))
        out = a.export(row, ("a",))
        detail = '["a",">=",3,"года"]'
        self.assertEqual(out.details, (detail,))
        self.assertEqual(a.g4.project(out, "base"), (frozenset({"a"}), []))
        self.assertEqual(a.g4.project(out, "detail"), (frozenset({"a", detail}), []))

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
