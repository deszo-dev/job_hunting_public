import unittest
from dataclasses import replace
from adapter import Fact
import catalog as c


class Catalog(unittest.TestCase):
    def setUp(self):
        self.facts = {
            "a": Fact("C"),
            "b": Fact("C++"),
            "x": Fact("C#"),
            "y": Fact("C#"),
        }
        self.log = ()
        for i in ("a", "b"):
            self.log += (c.entry(self.log, "concept", i, i, "Наблюдение"),)

    def view(self, log):
        return c.replay(log, self.facts)

    def test_keys(self):
        self.assertEqual(
            len(set(map(c.key, ["C", "C++", "c", "C#", "NET", ".NET"]))), 6
        )
        self.assertEqual(c.key(" a   b "), "a b")
        for x, y in [("C", "C++"), ("C++", "C#"), ("NET", ".NET")]:
            self.assertEqual(c.similarity(x, y), 1)

    def test_score_one_never_sufficient(self):
        view = self.view(self.log)
        x = self.facts["x"]
        hits = c.rank(view, x, "B", 1)
        self.assertEqual(hits, [("a", 1, "trgm")])
        self.assertIsNone(c.accept(view, x, hits))
        self.assertIsNone(c.accept(view, x, c.rank(view, x, "B", 3)))
        self.assertEqual(c.rank(view, Fact("C", scope="other"), "B", 3), [])

    def test_full_name_conflict_before_top_k(self):
        self.facts["x"] = Fact("C")
        log = self.log + (c.entry(self.log, "concept", "x", "third", "Омоним"),)
        view = self.view(log)
        for arm in ("A0", "A1", "B"):
            hits = c.rank(view, Fact("C"), arm, 1)
            self.assertEqual(len(hits), 1)
            self.assertIsNone(c.accept(view, Fact("C"), hits))

    def test_revoke_removes_dependent_bindings(self):
        before = self.log
        wrong = before + (c.entry(before, "alias", "x", "a", "Контроль ошибки"),)
        bound = wrong + (c.entry(wrong, "bind", "y", "d3", "По алиасу"),)
        after = bound + (c.entry(bound, "revoke", "d3", "", "Отмена"),)
        self.assertEqual(self.view(bound).bindings, {"y": "a"})
        self.assertEqual(self.view(after).bindings, {})
        self.assertEqual(self.view(after).forms, self.view(before).forms)
        for log, n in [(before, 0), (wrong, 1), (after, 0), (bound, 1)]:
            self.assertEqual(len(c.rank(self.view(log), Fact("C#"), "A1", 3)), n)
        self.assertEqual(self.view(after).version, 5)
        self.assertEqual(self.view(bound).bindings, {"y": "a"})

    def test_relations_do_not_bind(self):
        log = self.log + (c.entry(self.log, "related", "a", "b", "Контроль"),)
        self.assertEqual(self.view(log).forms, self.view(self.log).forms)
        self.assertEqual(self.view(log).bindings, {})
        self.assertEqual(self.view(log).relations, (("a", "related", "b"),))

    def test_idempotence_and_conflicts(self):
        d = self.log[-1]
        self.assertEqual(self.view(self.log + (d,)), self.view(self.log))
        for bad in (
            replace(d, reason="Другое"),
            replace(d, id="new"),
            replace(d, previous=2, id="new", reviewer=d.author, target="z"),
            replace(d, previous=2, id="new", reviewer="", target="z"),
            c.entry(self.log, "alias", "x", "absent", "Контроль"),
            c.entry(self.log, "revoke", "d0", "", "Контроль"),
        ):
            with self.assertRaises(ValueError):
                self.view(self.log + (bad,))

    def test_ambiguous_bind_cannot_bypass_review(self):
        self.facts["x"] = Fact("C", also="C++")
        bad = self.log + (c.entry(self.log, "bind", "x", "d1", "Контроль"),)
        with self.assertRaises(ValueError):
            self.view(bad)

    def test_confirmation_ignores_score(self):
        view = self.view(self.log)
        self.assertIsNone(c.accept(view, Fact("C+"), [("a", 1, "trgm")]))
        f = Fact("C+", also="C++")
        self.assertEqual(c.accept(view, f, [("b", 0.01, "trgm")]), "b")
        self.assertIsNone(c.accept(view, f, [("a", 1, "trgm")]))

    def test_retry_then_append(self):
        retried = self.log + (self.log[-1],)
        new = c.entry(retried, "alias", "x", "a", "Проверено")
        self.assertEqual(self.view(retried + (new,)).version, 3)

    def test_later_conflict_suspends_old_link(self):
        self.facts["x"] = Fact("C")
        bound = self.log + (c.entry(self.log, "bind", "x", "d1", "Точное имя"),)
        ambiguous = bound + (c.entry(bound, "alias", "a", "b", "Ошибка проверки"),)
        self.assertEqual(self.view(bound).bindings, {"x": "a"})
        self.assertEqual(self.view(ambiguous).bindings, {})
