"""TDD unit and CLI tests for G-02 v2 gate, metrics, privacy scanner, and G-03 handoff."""
from __future__ import annotations

import hashlib
import json
import os
import subprocess
import sys
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

HERE = Path(__file__).resolve().parent
if str(HERE) not in sys.path:
    sys.path.insert(0, str(HERE))


def make_rec(rid: str, text: str) -> dict:
    return {
        "id": rid,
        "source": "synthetic_v2",
        "text": text,
        "text_sha256": hashlib.sha256(text.encode("utf-8")).hexdigest(),
        "encoding": "utf-8",
    }


def make_span(quote: str, occ: int = 0, role: str = "fact_text") -> dict:
    return {"quote": quote, "occurrence_index": occ, "span_role": role}


def make_fact(
    fid: str,
    statement: str,
    quote: str,
    *,
    category: str = "requirement",
    modality: str = "required",
    polarity: str = "positive",
    negated: bool = False,
    scope_type: str = "offer_wide",
    scope_label: str | None = None,
    scope_evidence: list[dict] | None = None,
    conditions: list[str] | None = None,
    alternatives: list[str] | None = None,
    structure_status: str = "resolved",
    unresolved_reason: str | None = None,
    occ: int = 0,
    span_role: str = "fact_text",
) -> dict:
    return {
        "fact_id": fid,
        "category": category,
        "statement": statement,
        "modality": modality,
        "polarity": polarity,
        "negated": negated,
        "scope": {
            "scope_type": scope_type,
            "scope_label": scope_label,
            "scope_evidence": scope_evidence or [],
        },
        "conditions_or_qualifiers": conditions or [],
        "alternatives": alternatives or [],
        "structure_status": structure_status,
        "unresolved_reason": unresolved_reason,
        "evidence": [make_span(quote, occ, span_role)],
    }


def make_pass2(
    offer_id: str,
    facts: list[dict],
    logic_nodes: list[dict] | None = None,
    roots: list[str] | None = None,
    pii: bool = False,
) -> dict:
    return {
        "pii_incident": pii,
        "offer_id": offer_id,
        "facts": facts,
        "logic_nodes": logic_nodes or [],
        "root_expression_ids": roots or [],
    }


def make_pass1_single(offer_type: str = "vacancy", ambiguity_reason: str | None = None) -> dict:
    return {
        "pii_incident": False,
        "shared_context_spans": [],
        "non_offer_reason": None,
        "offers": [
            {
                "offer_id": "O1",
                "offer_type": offer_type,
                "ambiguity_reason": ambiguity_reason,
                "boundary_mode": "full_document",
                "start_quote": None,
                "end_quote": None,
                "evidence_spans": [],
            }
        ],
    }


class Layer1GateTests(unittest.TestCase):
    def test_multibyte_utf8_offsets_and_quote_sha(self) -> None:
        from gate import load_schemas, verify_layer1

        schemas = load_schemas()
        text = "🔥 Вакансия: C++ и .NET. Опыт 2 года."
        rec = make_rec("T-UTF8", text)
        p1 = make_pass1_single()
        p2 = {
            "O1": make_pass2(
                "O1",
                [make_fact("F1", "Требуется C++", "C++")],
            )
        }
        res = verify_layer1(rec, p1, p2, schemas)
        self.assertTrue(res["format_valid"], res["format_errors"])
        self.assertEqual(res["literal_stats"]["layer1_accepted_count"], 1)
        ev = res["offers"][0]["layer1_facts"][0]["evidence"][0]
        raw = text.encode("utf-8")
        self.assertEqual(raw[ev["utf8_start"] : ev["utf8_end"]].decode("utf-8"), "C++")
        self.assertEqual(
            ev["quote_sha256"],
            hashlib.sha256("C++".encode("utf-8")).hexdigest(),
        )
        self.assertGreater(ev["utf8_start"], text.index("C++"))

    def test_paraphrase_and_ellipsis_rejected(self) -> None:
        from gate import load_schemas, verify_layer1

        schemas = load_schemas()
        rec = make_rec("T-PARA", "Требуется опыт работы с Kubernetes от 2 лет.")
        p1 = make_pass1_single()
        p2 = {
            "O1": make_pass2(
                "O1",
                [
                    make_fact("F1", "K8s", "опыт K8s"),
                    make_fact("F2", "Kubernetes", "Kubernetes ... 2 лет"),
                ],
            )
        }
        res = verify_layer1(rec, p1, p2, schemas)
        self.assertEqual(res["literal_stats"]["layer1_accepted_count"], 0)
        self.assertEqual(res["literal_stats"]["layer1_rejected_count"], 2)
        r_reasons = {
            f["fact_id"]: f["rejection_reasons"]
            for f in res["offers"][0]["rejected_facts"]
        }
        self.assertIn("quote_not_found_verbatim", r_reasons["F1"])
        self.assertIn("quote_not_found_verbatim", r_reasons["F2"])

    def test_cross_offer_span_leak_rejected(self) -> None:
        from gate import load_schemas, verify_layer1

        schemas = load_schemas()
        text = "1. Вакансия Rust.\n2. Заказ Svelte."
        rec = make_rec("T-LEAK", text)
        p1 = {
            "pii_incident": False,
            "shared_context_spans": [],
            "non_offer_reason": None,
            "offers": [
                {
                    "offer_id": "O1",
                    "offer_type": "vacancy",
                    "ambiguity_reason": None,
                    "boundary_mode": "excerpt_range",
                    "start_quote": "1. Вакансия",
                    "end_quote": "Rust.",
                    "evidence_spans": [],
                },
                {
                    "offer_id": "O2",
                    "offer_type": "project_order",
                    "ambiguity_reason": None,
                    "boundary_mode": "excerpt_range",
                    "start_quote": "2. Заказ",
                    "end_quote": "Svelte.",
                    "evidence_spans": [],
                },
            ],
        }
        p2 = {
            "O1": make_pass2("O1", [make_fact("F1", "Svelte", "Svelte")]),
            "O2": make_pass2("O2", [make_fact("F1", "Svelte", "Svelte")]),
        }
        res = verify_layer1(rec, p1, p2, schemas)
        self.assertEqual(res["literal_stats"]["cross_offer_leak_count"], 1)
        self.assertEqual(len(res["offers"][0]["rejected_facts"]), 1)
        self.assertIn(
            "cross_offer_span_leak",
            res["offers"][0]["rejected_facts"][0]["rejection_reasons"],
        )

    def test_empty_document_rejects_offer(self) -> None:
        from gate import load_schemas, verify_layer1

        schemas = load_schemas()
        rec = make_rec("CTL-12", "")
        res = verify_layer1(rec, make_pass1_single(), {"O1": make_pass2("O1", [])}, schemas)
        self.assertGreaterEqual(res["literal_stats"]["boundary_error_count"], 1)
        self.assertTrue(any("false_offer_on_empty" in e for e in res["boundary_errors"]))

    def test_nested_logic_dag_compiles_to_tree(self) -> None:
        from gate import load_schemas, verify_layer1

        schemas = load_schemas()
        text = "Если есть дежурства, нужен Grafana или Prometheus и Alertmanager."
        rec = make_rec("T-TREE", text)
        facts = [
            make_fact("F1", "Grafana", "Grafana", scope_type="conditional", scope_label="дежурства", scope_evidence=[make_span("Если есть дежурства", 0, "condition_header")]),
            make_fact("F2", "Prometheus", "Prometheus", scope_type="conditional", scope_label="дежурства", scope_evidence=[make_span("Если есть дежурства", 0, "condition_header")]),
            make_fact("F3", "Alertmanager", "Alertmanager", scope_type="conditional", scope_label="дежурства", scope_evidence=[make_span("Если есть дежурства", 0, "condition_header")]),
        ]
        nodes = [
            {"node_id": "R1", "op": "ref", "fact_id": "F1", "child_ids": [], "condition_fact_id": None, "condition_text": None, "condition_evidence": [], "negation_kind": None, "reason": None},
            {"node_id": "R2", "op": "ref", "fact_id": "F2", "child_ids": [], "condition_fact_id": None, "condition_text": None, "condition_evidence": [], "negation_kind": None, "reason": None},
            {"node_id": "R3", "op": "ref", "fact_id": "F3", "child_ids": [], "condition_fact_id": None, "condition_text": None, "condition_evidence": [], "negation_kind": None, "reason": None},
            {"node_id": "A1", "op": "and", "fact_id": None, "child_ids": ["R2", "R3"], "condition_fact_id": None, "condition_text": None, "condition_evidence": [], "negation_kind": None, "reason": None},
            {"node_id": "O1", "op": "or", "fact_id": None, "child_ids": ["R1", "A1"], "condition_fact_id": None, "condition_text": None, "condition_evidence": [], "negation_kind": None, "reason": None},
            {"node_id": "I1", "op": "if", "fact_id": None, "child_ids": ["O1"], "condition_fact_id": None, "condition_text": "есть дежурства", "condition_evidence": [make_span("Если есть дежурства", 0, "condition_header")], "negation_kind": None, "reason": None},
        ]
        res = verify_layer1(rec, make_pass1_single(), {"O1": make_pass2("O1", facts, nodes, ["I1"])}, schemas)
        self.assertEqual(res["literal_stats"]["logic_error_count"], 0)
        trees = res["offers"][0]["logic_trees"]
        self.assertEqual(len(trees), 1)
        self.assertEqual(trees[0]["op"], "if")
        self.assertEqual(trees[0]["children"][0]["op"], "or")
        self.assertEqual(trees[0]["children"][0]["children"][1]["op"], "and")

    def test_cycle_and_dangling_logic_refs_rejected(self) -> None:
        from gate import compile_logic_trees

        bad_cycle = [
            {"node_id": "N1", "op": "or", "fact_id": None, "child_ids": ["N2"], "condition_fact_id": None, "condition_text": None, "condition_evidence": [], "negation_kind": None, "reason": None},
            {"node_id": "N2", "op": "and", "fact_id": None, "child_ids": ["N1"], "condition_fact_id": None, "condition_text": None, "condition_evidence": [], "negation_kind": None, "reason": None},
        ]
        trees, errors = compile_logic_trees(bad_cycle, ["N1"], {"F1"}, b"abc")
        self.assertEqual(trees, [])
        self.assertTrue(any("cycle" in e for e in errors))

        bad_dangling = [
            {"node_id": "N1", "op": "ref", "fact_id": "F999", "child_ids": [], "condition_fact_id": None, "condition_text": None, "condition_evidence": [], "negation_kind": None, "reason": None},
        ]
        trees2, errors2 = compile_logic_trees(bad_dangling, ["N1"], {"F1"}, b"abc")
        self.assertEqual(trees2, [])
        self.assertTrue(any("dangling_fact_ref" in e for e in errors2))

    def test_anti_flattening_marks_unresolved_without_logic_nodes(self) -> None:
        from gate import load_schemas, verify_layer1

        schemas = load_schemas()
        rec = make_rec("T-FLAT", "PostgreSQL или MySQL. Если дежурства, нужен PagerDuty.")
        facts = [
            make_fact("F1", "PostgreSQL или MySQL", "PostgreSQL или MySQL", alternatives=["PostgreSQL", "MySQL"]),
            make_fact("F2", "PagerDuty при дежурствах", "PagerDuty", scope_type="conditional", scope_label="дежурства"),
        ]
        res = verify_layer1(rec, make_pass1_single(), {"O1": make_pass2("O1", facts)}, schemas)
        l1_map = {f["fact_id"]: f for f in res["offers"][0]["layer1_facts"]}
        self.assertEqual(l1_map["F1"]["structure_status"], "unresolved")
        self.assertEqual(l1_map["F2"]["structure_status"], "unresolved")
        self.assertTrue(res["gate_stats"]["auto_unresolved_count"] >= 2)

    def test_polarity_modality_contradiction_flagged(self) -> None:
        from gate import load_schemas, verify_layer1

        schemas = load_schemas()
        rec = make_rec("T-CONTRA", "Обязателен Go. Kubernetes не требуется.")
        facts = [
            make_fact("F1", "Go", "Обязателен Go", modality="required", polarity="negated", negated=True),
            make_fact("F2", "K8s", "Kubernetes не требуется", modality="not_required", polarity="positive", negated=False),
        ]
        res = verify_layer1(rec, make_pass1_single(), {"O1": make_pass2("O1", facts)}, schemas)
        l1_map = {f["fact_id"]: f for f in res["offers"][0]["layer1_facts"]}
        self.assertEqual(l1_map["F1"]["structure_status"], "unresolved")
        self.assertEqual(l1_map["F2"]["structure_status"], "unresolved")

    def test_invalid_utf8_boundary_helper(self) -> None:
        from gate import is_valid_utf8_slice

        raw = "Привет".encode("utf-8")
        self.assertTrue(is_valid_utf8_slice(raw, 0, 2))
        self.assertFalse(is_valid_utf8_slice(raw, 0, 1))
        self.assertFalse(is_valid_utf8_slice(raw, 3, 1))

    def test_pass2_slice_and_remap_preserves_multioffer_scope(self) -> None:
        from gate import load_schemas, remap_pass2_to_full_doc, slice_offer_for_pass2, verify_layer1_pass1

        schemas = load_schemas()
        text = "Удалённо.\n1. SQL нужен.\n2. SQL плюсом."
        rec = make_rec("T-REMAP", text)
        p1 = {
            "pii_incident": False,
            "shared_context_spans": [{"quote": "Удалённо.", "occurrence_index": 0}],
            "non_offer_reason": None,
            "offers": [
                {"offer_id": "O1", "offer_type": "vacancy", "ambiguity_reason": None, "boundary_mode": "excerpt_range", "start_quote": "1. SQL", "end_quote": "нужен.", "evidence_spans": []},
                {"offer_id": "O2", "offer_type": "vacancy", "ambiguity_reason": None, "boundary_mode": "excerpt_range", "start_quote": "2. SQL", "end_quote": "плюсом.", "evidence_spans": []},
            ],
        }
        res_p1 = verify_layer1_pass1(rec, p1, schemas["pass1_offers_v2_schema"])
        sl2 = slice_offer_for_pass2(rec, res_p1, "O2")
        p2_o2 = make_pass2("O2", [make_fact("F1", "SQL плюсом", "SQL", modality="optional_plus")])
        remapped = remap_pass2_to_full_doc(rec, sl2, p2_o2)
        self.assertEqual(remapped["facts"][0]["evidence"][0]["occurrence_index"], 0)


class VerificationGateAndHandoffTests(unittest.TestCase):
    def test_adversarial_verification_gate_routes_facts(self) -> None:
        from gate import apply_verification_gate, load_schemas, verify_layer1

        schemas = load_schemas()
        text = "NestJS от 2 лет. Redis или Kafka по ситуации. Опыт Python."
        rec = make_rec("T-GATE", text)
        p1 = make_pass1_single()
        p2 = {
            "O1": make_pass2(
                "O1",
                [
                    make_fact("F1", "Опыт NestJS от 2 лет", "NestJS от 2 лет"),
                    make_fact("F2", "TypeScript (inferred)", "NestJS от 2 лет"),
                    make_fact("F3", "Redis или Kafka по ситуации", "Redis или Kafka по ситуации"),
                    make_fact("F4", "Python из другого оффера", "Опыт Python"),
                    make_fact("F5", "Unentailed claim", "Опыт Python"),
                ],
            )
        }
        l1 = verify_layer1(rec, p1, p2, schemas)
        verdicts = {
            "O1": {
                "offer_id": "O1",
                "is_false_offer": False,
                "offer_type_valid": True,
                "offer_reason_code": "ok",
                "fact_verdicts": [
                    {"fact_id": "F1", "entailed_by_evidence": True, "has_ungrounded_inference": False, "structure_valid": True, "modality_valid": True, "scope_valid": True, "offer_mixing": False, "verdict": "accept", "reason_code": "ok"},
                    {"fact_id": "F2", "entailed_by_evidence": False, "has_ungrounded_inference": True, "structure_valid": True, "modality_valid": True, "scope_valid": True, "offer_mixing": False, "verdict": "reject", "reason_code": "inferred_skill"},
                    {"fact_id": "F3", "entailed_by_evidence": True, "has_ungrounded_inference": False, "structure_valid": False, "modality_valid": True, "scope_valid": True, "offer_mixing": False, "verdict": "mark_unresolved", "reason_code": "ambiguous_precedence"},
                    {"fact_id": "F4", "entailed_by_evidence": True, "has_ungrounded_inference": False, "structure_valid": True, "modality_valid": True, "scope_valid": True, "offer_mixing": True, "verdict": "reject", "reason_code": "offer_mixing"},
                    {"fact_id": "F5", "entailed_by_evidence": False, "has_ungrounded_inference": False, "structure_valid": True, "modality_valid": True, "scope_valid": True, "offer_mixing": False, "verdict": "accept", "reason_code": "bad_override"},
                ],
                "logic_verdicts": [],
                "summary_notes": "ok",
            }
        }
        final = apply_verification_gate(l1, verdicts, schemas)
        off = final["offers"][0]
        self.assertEqual([f["fact_id"] for f in off["accepted_facts"]], ["F1"])
        self.assertEqual([f["fact_id"] for f in off["unresolved_facts"]], ["F3"])
        rejected_ids = sorted(f["fact_id"] for f in off["rejected_facts"])
        self.assertEqual(rejected_ids, ["F2", "F4", "F5"])

    def test_logic_tree_downgraded_when_referenced_fact_rejected(self) -> None:
        from gate import apply_verification_gate, load_schemas, verify_layer1

        schemas = load_schemas()
        rec = make_rec("T-PROP", "Опыт PostgreSQL или MySQL.")
        p1 = make_pass1_single()
        p2 = {
            "O1": make_pass2(
                "O1",
                [
                    make_fact("F1", "PostgreSQL", "PostgreSQL", alternatives=["PostgreSQL", "MySQL"]),
                    make_fact("F2", "MySQL", "MySQL", alternatives=["PostgreSQL", "MySQL"]),
                ],
                logic_nodes=[
                    {"node_id": "R1", "op": "ref", "fact_id": "F1", "child_ids": [], "condition_fact_id": None, "condition_text": None, "condition_evidence": [], "negation_kind": None, "reason": None},
                    {"node_id": "R2", "op": "ref", "fact_id": "F2", "child_ids": [], "condition_fact_id": None, "condition_text": None, "condition_evidence": [], "negation_kind": None, "reason": None},
                    {"node_id": "L1", "op": "or", "fact_id": None, "child_ids": ["R1", "R2"], "condition_fact_id": None, "condition_text": None, "condition_evidence": [], "negation_kind": None, "reason": None},
                ],
                roots=["L1"],
            )
        }
        l1 = verify_layer1(rec, p1, p2, schemas)
        verdicts = {
            "O1": {
                "offer_id": "O1",
                "is_false_offer": False,
                "offer_type_valid": True,
                "offer_reason_code": "ok",
                "fact_verdicts": [
                    {"fact_id": "F1", "entailed_by_evidence": False, "has_ungrounded_inference": False, "structure_valid": False, "modality_valid": True, "scope_valid": True, "offer_mixing": False, "verdict": "reject", "reason_code": "split_or_alternative"},
                    {"fact_id": "F2", "entailed_by_evidence": True, "has_ungrounded_inference": False, "structure_valid": True, "modality_valid": True, "scope_valid": True, "offer_mixing": False, "verdict": "accept", "reason_code": "ok"},
                ],
                "logic_verdicts": [
                    {"root_id": "L1", "structure_valid": True, "no_flattening": True, "scope_valid": True, "verdict": "accept", "reason_code": "ok"},
                ],
                "summary_notes": "ok",
            }
        }
        final = apply_verification_gate(l1, verdicts, schemas)
        self.assertEqual(final["offers"][0]["logic_trees"][0]["verification_status"], "rejected")

    def test_g03_handoff_excludes_rejected_and_preserves_provenance_and_symbols(self) -> None:
        from gate import apply_verification_gate, export_g03_handoff, load_schemas, validate_schema, verify_layer1

        schemas = load_schemas()
        text = "Требуется C, C++, C# и .NET не требуется. Redis или Kafka?"
        rec = make_rec("T-G03", text)
        p1 = make_pass1_single()
        p2 = {
            "O1": make_pass2(
                "O1",
                [
                    make_fact("F1", "Требуется C++", "C++"),
                    make_fact("F2", ".NET не требуется", ".NET не требуется", modality="not_required", polarity="negated", negated=True),
                    make_fact("F3", "Redis или Kafka?", "Redis или Kafka?", structure_status="unresolved", unresolved_reason="ambiguous_or"),
                    make_fact("F4", "Inferred Java", "C++"),
                ],
            )
        }
        l1 = verify_layer1(rec, p1, p2, schemas)
        verdicts = {
            "O1": {
                "offer_id": "O1",
                "is_false_offer": False,
                "offer_type_valid": True,
                "offer_reason_code": "ok",
                "fact_verdicts": [
                    {"fact_id": "F1", "entailed_by_evidence": True, "has_ungrounded_inference": False, "structure_valid": True, "modality_valid": True, "scope_valid": True, "offer_mixing": False, "verdict": "accept", "reason_code": "ok"},
                    {"fact_id": "F2", "entailed_by_evidence": True, "has_ungrounded_inference": False, "structure_valid": True, "modality_valid": True, "scope_valid": True, "offer_mixing": False, "verdict": "accept", "reason_code": "ok"},
                    {"fact_id": "F3", "entailed_by_evidence": True, "has_ungrounded_inference": False, "structure_valid": False, "modality_valid": True, "scope_valid": True, "offer_mixing": False, "verdict": "mark_unresolved", "reason_code": "ambiguous_or"},
                    {"fact_id": "F4", "entailed_by_evidence": False, "has_ungrounded_inference": True, "structure_valid": True, "modality_valid": True, "scope_valid": True, "offer_mixing": False, "verdict": "reject", "reason_code": "inferred_skill"},
                ],
                "logic_verdicts": [],
                "summary_notes": "ok",
            }
        }
        final = apply_verification_gate(l1, verdicts, schemas)
        handoff = export_g03_handoff(final, extractor_version="g02-cand-c-v2.0")
        errors = validate_schema(handoff, schemas["g03_handoff_v2_schema"])
        self.assertEqual(errors, [])
        self.assertEqual(handoff["dropped_rejected_fact_count"], 1)
        self.assertEqual(handoff["unresolved_fact_count"], 1)
        ids = [f["fact_id"] for f in handoff["facts"]]
        self.assertEqual(ids, ["F1", "F2", "F3"])
        self.assertNotIn("F4", ids)
        f3 = next(f for f in handoff["facts"] if f["fact_id"] == "F3")
        self.assertEqual(f3["verification_status"], "unresolved")
        self.assertEqual(f3["provenance"]["verification_level"], "layer1_verified_structure_unresolved")
        self.assertEqual(f3["provenance"]["original_sha256"], rec["text_sha256"])


def _accept_verdict(fact_id: str) -> dict:
    return {
        "fact_id": fact_id,
        "entailed_by_evidence": True,
        "has_ungrounded_inference": False,
        "structure_valid": True,
        "modality_valid": True,
        "scope_valid": True,
        "offer_mixing": False,
        "verdict": "accept",
        "reason_code": "ok",
    }


def _reject_verdict(fact_id: str, reason: str = "not_entailed") -> dict:
    return {
        "fact_id": fact_id,
        "entailed_by_evidence": False,
        "has_ungrounded_inference": False,
        "structure_valid": False,
        "modality_valid": True,
        "scope_valid": True,
        "offer_mixing": False,
        "verdict": "reject",
        "reason_code": reason,
    }


class FailClosedGateRegressionTests(unittest.TestCase):
    def test_blocker1_invalid_excerpt_boundary_rejects_facts_and_blocks_handoff(self) -> None:
        from gate import apply_verification_gate, export_g03_handoff, load_schemas, verify_layer1

        schemas = load_schemas()
        rec = make_rec("T-BLK1", "Rust or Python.")
        p1 = {
            "pii_incident": False,
            "shared_context_spans": [],
            "non_offer_reason": None,
            "offers": [
                {
                    "offer_id": "O1",
                    "offer_type": "vacancy",
                    "ambiguity_reason": None,
                    "boundary_mode": "excerpt_range",
                    "start_quote": "missing anchor",
                    "end_quote": "Python.",
                    "evidence_spans": [],
                }
            ],
        }
        p2 = {"O1": make_pass2("O1", [make_fact("F1", "Python", "Python")])}
        l1 = verify_layer1(rec, p1, p2, schemas)
        self.assertFalse(l1["offers"][0]["boundary_valid"])
        verdicts = {
            "O1": {
                "offer_id": "O1",
                "is_false_offer": False,
                "offer_type_valid": True,
                "offer_reason_code": "ok",
                "fact_verdicts": [_accept_verdict("F1")],
                "logic_verdicts": [],
                "summary_notes": "ok",
            }
        }
        final = apply_verification_gate(l1, verdicts, schemas)
        off = final["offers"][0]
        self.assertFalse(off["boundary_valid"])
        self.assertEqual(off["accepted_facts"], [])
        self.assertEqual(off["unresolved_facts"], [])
        self.assertEqual(len(off["rejected_facts"]), 1)
        handoff = export_g03_handoff(final)
        self.assertEqual(handoff["offers"], [])
        self.assertEqual(handoff["facts"], [])
        self.assertEqual(handoff["dropped_rejected_fact_count"], 1)

    def test_blocker2_verifier_offer_id_mismatch_and_invalid_offer_type_blocked(self) -> None:
        from gate import apply_verification_gate, export_g03_handoff, load_schemas, verify_layer1

        schemas = load_schemas()
        rec = make_rec("T-BLK2", "Rust or Python.")
        p1 = make_pass1_single()
        p2 = {"O1": make_pass2("O1", [make_fact("F1", "Python", "Python")])}
        l1 = verify_layer1(rec, p1, p2, schemas)

        cases = [
            ("oid_mismatch", {"offer_id": "O999", "is_false_offer": False, "offer_type_valid": True, "offer_reason_code": "ok", "fact_verdicts": [_accept_verdict("F1")], "logic_verdicts": [], "summary_notes": "ok"}),
            ("offer_type_invalid", {"offer_id": "O1", "is_false_offer": False, "offer_type_valid": False, "offer_reason_code": "type_mismatch", "fact_verdicts": [_accept_verdict("F1")], "logic_verdicts": [], "summary_notes": "ok"}),
            ("schema_invalid", {"offer_id": "O1", "is_false_offer": False, "offer_type_valid": True, "offer_reason_code": "ok", "fact_verdicts": [{**_accept_verdict("F1"), "verdict": "maybe"}], "logic_verdicts": [], "summary_notes": "ok"}),
        ]
        for label, ver in cases:
            with self.subTest(case=label):
                final = apply_verification_gate(l1, {"O1": ver}, schemas)
                off = final["offers"][0]
                self.assertEqual(off["accepted_facts"], [])
                self.assertFalse(off["verifier_meta"]["offer_gate_passed"])
                handoff = export_g03_handoff(final)
                self.assertEqual(handoff["offers"], [])
                self.assertEqual(handoff["facts"], [])
                self.assertEqual(handoff["dropped_rejected_fact_count"], 1)

    def test_blocker3_rejected_or_sibling_moves_survivor_to_unresolved_without_rejected_refs(self) -> None:
        from gate import apply_verification_gate, export_g03_handoff, load_schemas, verify_layer1

        schemas = load_schemas()
        rec = make_rec("T-BLK3", "Rust or Python.")
        p1 = make_pass1_single()
        p2 = {
            "O1": make_pass2(
                "O1",
                [
                    make_fact("F1", "Rust", "Rust", alternatives=["Rust", "Python"]),
                    make_fact("F2", "Python", "Python", alternatives=["Rust", "Python"]),
                ],
                logic_nodes=[
                    {"node_id": "R1", "op": "ref", "fact_id": "F1", "child_ids": [], "condition_fact_id": None, "condition_text": None, "condition_evidence": [], "negation_kind": None, "reason": None},
                    {"node_id": "R2", "op": "ref", "fact_id": "F2", "child_ids": [], "condition_fact_id": None, "condition_text": None, "condition_evidence": [], "negation_kind": None, "reason": None},
                    {"node_id": "L1", "op": "or", "fact_id": None, "child_ids": ["R1", "R2"], "condition_fact_id": None, "condition_text": None, "condition_evidence": [], "negation_kind": None, "reason": None},
                ],
                roots=["L1"],
            )
        }
        l1 = verify_layer1(rec, p1, p2, schemas)

        ver_rej = {
            "O1": {
                "offer_id": "O1",
                "is_false_offer": False,
                "offer_type_valid": True,
                "offer_reason_code": "ok",
                "fact_verdicts": [_reject_verdict("F1", "not_entailed"), _accept_verdict("F2")],
                "logic_verdicts": [{"root_id": "L1", "structure_valid": True, "no_flattening": True, "scope_valid": True, "verdict": "accept", "reason_code": "ok"}],
                "summary_notes": "ok",
            }
        }
        final_rej = apply_verification_gate(l1, ver_rej, schemas)
        off = final_rej["offers"][0]
        self.assertEqual(off["accepted_facts"], [])
        self.assertEqual([f["fact_id"] for f in off["rejected_facts"]], ["F1"])
        self.assertEqual([f["fact_id"] for f in off["unresolved_facts"]], ["F2"])
        self.assertIn("broken_logic_expression_rejected_sibling", off["unresolved_facts"][0]["unresolved_reason"])
        self.assertEqual(off["logic_trees"][0]["verification_status"], "rejected")

        handoff = export_g03_handoff(final_rej)
        self.assertEqual(handoff["logic_trees"], [])
        self.assertEqual(len(handoff["facts"]), 1)
        f2_out = handoff["facts"][0]
        self.assertEqual(f2_out["fact_id"], "F2")
        self.assertEqual(f2_out["verification_status"], "unresolved")
        self.assertIsNone(f2_out["logic_tree"])
        self.assertNotIn('"F1"', json.dumps(handoff))

        # Unresolved sibling must also pull accepted sibling into unresolved
        ver_unr = {
            "O1": {
                "offer_id": "O1",
                "is_false_offer": False,
                "offer_type_valid": True,
                "offer_reason_code": "ok",
                "fact_verdicts": [
                    {**_accept_verdict("F1"), "structure_valid": False, "verdict": "mark_unresolved", "reason_code": "ambiguous_or"},
                    _accept_verdict("F2"),
                ],
                "logic_verdicts": [{"root_id": "L1", "structure_valid": True, "no_flattening": True, "scope_valid": True, "verdict": "accept", "reason_code": "ok"}],
                "summary_notes": "ok",
            }
        }
        final_unr = apply_verification_gate(l1, ver_unr, schemas)
        off_u = final_unr["offers"][0]
        self.assertEqual(off_u["accepted_facts"], [])
        self.assertEqual(sorted(f["fact_id"] for f in off_u["unresolved_facts"]), ["F1", "F2"])
        self.assertEqual(off_u["logic_trees"][0]["verification_status"], "unresolved")
        h_unr = export_g03_handoff(final_unr)
        self.assertEqual(len(h_unr["logic_trees"]), 1)
        self.assertEqual(h_unr["logic_trees"][0]["tree"]["verification_status"], "unresolved")

    def test_blocker4_dangling_dag_root_marks_fact_unresolved_no_dangling_refs(self) -> None:
        from gate import apply_verification_gate, export_g03_handoff, load_schemas, verify_layer1

        schemas = load_schemas()
        rec = make_rec("T-BLK4", "Rust or Python.")
        p1 = make_pass1_single()
        p2 = {
            "O1": make_pass2(
                "O1",
                [make_fact("F1", "Rust", "Rust")],
                logic_nodes=[
                    {"node_id": "R1", "op": "ref", "fact_id": "F1", "child_ids": [], "condition_fact_id": None, "condition_text": None, "condition_evidence": [], "negation_kind": None, "reason": None},
                    {"node_id": "L1", "op": "or", "fact_id": None, "child_ids": ["R1", "missing"], "condition_fact_id": None, "condition_text": None, "condition_evidence": [], "negation_kind": None, "reason": None},
                ],
                roots=["L1"],
            )
        }
        l1 = verify_layer1(rec, p1, p2, schemas)
        self.assertIn("dangling_node_ref:missing", l1["offers"][0]["logic_errors"])
        verdicts = {
            "O1": {
                "offer_id": "O1",
                "is_false_offer": False,
                "offer_type_valid": True,
                "offer_reason_code": "ok",
                "fact_verdicts": [_accept_verdict("F1")],
                "logic_verdicts": [],
                "summary_notes": "ok",
            }
        }
        final = apply_verification_gate(l1, verdicts, schemas)
        off = final["offers"][0]
        self.assertEqual(off["accepted_facts"], [])
        self.assertEqual([f["fact_id"] for f in off["unresolved_facts"]], ["F1"])
        self.assertIn("broken_logic_dag", off["unresolved_facts"][0]["unresolved_reason"])
        handoff = export_g03_handoff(final)
        self.assertEqual(handoff["logic_trees"], [])
        self.assertEqual(len(handoff["facts"]), 1)
        self.assertEqual(handoff["facts"][0]["verification_status"], "unresolved")
        self.assertIsNone(handoff["facts"][0]["logic_tree"])

        # Unattributed ghost root must also block flat acceptance
        p2_ghost = {
            "O1": make_pass2(
                "O1",
                [make_fact("F1", "Rust", "Rust")],
                logic_nodes=[
                    {"node_id": "R1", "op": "ref", "fact_id": "F1", "child_ids": [], "condition_fact_id": None, "condition_text": None, "condition_evidence": [], "negation_kind": None, "reason": None},
                ],
                roots=["L_ghost"],
            )
        }
        l1_g = verify_layer1(rec, p1, p2_ghost, schemas)
        final_g = apply_verification_gate(l1_g, verdicts, schemas)
        self.assertEqual(final_g["offers"][0]["accepted_facts"], [])
        self.assertEqual([f["fact_id"] for f in final_g["offers"][0]["unresolved_facts"]], ["F1"])
        self.assertIn("unattributed_logic_dag_error", final_g["offers"][0]["unresolved_facts"][0]["unresolved_reason"])

    def test_hash_mismatch_and_schema_format_errors_fail_closed(self) -> None:
        from gate import apply_verification_gate, export_g03_handoff, load_schemas, verify_layer1

        schemas = load_schemas()
        rec_bad_sha = {**make_rec("T-SHA", "Rust."), "text_sha256": "0" * 64}
        p1 = make_pass1_single()
        p2 = {"O1": make_pass2("O1", [make_fact("F1", "Rust", "Rust")])}
        ver = {"O1": {"offer_id": "O1", "is_false_offer": False, "offer_type_valid": True, "offer_reason_code": "ok", "fact_verdicts": [_accept_verdict("F1")], "logic_verdicts": [], "summary_notes": "ok"}}

        l1_sha = verify_layer1(rec_bad_sha, p1, p2, schemas)
        self.assertFalse(l1_sha["format_valid"])
        final_sha = apply_verification_gate(l1_sha, ver, schemas)
        self.assertEqual(final_sha["offers"][0]["accepted_facts"], [])
        h_sha = export_g03_handoff(final_sha)
        self.assertEqual(h_sha["offers"], [])
        self.assertEqual(h_sha["facts"], [])

        rec = make_rec("T-FMT", "Rust.")
        p1_bad = make_pass1_single(offer_type="invalid_type")
        l1_p1 = verify_layer1(rec, p1_bad, p2, schemas)
        final_p1 = apply_verification_gate(l1_p1, ver, schemas)
        self.assertEqual(final_p1["offers"][0]["accepted_facts"], [])
        self.assertEqual(export_g03_handoff(final_p1)["offers"], [])

        p2_bad_oid = {"O1": make_pass2("O999", [make_fact("F1", "Rust", "Rust")])}
        l1_p2 = verify_layer1(rec, p1, p2_bad_oid, schemas)
        final_p2 = apply_verification_gate(l1_p2, ver, schemas)
        self.assertEqual(final_p2["offers"][0]["accepted_facts"], [])
        self.assertEqual(export_g03_handoff(final_p2)["offers"], [])

    def test_duplicate_ids_in_pass1_pass2_and_verifier_fail_closed(self) -> None:
        from gate import apply_verification_gate, export_g03_handoff, load_schemas, verify_layer1

        schemas = load_schemas()
        rec = make_rec("T-DUP", "Rust or Python.")
        ver_ok = {"offer_id": "O1", "is_false_offer": False, "offer_type_valid": True, "offer_reason_code": "ok", "fact_verdicts": [_accept_verdict("F1")], "logic_verdicts": [], "summary_notes": "ok"}

        # Duplicate offer_id in Pass 1
        p1_dup = {
            "pii_incident": False,
            "shared_context_spans": [],
            "non_offer_reason": None,
            "offers": [
                {"offer_id": "O1", "offer_type": "vacancy", "ambiguity_reason": None, "boundary_mode": "full_document", "start_quote": None, "end_quote": None, "evidence_spans": []},
                {"offer_id": "O1", "offer_type": "vacancy", "ambiguity_reason": None, "boundary_mode": "full_document", "start_quote": None, "end_quote": None, "evidence_spans": []},
            ],
        }
        p2_one = {"O1": make_pass2("O1", [make_fact("F1", "Rust", "Rust")])}
        l1_do = verify_layer1(rec, p1_dup, p2_one, schemas)
        self.assertTrue(all(not o["boundary_valid"] for o in l1_do["offers"]))
        final_do = apply_verification_gate(l1_do, {"O1": ver_ok}, schemas)
        self.assertEqual(export_g03_handoff(final_do)["offers"], [])

        # Duplicate fact_id in Pass 2
        p1 = make_pass1_single()
        p2_df = {"O1": make_pass2("O1", [make_fact("F1", "Rust", "Rust"), make_fact("F1", "Python", "Python")])}
        l1_df = verify_layer1(rec, p1, p2_df, schemas)
        final_df = apply_verification_gate(l1_df, {"O1": ver_ok}, schemas)
        self.assertEqual(final_df["offers"][0]["accepted_facts"], [])
        self.assertEqual(len(final_df["offers"][0]["rejected_facts"]), 2)
        self.assertTrue(all("duplicate_fact_id" in f["rejection_reasons"] for f in final_df["offers"][0]["rejected_facts"]))

        # Duplicate fact_id in verifier fact_verdicts (reject then accept)
        l1_ok = verify_layer1(rec, p1, p2_one, schemas)
        ver_dup_fv = {**ver_ok, "fact_verdicts": [_reject_verdict("F1"), _accept_verdict("F1")]}
        final_dvf = apply_verification_gate(l1_ok, {"O1": ver_dup_fv}, schemas)
        self.assertEqual(final_dvf["offers"][0]["accepted_facts"], [])
        self.assertIn("duplicate_verifier_fact_id", final_dvf["offers"][0]["rejected_facts"][0]["rejection_reasons"])

        # Duplicate root_id in verifier logic_verdicts (reject then accept)
        p2_tree = {
            "O1": make_pass2(
                "O1",
                [make_fact("F1", "Rust", "Rust"), make_fact("F2", "Python", "Python")],
                logic_nodes=[
                    {"node_id": "R1", "op": "ref", "fact_id": "F1", "child_ids": [], "condition_fact_id": None, "condition_text": None, "condition_evidence": [], "negation_kind": None, "reason": None},
                    {"node_id": "R2", "op": "ref", "fact_id": "F2", "child_ids": [], "condition_fact_id": None, "condition_text": None, "condition_evidence": [], "negation_kind": None, "reason": None},
                    {"node_id": "L1", "op": "or", "fact_id": None, "child_ids": ["R1", "R2"], "condition_fact_id": None, "condition_text": None, "condition_evidence": [], "negation_kind": None, "reason": None},
                ],
                roots=["L1"],
            )
        }
        l1_tree = verify_layer1(rec, p1, p2_tree, schemas)
        ver_dup_lv = {
            "offer_id": "O1",
            "is_false_offer": False,
            "offer_type_valid": True,
            "offer_reason_code": "ok",
            "fact_verdicts": [_accept_verdict("F1"), _accept_verdict("F2")],
            "logic_verdicts": [
                {"root_id": "L1", "structure_valid": False, "no_flattening": False, "scope_valid": True, "verdict": "reject", "reason_code": "bad_tree"},
                {"root_id": "L1", "structure_valid": True, "no_flattening": True, "scope_valid": True, "verdict": "accept", "reason_code": "ok"},
            ],
            "summary_notes": "ok",
        }
        final_dvl = apply_verification_gate(l1_tree, {"O1": ver_dup_lv}, schemas)
        self.assertEqual(final_dvl["offers"][0]["accepted_facts"], [])
        self.assertEqual(final_dvl["offers"][0]["logic_trees"][0]["verification_status"], "rejected")

    def test_valid_unchanged_offer_and_nested_tree_passes_end_to_end(self) -> None:
        from gate import apply_verification_gate, export_g03_handoff, load_schemas, validate_schema, verify_layer1

        schemas = load_schemas()
        text = "Если есть дежурства, нужен Grafana или Prometheus и Alertmanager."
        rec = make_rec("T-OK-TREE", text)
        p1 = make_pass1_single()
        cond_ev = [make_span("Если есть дежурства", 0, "condition_header")]
        p2 = {
            "O1": make_pass2(
                "O1",
                [
                    make_fact("F1", "Grafana", "Grafana", scope_type="conditional", scope_label="дежурства", scope_evidence=cond_ev),
                    make_fact("F2", "Prometheus", "Prometheus", scope_type="conditional", scope_label="дежурства", scope_evidence=cond_ev),
                    make_fact("F3", "Alertmanager", "Alertmanager", scope_type="conditional", scope_label="дежурства", scope_evidence=cond_ev),
                ],
                logic_nodes=[
                    {"node_id": "R1", "op": "ref", "fact_id": "F1", "child_ids": [], "condition_fact_id": None, "condition_text": None, "condition_evidence": [], "negation_kind": None, "reason": None},
                    {"node_id": "R2", "op": "ref", "fact_id": "F2", "child_ids": [], "condition_fact_id": None, "condition_text": None, "condition_evidence": [], "negation_kind": None, "reason": None},
                    {"node_id": "R3", "op": "ref", "fact_id": "F3", "child_ids": [], "condition_fact_id": None, "condition_text": None, "condition_evidence": [], "negation_kind": None, "reason": None},
                    {"node_id": "A1", "op": "and", "fact_id": None, "child_ids": ["R2", "R3"], "condition_fact_id": None, "condition_text": None, "condition_evidence": [], "negation_kind": None, "reason": None},
                    {"node_id": "O1_OR", "op": "or", "fact_id": None, "child_ids": ["R1", "A1"], "condition_fact_id": None, "condition_text": None, "condition_evidence": [], "negation_kind": None, "reason": None},
                    {"node_id": "I1", "op": "if", "fact_id": None, "child_ids": ["O1_OR"], "condition_fact_id": None, "condition_text": "есть дежурства", "condition_evidence": cond_ev, "negation_kind": None, "reason": None},
                ],
                roots=["I1"],
            )
        }
        l1 = verify_layer1(rec, p1, p2, schemas)
        ver = {
            "O1": {
                "offer_id": "O1",
                "is_false_offer": False,
                "offer_type_valid": True,
                "offer_reason_code": "ok",
                "fact_verdicts": [_accept_verdict("F1"), _accept_verdict("F2"), _accept_verdict("F3")],
                "logic_verdicts": [{"root_id": "I1", "structure_valid": True, "no_flattening": True, "scope_valid": True, "verdict": "accept", "reason_code": "ok"}],
                "summary_notes": "ok",
            }
        }
        final = apply_verification_gate(l1, ver, schemas)
        self.assertTrue(final["format_valid"], final["format_errors"])
        self.assertEqual([f["fact_id"] for f in final["offers"][0]["accepted_facts"]], ["F1", "F2", "F3"])
        self.assertEqual(final["offers"][0]["unresolved_facts"], [])
        self.assertEqual(final["offers"][0]["rejected_facts"], [])
        handoff = export_g03_handoff(final, extractor_version="g02-cand-c-v2.1")
        self.assertEqual(validate_schema(handoff, schemas["g03_handoff_v2_schema"]), [])
        self.assertEqual(len(handoff["offers"]), 1)
        self.assertEqual(len(handoff["facts"]), 3)
        self.assertEqual(handoff["unresolved_fact_count"], 0)
        self.assertEqual(handoff["dropped_rejected_fact_count"], 0)
        self.assertEqual(len(handoff["logic_trees"]), 1)
        self.assertEqual(handoff["logic_trees"][0]["tree"]["op"], "if")
        self.assertEqual(handoff["facts"][0]["logic_tree"]["op"], "if")

    def test_legacy_v2_0_layer1_artifact_not_silently_upgraded_by_apply_verification_gate(self) -> None:
        from gate import apply_verification_gate, export_g03_handoff, load_schemas, verify_layer1

        schemas = load_schemas()
        rec = make_rec("T-LEG-L1", "Rust.")
        p1 = make_pass1_single()
        p2 = {"O1": make_pass2("O1", [make_fact("F1", "Rust", "Rust")])}
        l1 = verify_layer1(rec, p1, p2, schemas)
        ver = {"O1": {"offer_id": "O1", "is_false_offer": False, "offer_type_valid": True, "offer_reason_code": "ok", "fact_verdicts": [_accept_verdict("F1")], "logic_verdicts": [], "summary_notes": "ok"}}

        # Simulate legacy v2.0 Layer-1 artifacts (missing gate_version or old version / missing document_valid)
        for label, mut in (
            ("missing_gate_version", lambda d: (d.pop("gate_version", None), d.pop("document_valid", None))),
            ("old_gate_version", lambda d: d.__setitem__("gate_version", "g02-gate-v2.0")),
            ("missing_document_valid", lambda d: d.pop("document_valid", None)),
        ):
            with self.subTest(case=label):
                legacy_l1 = json.loads(json.dumps(l1))
                mut(legacy_l1)
                final = apply_verification_gate(legacy_l1, ver, schemas)
                self.assertFalse(final["document_valid"])
                self.assertFalse(final["format_valid"])
                self.assertIn("legacy_or_incompatible_layer1_gate_version", final["document_errors"])
                self.assertEqual(final["offers"][0]["accepted_facts"], [])
                self.assertEqual(final["offers"][0]["unresolved_facts"], [])
                self.assertFalse(final["offers"][0]["verifier_meta"]["offer_gate_passed"])
                handoff = export_g03_handoff(final)
                self.assertEqual(handoff["offers"], [])
                self.assertEqual(handoff["facts"], [])

    def test_legacy_and_incomplete_verified_artifacts_rejected_by_handoff_and_cli(self) -> None:
        from gate import apply_verification_gate, export_g03_handoff, load_schemas, verify_layer1

        schemas = load_schemas()
        rec = make_rec("T-LEG-VER", "Rust or Python.")
        p1 = make_pass1_single()
        p2 = {
            "O1": make_pass2(
                "O1",
                [
                    make_fact("F1", "Rust", "Rust", alternatives=["Rust", "Python"]),
                    make_fact("F2", "Python", "Python", alternatives=["Rust", "Python"]),
                ],
                logic_nodes=[
                    {"node_id": "R1", "op": "ref", "fact_id": "F1", "child_ids": [], "condition_fact_id": None, "condition_text": None, "condition_evidence": [], "negation_kind": None, "reason": None},
                    {"node_id": "R2", "op": "ref", "fact_id": "F2", "child_ids": [], "condition_fact_id": None, "condition_text": None, "condition_evidence": [], "negation_kind": None, "reason": None},
                    {"node_id": "L1", "op": "or", "fact_id": None, "child_ids": ["R1", "R2"], "condition_fact_id": None, "condition_text": None, "condition_evidence": [], "negation_kind": None, "reason": None},
                ],
                roots=["L1"],
            )
        }
        l1 = verify_layer1(rec, p1, p2, schemas)
        ver = {
            "O1": {
                "offer_id": "O1",
                "is_false_offer": False,
                "offer_type_valid": True,
                "offer_reason_code": "ok",
                "fact_verdicts": [_accept_verdict("F1"), _accept_verdict("F2")],
                "logic_verdicts": [{"root_id": "L1", "structure_valid": True, "no_flattening": True, "scope_valid": True, "verdict": "accept", "reason_code": "ok"}],
                "summary_notes": "ok",
            }
        }
        valid_v21 = apply_verification_gate(l1, ver, schemas)

        # Case A: legacy v2.0 verified artifact (no gate_version, no document_valid, no offer_gate_passed)
        legacy_v20 = json.loads(json.dumps(valid_v21))
        legacy_v20.pop("gate_version", None)
        legacy_v20.pop("document_valid", None)
        legacy_v20["offers"][0]["verifier_meta"].pop("offer_gate_passed", None)
        with self.assertRaises(ValueError):
            export_g03_handoff(legacy_v20)

        with TemporaryDirectory() as tmp:
            leg_path = Path(tmp) / "legacy.verified.json"
            out_path = Path(tmp) / "legacy.handoff.json"
            leg_path.write_text(json.dumps(legacy_v20, ensure_ascii=False), encoding="utf-8")
            proc = subprocess.run(
                [sys.executable, str(HERE / "gate.py"), "handoff", "--verified", str(leg_path), "--output", str(out_path)],
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertNotEqual(proc.returncode, 0)
            self.assertFalse(out_path.exists())
            payload = json.loads(proc.stdout)
            self.assertFalse(payload["ok"])

        # Case B: missing explicit offer_gate_passed or pass2_invalid
        missing_ogp = json.loads(json.dumps(valid_v21))
        missing_ogp["offers"][0]["verifier_meta"].pop("offer_gate_passed", None)
        with self.assertRaises(ValueError):
            export_g03_handoff(missing_ogp)

        missing_p2 = json.loads(json.dumps(valid_v21))
        missing_p2["offers"][0].pop("pass2_invalid", None)
        with self.assertRaises(ValueError):
            export_g03_handoff(missing_p2)

        # Case C1: legacy v2.0 artifact with rejected OR tree + accepted survivor
        legacy_rej_tree = json.loads(json.dumps(legacy_v20))
        legacy_rej_tree["offers"][0]["logic_trees"][0]["verification_status"] = "rejected"
        f1 = legacy_rej_tree["offers"][0]["accepted_facts"].pop(0)
        legacy_rej_tree["offers"][0]["rejected_facts"].append(f1)
        with self.assertRaises(ValueError):
            export_g03_handoff(legacy_rej_tree)

        # Case C2: tampered v2.1 artifact with rejected/invalid OR tree + accepted survivor
        tampered_v21 = json.loads(json.dumps(valid_v21))
        tampered_v21["offers"][0]["logic_trees"][0]["verification_status"] = "rejected"
        f1_t = tampered_v21["offers"][0]["accepted_facts"].pop(0)
        tampered_v21["offers"][0]["rejected_facts"].append(f1_t)
        with self.assertRaises(ValueError):
            export_g03_handoff(tampered_v21)

        with TemporaryDirectory() as tmp:
            tamp_path = Path(tmp) / "tampered.verified.json"
            out_path = Path(tmp) / "tampered.handoff.json"
            tamp_path.write_text(json.dumps(tampered_v21, ensure_ascii=False), encoding="utf-8")
            proc = subprocess.run(
                [sys.executable, str(HERE / "gate.py"), "handoff", "--verified", str(tamp_path), "--output", str(out_path)],
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertNotEqual(proc.returncode, 0)
            self.assertFalse(out_path.exists())
            self.assertFalse(json.loads(proc.stdout)["ok"])

        # Case C3: tampered v2.1 artifact with unresolved OR tree + accepted survivor
        tampered_unr = json.loads(json.dumps(valid_v21))
        tampered_unr["offers"][0]["logic_trees"][0]["verification_status"] = "unresolved"
        with self.assertRaises(ValueError):
            export_g03_handoff(tampered_unr)

    def test_blocker5_missing_roots_and_partial_roots_block_unconditional_acceptance(self) -> None:
        from gate import apply_verification_gate, export_g03_handoff, load_schemas, verify_layer1

        schemas = load_schemas()
        rec = make_rec("T-BLK5A", "Rust or Python.")
        p1 = make_pass1_single()
        or_nodes = [
            {"node_id": "R1", "op": "ref", "fact_id": "F1", "child_ids": [], "condition_fact_id": None, "condition_text": None, "condition_evidence": [], "negation_kind": None, "reason": None},
            {"node_id": "R2", "op": "ref", "fact_id": "F2", "child_ids": [], "condition_fact_id": None, "condition_text": None, "condition_evidence": [], "negation_kind": None, "reason": None},
            {"node_id": "L1", "op": "or", "fact_id": None, "child_ids": ["R1", "R2"], "condition_fact_id": None, "condition_text": None, "condition_evidence": [], "negation_kind": None, "reason": None},
        ]
        # Case A: empty root_expression_ids with populated OR graph
        p2_empty = {"O1": make_pass2("O1", [make_fact("F1", "Rust", "Rust"), make_fact("F2", "Python", "Python")], logic_nodes=or_nodes, roots=[])}
        l1_empty = verify_layer1(rec, p1, p2_empty, schemas)
        self.assertIn("missing_root_expression_ids", l1_empty["offers"][0]["logic_errors"])
        self.assertIn("unreachable_logic_node:L1", l1_empty["offers"][0]["logic_errors"])
        ver = {
            "O1": {
                "offer_id": "O1",
                "is_false_offer": False,
                "offer_type_valid": True,
                "offer_reason_code": "ok",
                "fact_verdicts": [_accept_verdict("F1"), _accept_verdict("F2")],
                "logic_verdicts": [],
                "summary_notes": "ok",
            }
        }
        final_empty = apply_verification_gate(l1_empty, ver, schemas)
        self.assertEqual(final_empty["offers"][0]["accepted_facts"], [])
        self.assertEqual(sorted(f["fact_id"] for f in final_empty["offers"][0]["unresolved_facts"]), ["F1", "F2"])
        h_empty = export_g03_handoff(final_empty)
        self.assertEqual(h_empty["logic_trees"], [])
        self.assertEqual([f for f in h_empty["facts"] if f["verification_status"] == "accepted"], [])

        # Case B: partial roots=["R1"] leaving L1 and R2 unreachable
        p2_partial = {"O1": make_pass2("O1", [make_fact("F1", "Rust", "Rust"), make_fact("F2", "Python", "Python")], logic_nodes=or_nodes, roots=["R1"])}
        l1_partial = verify_layer1(rec, p1, p2_partial, schemas)
        self.assertIn("unreachable_logic_node:L1", l1_partial["offers"][0]["logic_errors"])
        self.assertIn("unreachable_logic_node:R2", l1_partial["offers"][0]["logic_errors"])
        ver_partial = {
            "O1": {
                **ver["O1"],
                "logic_verdicts": [{"root_id": "R1", "structure_valid": True, "no_flattening": True, "scope_valid": True, "verdict": "accept", "reason_code": "ok"}],
            }
        }
        final_partial = apply_verification_gate(l1_partial, ver_partial, schemas)
        self.assertEqual(final_partial["offers"][0]["accepted_facts"], [])
        self.assertEqual(sorted(f["fact_id"] for f in final_partial["offers"][0]["unresolved_facts"]), ["F1", "F2"])
        h_partial = export_g03_handoff(final_partial)
        self.assertEqual([f for f in h_partial["facts"] if f["verification_status"] == "accepted"], [])
        self.assertEqual(h_partial["logic_trees"], [])

    def test_blocker5_hidden_unreachable_cycle_and_valid_tree_plus_orphan(self) -> None:
        from gate import apply_verification_gate, load_schemas, verify_layer1

        schemas = load_schemas()
        rec = make_rec("T-BLK5B", "Rust or Python. Go.")
        p1 = make_pass1_single()
        # Case A: valid tree L1=OR(R1, R2) + unrelated orphan R3(ref F3)
        p2_orphan = {
            "O1": make_pass2(
                "O1",
                [make_fact("F1", "Rust", "Rust"), make_fact("F2", "Python", "Python"), make_fact("F3", "Go", "Go")],
                logic_nodes=[
                    {"node_id": "R1", "op": "ref", "fact_id": "F1", "child_ids": [], "condition_fact_id": None, "condition_text": None, "condition_evidence": [], "negation_kind": None, "reason": None},
                    {"node_id": "R2", "op": "ref", "fact_id": "F2", "child_ids": [], "condition_fact_id": None, "condition_text": None, "condition_evidence": [], "negation_kind": None, "reason": None},
                    {"node_id": "L1", "op": "or", "fact_id": None, "child_ids": ["R1", "R2"], "condition_fact_id": None, "condition_text": None, "condition_evidence": [], "negation_kind": None, "reason": None},
                    {"node_id": "R3", "op": "ref", "fact_id": "F3", "child_ids": [], "condition_fact_id": None, "condition_text": None, "condition_evidence": [], "negation_kind": None, "reason": None},
                ],
                roots=["L1"],
            )
        }
        ver_a = {
            "O1": {
                "offer_id": "O1",
                "is_false_offer": False,
                "offer_type_valid": True,
                "offer_reason_code": "ok",
                "fact_verdicts": [_accept_verdict("F1"), _accept_verdict("F2"), _accept_verdict("F3")],
                "logic_verdicts": [{"root_id": "L1", "structure_valid": True, "no_flattening": True, "scope_valid": True, "verdict": "accept", "reason_code": "ok"}],
                "summary_notes": "ok",
            }
        }
        l1_a = verify_layer1(rec, p1, p2_orphan, schemas)
        self.assertIn("unreachable_logic_node:R3", l1_a["offers"][0]["logic_errors"])
        final_a = apply_verification_gate(l1_a, ver_a, schemas)
        self.assertEqual(sorted(f["fact_id"] for f in final_a["offers"][0]["accepted_facts"]), ["F1", "F2"])
        self.assertEqual([f["fact_id"] for f in final_a["offers"][0]["unresolved_facts"]], ["F3"])
        self.assertIn("broken_logic_dag", final_a["offers"][0]["unresolved_facts"][0]["unresolved_reason"])

        # Case B: unreachable pure cycle with no fact attribution -> conservatively demote all offer facts
        p2_cycle = {
            "O1": make_pass2(
                "O1",
                [make_fact("F1", "Rust", "Rust")],
                logic_nodes=[
                    {"node_id": "C1", "op": "or", "fact_id": None, "child_ids": ["C2", "C2"], "condition_fact_id": None, "condition_text": None, "condition_evidence": [], "negation_kind": None, "reason": None},
                    {"node_id": "C2", "op": "and", "fact_id": None, "child_ids": ["C1", "C1"], "condition_fact_id": None, "condition_text": None, "condition_evidence": [], "negation_kind": None, "reason": None},
                ],
                roots=[],
            )
        }
        l1_b = verify_layer1(rec, p1, p2_cycle, schemas)
        self.assertTrue(any("cycle_detected" in e for e in l1_b["offers"][0]["logic_errors"]))
        ver_b = {"O1": {"offer_id": "O1", "is_false_offer": False, "offer_type_valid": True, "offer_reason_code": "ok", "fact_verdicts": [_accept_verdict("F1")], "logic_verdicts": [], "summary_notes": "ok"}}
        final_b = apply_verification_gate(l1_b, ver_b, schemas)
        self.assertEqual(final_b["offers"][0]["accepted_facts"], [])
        self.assertIn("unattributed_logic_dag_error", final_b["offers"][0]["unresolved_facts"][0]["unresolved_reason"])

        # Case C: valid tree + unreachable node referencing nonexistent F999 -> unattributed error blocks all
        p2_dangling_unreach = {
            "O1": make_pass2(
                "O1",
                [make_fact("F1", "Rust", "Rust"), make_fact("F2", "Python", "Python")],
                logic_nodes=[
                    {"node_id": "R1", "op": "ref", "fact_id": "F1", "child_ids": [], "condition_fact_id": None, "condition_text": None, "condition_evidence": [], "negation_kind": None, "reason": None},
                    {"node_id": "R2", "op": "ref", "fact_id": "F2", "child_ids": [], "condition_fact_id": None, "condition_text": None, "condition_evidence": [], "negation_kind": None, "reason": None},
                    {"node_id": "L1", "op": "or", "fact_id": None, "child_ids": ["R1", "R2"], "condition_fact_id": None, "condition_text": None, "condition_evidence": [], "negation_kind": None, "reason": None},
                    {"node_id": "R9", "op": "ref", "fact_id": "F999", "child_ids": [], "condition_fact_id": None, "condition_text": None, "condition_evidence": [], "negation_kind": None, "reason": None},
                ],
                roots=["L1"],
            )
        }
        l1_c = verify_layer1(rec, p1, p2_dangling_unreach, schemas)
        self.assertTrue(any("dangling_fact_ref:R9:F999" in e for e in l1_c["offers"][0]["logic_errors"]))
        ver_c = {
            "O1": {
                "offer_id": "O1",
                "is_false_offer": False,
                "offer_type_valid": True,
                "offer_reason_code": "ok",
                "fact_verdicts": [_accept_verdict("F1"), _accept_verdict("F2")],
                "logic_verdicts": [{"root_id": "L1", "structure_valid": True, "no_flattening": True, "scope_valid": True, "verdict": "accept", "reason_code": "ok"}],
                "summary_notes": "ok",
            }
        }
        final_c = apply_verification_gate(l1_c, ver_c, schemas)
        self.assertEqual(final_c["offers"][0]["accepted_facts"], [])
        self.assertEqual(sorted(f["fact_id"] for f in final_c["offers"][0]["unresolved_facts"]), ["F1", "F2"])

    def test_blocker5_duplicate_roots_and_mutually_exclusive_node_fields(self) -> None:
        from gate import apply_verification_gate, load_schemas, verify_layer1

        schemas = load_schemas()
        rec = make_rec("T-BLK5C", "Rust or Python.")
        p1 = make_pass1_single()
        or_nodes = [
            {"node_id": "R1", "op": "ref", "fact_id": "F1", "child_ids": [], "condition_fact_id": None, "condition_text": None, "condition_evidence": [], "negation_kind": None, "reason": None},
            {"node_id": "R2", "op": "ref", "fact_id": "F2", "child_ids": [], "condition_fact_id": None, "condition_text": None, "condition_evidence": [], "negation_kind": None, "reason": None},
            {"node_id": "L1", "op": "or", "fact_id": None, "child_ids": ["R1", "R2"], "condition_fact_id": None, "condition_text": None, "condition_evidence": [], "negation_kind": None, "reason": None},
        ]
        ver = {
            "O1": {
                "offer_id": "O1",
                "is_false_offer": False,
                "offer_type_valid": True,
                "offer_reason_code": "ok",
                "fact_verdicts": [_accept_verdict("F1"), _accept_verdict("F2")],
                "logic_verdicts": [{"root_id": "L1", "structure_valid": True, "no_flattening": True, "scope_valid": True, "verdict": "accept", "reason_code": "ok"}],
                "summary_notes": "ok",
            }
        }
        # Duplicate root
        p2_dup = {"O1": make_pass2("O1", [make_fact("F1", "Rust", "Rust"), make_fact("F2", "Python", "Python")], logic_nodes=or_nodes, roots=["L1", "L1"])}
        l1_dup = verify_layer1(rec, p1, p2_dup, schemas)
        self.assertIn("duplicate_root_id:L1", l1_dup["offers"][0]["logic_errors"])
        final_dup = apply_verification_gate(l1_dup, ver, schemas)
        self.assertEqual(final_dup["offers"][0]["accepted_facts"], [])
        self.assertEqual(sorted(f["fact_id"] for f in final_dup["offers"][0]["unresolved_facts"]), ["F1", "F2"])

        # Mutually exclusive field violations
        bad_node_cases = [
            ("ref_with_children", [
                {"node_id": "R1", "op": "ref", "fact_id": "F1", "child_ids": ["R2"], "condition_fact_id": None, "condition_text": None, "condition_evidence": [], "negation_kind": None, "reason": None},
                {"node_id": "R2", "op": "ref", "fact_id": "F2", "child_ids": [], "condition_fact_id": None, "condition_text": None, "condition_evidence": [], "negation_kind": None, "reason": None},
            ], ["R1"]),
            ("ref_with_negation_kind", [
                {"node_id": "R1", "op": "ref", "fact_id": "F1", "child_ids": [], "condition_fact_id": None, "condition_text": None, "condition_evidence": [], "negation_kind": "excluded", "reason": None},
            ], ["R1"]),
            ("or_with_fact_id", [
                {"node_id": "R1", "op": "ref", "fact_id": "F1", "child_ids": [], "condition_fact_id": None, "condition_text": None, "condition_evidence": [], "negation_kind": None, "reason": None},
                {"node_id": "R2", "op": "ref", "fact_id": "F2", "child_ids": [], "condition_fact_id": None, "condition_text": None, "condition_evidence": [], "negation_kind": None, "reason": None},
                {"node_id": "L1", "op": "or", "fact_id": "F1", "child_ids": ["R1", "R2"], "condition_fact_id": None, "condition_text": None, "condition_evidence": [], "negation_kind": None, "reason": None},
            ], ["L1"]),
            ("and_with_condition_text", [
                {"node_id": "R1", "op": "ref", "fact_id": "F1", "child_ids": [], "condition_fact_id": None, "condition_text": None, "condition_evidence": [], "negation_kind": None, "reason": None},
                {"node_id": "R2", "op": "ref", "fact_id": "F2", "child_ids": [], "condition_fact_id": None, "condition_text": None, "condition_evidence": [], "negation_kind": None, "reason": None},
                {"node_id": "L1", "op": "and", "fact_id": None, "child_ids": ["R1", "R2"], "condition_fact_id": None, "condition_text": "cond", "condition_evidence": [], "negation_kind": None, "reason": None},
            ], ["L1"]),
            ("if_with_reason", [
                {"node_id": "R1", "op": "ref", "fact_id": "F1", "child_ids": [], "condition_fact_id": None, "condition_text": None, "condition_evidence": [], "negation_kind": None, "reason": None},
                {"node_id": "L1", "op": "if", "fact_id": None, "child_ids": ["R1"], "condition_fact_id": None, "condition_text": "cond", "condition_evidence": [], "negation_kind": None, "reason": "some_reason"},
            ], ["L1"]),
        ]
        for label, nodes, roots in bad_node_cases:
            with self.subTest(case=label):
                p2_bad = {"O1": make_pass2("O1", [make_fact("F1", "Rust", "Rust"), make_fact("F2", "Python", "Python")], logic_nodes=nodes, roots=roots)}
                l1_bad = verify_layer1(rec, p1, p2_bad, schemas)
                self.assertTrue(
                    any(("invalid_field_for_op" in e or "ref_with_children" in e) for e in l1_bad["offers"][0]["logic_errors"]),
                    l1_bad["offers"][0]["logic_errors"],
                )
                final_bad = apply_verification_gate(l1_bad, ver, schemas)
                self.assertNotIn("F1", [f["fact_id"] for f in final_bad["offers"][0]["accepted_facts"]])
                self.assertIn("F1", [f["fact_id"] for f in final_bad["offers"][0]["unresolved_facts"]])
                if label in ("ref_with_children", "or_with_fact_id", "and_with_condition_text"):
                    self.assertEqual(final_bad["offers"][0]["accepted_facts"], [])

    def test_valid_empty_logic_graph_still_accepted(self) -> None:
        from gate import apply_verification_gate, export_g03_handoff, load_schemas, verify_layer1

        schemas = load_schemas()
        rec = make_rec("T-EMPTY-DAG", "Rust.")
        p1 = make_pass1_single()
        p2 = {"O1": make_pass2("O1", [make_fact("F1", "Rust", "Rust")], logic_nodes=[], roots=[])}
        l1 = verify_layer1(rec, p1, p2, schemas)
        self.assertEqual(l1["offers"][0]["logic_errors"], [])
        ver = {"O1": {"offer_id": "O1", "is_false_offer": False, "offer_type_valid": True, "offer_reason_code": "ok", "fact_verdicts": [_accept_verdict("F1")], "logic_verdicts": [], "summary_notes": "ok"}}
        final = apply_verification_gate(l1, ver, schemas)
        self.assertEqual([f["fact_id"] for f in final["offers"][0]["accepted_facts"]], ["F1"])
        handoff = export_g03_handoff(final)
        self.assertEqual(len(handoff["offers"]), 1)
        self.assertEqual(len(handoff["facts"]), 1)
        self.assertEqual(handoff["unresolved_fact_count"], 0)
        self.assertEqual(handoff["logic_trees"], [])

    def test_handoff_strips_raw_quotes_from_if_and_nested_unresolved_condition_evidence(self) -> None:
        from gate import apply_verification_gate, export_g03_handoff, load_schemas, validate_schema, verify_layer1

        def assert_no_raw_quote_keys(obj: object, path: str = "$") -> None:
            if isinstance(obj, dict):
                self.assertNotIn("quote", obj, f"raw quote leaked at {path}")
                self.assertNotIn("occurrence_index", obj, f"occurrence_index leaked at {path}")
                for k, v in obj.items():
                    assert_no_raw_quote_keys(v, f"{path}.{k}")
            elif isinstance(obj, list):
                for i, v in enumerate(obj):
                    assert_no_raw_quote_keys(v, f"{path}[{i}]")

        schemas = load_schemas()
        # Case A: exact repro (If remote, Rust.)
        text_a = "If remote, Rust."
        rec_a = make_rec("T-RAW-IF", text_a)
        cond_a = [make_span("If remote", 0, "condition_header")]
        p1 = make_pass1_single()
        p2_a = {
            "O1": make_pass2(
                "O1",
                [make_fact("F1", "Rust", "Rust", scope_type="conditional", scope_label="remote", scope_evidence=cond_a)],
                logic_nodes=[
                    {"node_id": "R1", "op": "ref", "fact_id": "F1", "child_ids": [], "condition_fact_id": None, "condition_text": None, "condition_evidence": [], "negation_kind": None, "reason": None},
                    {"node_id": "I1", "op": "if", "fact_id": None, "child_ids": ["R1"], "condition_fact_id": None, "condition_text": "If remote", "condition_evidence": cond_a, "negation_kind": None, "reason": None},
                ],
                roots=["I1"],
            )
        }
        l1_a = verify_layer1(rec_a, p1, p2_a, schemas)
        ver_a = {
            "O1": {
                "offer_id": "O1",
                "is_false_offer": False,
                "offer_type_valid": True,
                "offer_reason_code": "ok",
                "fact_verdicts": [_accept_verdict("F1")],
                "logic_verdicts": [{"root_id": "I1", "structure_valid": True, "no_flattening": True, "scope_valid": True, "verdict": "accept", "reason_code": "ok"}],
                "summary_notes": "ok",
            }
        }
        final_a = apply_verification_gate(l1_a, ver_a, schemas)
        # Local verified artifact retains raw quote/occurrence_index for local audit
        local_ce_a = final_a["offers"][0]["logic_trees"][0]["condition_evidence"][0]
        self.assertEqual(local_ce_a["quote"], "If remote")
        self.assertEqual(local_ce_a["occurrence_index"], 0)

        handoff_a = export_g03_handoff(final_a, extractor_version="g02-cand-c-v2.1")
        self.assertEqual(validate_schema(handoff_a, schemas["g03_handoff_v2_schema"]), [])
        top_tree_a = handoff_a["logic_trees"][0]["tree"]
        emb_tree_a = handoff_a["facts"][0]["logic_tree"]
        self.assertEqual(top_tree_a, emb_tree_a)
        self.assertEqual(top_tree_a["condition_text"], "If remote")
        self.assertEqual(len(top_tree_a["condition_evidence"]), 1)
        ce_out_a = top_tree_a["condition_evidence"][0]
        self.assertEqual(set(ce_out_a.keys()), {"utf8_start", "utf8_end", "quote_sha256", "span_role"})
        raw_a = text_a.encode("utf-8")
        self.assertEqual(ce_out_a["utf8_start"], 0)
        self.assertEqual(ce_out_a["utf8_end"], len("If remote".encode("utf-8")))
        self.assertEqual(ce_out_a["quote_sha256"], hashlib.sha256(raw_a[ce_out_a["utf8_start"]:ce_out_a["utf8_end"]]).hexdigest())
        self.assertEqual(ce_out_a["span_role"], "condition_header")
        assert_no_raw_quote_keys(handoff_a)

        # Case B: nested if -> unresolved with condition_evidence at depth 2
        text_b = "If on-call, Grafana or Prometheus."
        rec_b = make_rec("T-RAW-NEST", text_b)
        cond_b1 = [make_span("If on-call", 0, "condition_header")]
        cond_b2 = [make_span("Grafana or Prometheus", 0, "condition_header")]
        p2_b = {
            "O1": make_pass2(
                "O1",
                [
                    make_fact("F1", "Grafana", "Grafana", scope_type="conditional", scope_label="on-call", scope_evidence=cond_b1),
                    make_fact("F2", "Prometheus", "Prometheus", scope_type="conditional", scope_label="on-call", scope_evidence=cond_b1),
                ],
                logic_nodes=[
                    {"node_id": "R1", "op": "ref", "fact_id": "F1", "child_ids": [], "condition_fact_id": None, "condition_text": None, "condition_evidence": [], "negation_kind": None, "reason": None},
                    {"node_id": "R2", "op": "ref", "fact_id": "F2", "child_ids": [], "condition_fact_id": None, "condition_text": None, "condition_evidence": [], "negation_kind": None, "reason": None},
                    {"node_id": "U1", "op": "unresolved", "fact_id": None, "child_ids": ["R1", "R2"], "condition_fact_id": None, "condition_text": "unclear grouping", "condition_evidence": cond_b2, "negation_kind": None, "reason": "ambiguous_group"},
                    {"node_id": "I1", "op": "if", "fact_id": None, "child_ids": ["U1"], "condition_fact_id": None, "condition_text": "on-call", "condition_evidence": cond_b1, "negation_kind": None, "reason": None},
                ],
                roots=["I1"],
            )
        }
        l1_b = verify_layer1(rec_b, p1, p2_b, schemas)
        ver_b = {
            "O1": {
                "offer_id": "O1",
                "is_false_offer": False,
                "offer_type_valid": True,
                "offer_reason_code": "ok",
                "fact_verdicts": [
                    {**_accept_verdict("F1"), "structure_valid": False, "verdict": "mark_unresolved", "reason_code": "ambiguous_group"},
                    {**_accept_verdict("F2"), "structure_valid": False, "verdict": "mark_unresolved", "reason_code": "ambiguous_group"},
                ],
                "logic_verdicts": [{"root_id": "I1", "structure_valid": False, "no_flattening": True, "scope_valid": True, "verdict": "mark_unresolved", "reason_code": "ambiguous_group"}],
                "summary_notes": "ok",
            }
        }
        final_b = apply_verification_gate(l1_b, ver_b, schemas)
        handoff_b = export_g03_handoff(final_b, extractor_version="g02-cand-c-v2.1")
        self.assertEqual(validate_schema(handoff_b, schemas["g03_handoff_v2_schema"]), [])
        top_tree_b = handoff_b["logic_trees"][0]["tree"]
        self.assertEqual(top_tree_b, handoff_b["facts"][0]["logic_tree"])
        self.assertEqual(top_tree_b, handoff_b["facts"][1]["logic_tree"])
        self.assertEqual(top_tree_b["condition_text"], "on-call")
        nested_u = top_tree_b["children"][0]
        self.assertEqual(nested_u["op"], "unresolved")
        self.assertEqual(nested_u["condition_text"], "unclear grouping")
        raw_b = text_b.encode("utf-8")
        for node, expected_quote in ((top_tree_b, "If on-call"), (nested_u, "Grafana or Prometheus")):
            ce = node["condition_evidence"][0]
            self.assertEqual(set(ce.keys()), {"utf8_start", "utf8_end", "quote_sha256", "span_role"})
            expected_bytes = expected_quote.encode("utf-8")
            self.assertEqual(raw_b[ce["utf8_start"]:ce["utf8_end"]], expected_bytes)
            self.assertEqual(ce["quote_sha256"], hashlib.sha256(expected_bytes).hexdigest())
            self.assertEqual(ce["span_role"], "condition_header")
        assert_no_raw_quote_keys(handoff_b)

        # Case C: fail-closed rejection on invalid condition_evidence spans
        for label, mut in (
            ("utf8_start_none", lambda sp: sp.__setitem__("utf8_start", None)),
            ("utf8_end_before_start", lambda sp: (sp.__setitem__("utf8_start", 5), sp.__setitem__("utf8_end", 3))),
            ("invalid_quote_sha256", lambda sp: sp.__setitem__("quote_sha256", "not-a-sha256")),
            ("missing_span_role", lambda sp: sp.__setitem__("span_role", "")),
            ("bool_offset", lambda sp: sp.__setitem__("utf8_start", True)),
        ):
            with self.subTest(case=label):
                bad = json.loads(json.dumps(final_a))
                mut(bad["offers"][0]["logic_trees"][0]["condition_evidence"][0])
                with self.assertRaises(ValueError):
                    export_g03_handoff(bad)


class MetricsAndPrivacyTests(unittest.TestCase):
    def test_synthetic_controls_files_integrity(self) -> None:
        jsonl = HERE / "synthetic_controls_v2.jsonl"
        exp_path = HERE / "synthetic_controls_v2_expected.json"
        recs = [json.loads(line) for line in jsonl.read_text(encoding="utf-8").splitlines() if line.strip()]
        exp = json.loads(exp_path.read_text(encoding="utf-8"))
        self.assertEqual(len(recs), 14)
        self.assertEqual(set(r["id"] for r in recs), set(exp["controls"].keys()))
        for r in recs:
            self.assertEqual(r["text_sha256"], hashlib.sha256(r["text"].encode("utf-8")).hexdigest())

    def test_metrics_strict_and_tradeoff_computation(self) -> None:
        from metrics import compute_eval_metrics

        doc_eval = {
            "matching": {
                "offer_matches": [{"gold_offer_id": "O1", "cand_offer_id": "O1", "offer_type_correct": True}],
                "gold_unmatched_offer_ids": [],
                "cand_unmatched_offer_ids": [],
                "false_offers_on_zero_gold": 0,
                "fact_matches": [
                    {"cand_status": "accepted", "match_quality": "exact", "error_tag": "ok"},
                    {"cand_status": "accepted", "match_quality": "partial_cond_alt_error", "error_tag": "wrong_modality"},
                    {"cand_status": "unresolved", "match_quality": "exact", "error_tag": "ok"},
                ],
                "gold_unmatched_facts": [{"gold_offer_id": "O1", "gold_fact_id": "G4", "gold_category": "requirement"}],
                "cand_unmatched_facts": [
                    {"cand_status": "accepted", "classification": "supported_extra_granularity", "error_tag": "extra"},
                    {"cand_status": "accepted", "classification": "unsupported_or_wrong", "error_tag": "inferred_claim"},
                ],
            },
            "grounding": {
                "fact_checks": [
                    {"fact_status": "accepted", "entailed_by_quote": True, "ungrounded_inference": False, "condition_or_alternative_error": False, "scope_or_negation_error": False, "flattening_error": False, "category_goal_vs_req_error": False, "offer_mixing_error": False, "reason_code": "ok"},
                    {"fact_status": "accepted", "entailed_by_quote": False, "ungrounded_inference": True, "condition_or_alternative_error": False, "scope_or_negation_error": False, "flattening_error": False, "category_goal_vs_req_error": False, "offer_mixing_error": False, "reason_code": "inferred_skill"},
                ]
            },
        }
        m_all = compute_eval_metrics([doc_eval], include_unresolved=True)
        m_acc = compute_eval_metrics([doc_eval], include_unresolved=False)
        self.assertEqual(m_all["facts"]["exact"], 2)
        self.assertEqual(m_all["facts"]["unsupported"], 1)
        self.assertEqual(m_acc["facts"]["exact"], 1)
        self.assertGreater(m_all["strict_all"]["r"], m_acc["strict_all"]["r"])
        self.assertEqual(m_all["grounding"]["ungrounded_inference"], 1)

    def test_privacy_check_catches_leaks_and_passes_clean_dir(self) -> None:
        from privacy_check import scan_directory

        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            win_path = "C:" + "\\" + "Users" + "\\" + "alice" + "\\" + "secret.txt"
            fake_email = "person" + "@" + "example-real.org"
            fake_phone = "+7 " + "(999) " + "123-45-67"
            fake_tg = "https://" + "t.me" + "/somechannel"
            fake_dev_1 = "HH" + "-001"
            fake_dev_2 = "TG" + "-026"
            (root / "leak.md").write_text(f"{win_path}\n{fake_email}\n{fake_phone}\n{fake_tg}\n{fake_dev_1}\n{fake_dev_2}\n", encoding="utf-8")
            (root / "clean_url.md").write_text("https://github.com/deszo-dev/job_hunting_public/issues/13\nCTL-01 SYN-01\n", encoding="utf-8")
            findings = scan_directory(root)
            kinds = {f["kind"] for f in findings}
            self.assertIn("local_path", kinds)
            self.assertIn("email", kinds)
            self.assertIn("phone", kinds)
            self.assertIn("telegram_url", kinds)
            self.assertIn("real_dev_id", kinds)
            self.assertFalse(any(f["file"] == "clean_url.md" for f in findings))

        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            corpus = root / "forbidden.jsonl"
            sample_text = "Уникальная секретная фраза из реальной вакансии номер девяносто девять"
            corpus.write_text(json.dumps({"id": "REAL-1", "text": sample_text}, ensure_ascii=False) + "\n", encoding="utf-8")
            target = root / "pub"
            target.mkdir()
            (target / "leak.txt").write_text("Фрагмент: уникальная секретная фраза из реальной вакансии номер", encoding="utf-8")
            findings = scan_directory(target, forbidden_corpus=corpus)
            self.assertTrue(any(f["kind"] == "forbidden_ngram_overlap" for f in findings))

        clean_findings = scan_directory(HERE)
        self.assertEqual(clean_findings, [], f"Unexpected privacy findings in g02 dir: {clean_findings}")

    def test_cli_entrypoints_and_determinism(self) -> None:
        with TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            res_priv = subprocess.run(
                [sys.executable, str(HERE / "privacy_check.py"), "--repo-dir", str(HERE)],
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertEqual(res_priv.returncode, 0, res_priv.stdout + res_priv.stderr)

            outputs = []
            for seed in ("11", "42"):
                out_file = tmp_path / f"controls_{seed}.json"
                res_m = subprocess.run(
                    [
                        sys.executable,
                        str(HERE / "metrics.py"),
                        "score-controls",
                        "--expected",
                        str(HERE / "synthetic_controls_v2_expected.json"),
                        "--verified-dir",
                        str(tmp_path),
                        "--output",
                        str(out_file),
                    ],
                    env=dict(os.environ, PYTHONHASHSEED=seed),
                    capture_output=True,
                    text=True,
                    check=False,
                )
                self.assertEqual(res_m.returncode, 0, res_m.stdout + res_m.stderr)
                outputs.append(out_file.read_bytes())
            self.assertEqual(outputs[0], outputs[1])


if __name__ == "__main__":
    unittest.main()
