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
            (root / "leak.md").write_text(f"{win_path}\n{fake_email}\n{fake_phone}\n{fake_tg}\n", encoding="utf-8")
            (root / "clean_url.md").write_text("https://github.com/deszo-dev/job_hunting_public/issues/13\n", encoding="utf-8")
            findings = scan_directory(root)
            kinds = {f["kind"] for f in findings}
            self.assertIn("local_path", kinds)
            self.assertIn("email", kinds)
            self.assertIn("phone", kinds)
            self.assertIn("telegram_url", kinds)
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
