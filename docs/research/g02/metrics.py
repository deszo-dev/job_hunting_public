"""Deterministic evaluation aggregator and synthetic control scorer for G-02 v2.

Pure Python 3.11 standard library. Never prints raw text, quotes, or local paths.
"""
from __future__ import annotations

import argparse
import json
import re
from collections import Counter
from pathlib import Path
from typing import Any


def _safe_div(num: int, den: int) -> float:
    return round(num / den, 4) if den > 0 else 0.0


def _f1(p: float, r: float) -> float:
    return round(2 * p * r / (p + r), 4) if (p + r) > 0 else 0.0


def compute_eval_metrics(
    eval_docs: list[dict[str, Any]],
    include_unresolved: bool = True,
) -> dict[str, Any]:
    """Compute strict P/R/F1, grounding error counts, and offer metrics."""
    offer_matched = 0
    offer_type_ok = 0
    gold_off_unm = 0
    cand_off_unm = 0
    false_zero = 0

    exact = 0
    partial = 0
    gold_unm = 0
    extra = 0
    unsupported = 0
    unresolved_matched_exact = 0
    unresolved_matched_partial = 0
    unresolved_extra = 0
    unresolved_unsup = 0

    match_errors: Counter[str] = Counter()
    grounding_reasons: Counter[str] = Counter()

    g_total = 0
    g_entailed = 0
    g_not_entailed = 0
    g_ungr_inf = 0
    g_cond_alt = 0
    g_scope_neg = 0
    g_flatten = 0
    g_cat = 0
    g_mix = 0

    for doc in eval_docs:
        m = doc.get("matching") or {}
        offer_matched += len(m.get("offer_matches") or [])
        offer_type_ok += sum(1 for x in (m.get("offer_matches") or []) if x.get("offer_type_correct"))
        gold_off_unm += len(m.get("gold_unmatched_offer_ids") or [])
        cand_off_unm += len(m.get("cand_unmatched_offer_ids") or [])
        false_zero += int(m.get("false_offers_on_zero_gold") or 0)

        for fm in m.get("fact_matches") or []:
            status = fm.get("cand_status", "accepted")
            is_exact = fm.get("match_quality") == "exact"
            if status == "unresolved":
                if is_exact:
                    unresolved_matched_exact += 1
                else:
                    unresolved_matched_partial += 1
            if not include_unresolved and status == "unresolved":
                gold_unm += 1
                continue
            if is_exact:
                exact += 1
            else:
                partial += 1
                match_errors[f"partial:{fm.get('error_tag', 'unknown')}"] += 1

        gold_unm += len(m.get("gold_unmatched_facts") or [])

        for cf in m.get("cand_unmatched_facts") or []:
            status = cf.get("cand_status", "accepted")
            cls = cf.get("classification", "unsupported_or_wrong")
            if status == "unresolved":
                if cls == "supported_extra_granularity":
                    unresolved_extra += 1
                else:
                    unresolved_unsup += 1
            if not include_unresolved and status == "unresolved":
                continue
            if cls == "supported_extra_granularity":
                extra += 1
            else:
                unsupported += 1
                match_errors[f"unsup:{cf.get('error_tag', 'unknown')}"] += 1

        g = doc.get("grounding") or {}
        for fc in g.get("fact_checks") or []:
            status = fc.get("fact_status", "accepted")
            if not include_unresolved and status == "unresolved":
                continue
            g_total += 1
            if fc.get("entailed_by_quote"):
                g_entailed += 1
            else:
                g_not_entailed += 1
            if fc.get("ungrounded_inference"):
                g_ungr_inf += 1
            if fc.get("condition_or_alternative_error"):
                g_cond_alt += 1
            if fc.get("scope_or_negation_error"):
                g_scope_neg += 1
            if fc.get("flattening_error"):
                g_flatten += 1
            if fc.get("category_goal_vs_req_error"):
                g_cat += 1
            if fc.get("offer_mixing_error"):
                g_mix += 1
            rc = fc.get("reason_code", "ok")
            if rc != "ok":
                grounding_reasons[rc] += 1

    denom_p_all = exact + partial + extra + unsupported
    denom_p_noextra = exact + partial + unsupported
    denom_r = exact + partial + gold_unm

    p_all = _safe_div(exact, denom_p_all)
    p_noextra = _safe_div(exact, denom_p_noextra)
    r_strict = _safe_div(exact, denom_r)

    return {
        "docs": len(eval_docs),
        "include_unresolved": include_unresolved,
        "offers": {
            "matched": offer_matched,
            "type_ok": offer_type_ok,
            "gold_unmatched": gold_off_unm,
            "cand_unmatched": cand_off_unm,
            "false_zero_gold": false_zero,
        },
        "facts": {
            "exact": exact,
            "partial": partial,
            "gold_unmatched": gold_unm,
            "extra_granularity": extra,
            "unsupported": unsupported,
            "unresolved_matched_exact": unresolved_matched_exact,
            "unresolved_matched_partial": unresolved_matched_partial,
            "unresolved_extra": unresolved_extra,
            "unresolved_unsupported": unresolved_unsup,
        },
        "strict_all": {
            "p": p_all,
            "r": r_strict,
            "f1": _f1(p_all, r_strict),
            "denom_p": denom_p_all,
            "denom_r": denom_r,
        },
        "strict_excl_extra": {
            "p": p_noextra,
            "r": r_strict,
            "f1": _f1(p_noextra, r_strict),
            "denom_p": denom_p_noextra,
            "denom_r": denom_r,
        },
        "grounding": {
            "total_checked": g_total,
            "entailed": g_entailed,
            "not_entailed": g_not_entailed,
            "not_entailed_rate": _safe_div(g_not_entailed, g_total),
            "ungrounded_inference": g_ungr_inf,
            "condition_or_alternative_error": g_cond_alt,
            "scope_or_negation_error": g_scope_neg,
            "flattening_error": g_flatten,
            "category_goal_vs_req_error": g_cat,
            "offer_mixing_error": g_mix,
        },
        "top_match_errors": match_errors.most_common(12),
        "top_grounding_reasons": grounding_reasons.most_common(12),
    }


def _collect_logic_ops(tree: dict[str, Any]) -> set[str]:
    ops: set[str] = set()

    def walk(node: dict[str, Any]) -> None:
        if not isinstance(node, dict):
            return
        op = node.get("op")
        if op:
            ops.add(op)
        for ch in node.get("children") or []:
            walk(ch)

    walk(tree)
    return ops


def _term_in_text(term: str, text: str, exact_word: bool = False) -> bool:
    if exact_word:
        return re.search(rf"(?<![A-Za-z0-9_+#.]){re.escape(term)}(?![A-Za-z0-9_+#.])", text, flags=re.IGNORECASE) is not None
    return term.lower() in text.lower()


def _fact_text_blob(fact: dict[str, Any]) -> str:
    parts = [fact.get("statement") or ""]
    parts.extend(fact.get("conditions_or_qualifiers") or [])
    parts.extend(fact.get("alternatives") or [])
    for ev in fact.get("evidence") or []:
        if isinstance(ev, dict):
            parts.append(ev.get("quote") or "")
    return " ".join(parts)


def score_single_control(spec: dict[str, Any], verified: dict[str, Any]) -> dict[str, Any]:
    """Deterministically score one verified doc (baseline v1 or candidate v2) against control spec."""
    checks: dict[str, bool] = {}
    offers = verified.get("offers") or []

    # Offer count & types
    exp_cnt = spec.get("expected_offer_count")
    if exp_cnt is not None:
        checks["offer_count"] = len(offers) == exp_cnt
    exp_types = spec.get("expected_offer_types")
    if exp_types is not None:
        checks["offer_types"] = sorted(o.get("offer_type", "") for o in offers) == sorted(exp_types)

    if spec.get("require_non_offer_reason"):
        checks["non_offer_reason"] = bool(verified.get("non_offer_reason"))
    if spec.get("require_ambiguity_reason"):
        checks["ambiguity_reason"] = bool(offers) and all(bool(o.get("ambiguity_reason")) for o in offers)
    if spec.get("require_shared_context"):
        checks["shared_context"] = bool(verified.get("shared_context_intervals"))
    if spec.get("require_zero_cross_offer_leaks"):
        checks["zero_cross_offer_leaks"] = int((verified.get("literal_stats") or {}).get("cross_offer_leak_count", 0)) == 0
    if spec.get("require_valid_utf8_spans"):
        all_spans_ok = True
        for o in offers:
            for f in (o.get("accepted_facts") or []) + (o.get("unresolved_facts") or []):
                for ev in f.get("evidence") or []:
                    if ev.get("utf8_start") is None or ev.get("utf8_end") is None:
                        all_spans_ok = False
        checks["valid_utf8_spans"] = all_spans_ok

    accepted_facts = [f for o in offers for f in (o.get("accepted_facts") or [])]
    unresolved_facts = [f for o in offers for f in (o.get("unresolved_facts") or [])]
    all_active_facts = accepted_facts + unresolved_facts
    all_trees = [t for o in offers for t in (o.get("logic_trees") or [])]

    all_stmt_blob = " ".join(f.get("statement") or "" for f in all_active_facts)
    all_blob = " ".join(_fact_text_blob(f) for f in all_active_facts)

    if spec.get("require_logic_ops"):
        present_ops: set[str] = set()
        for t in all_trees:
            present_ops.update(_collect_logic_ops(t))
        checks["logic_ops_present"] = set(spec["require_logic_ops"]).issubset(present_ops)

    if spec.get("must_not_have_unconditional_required_terms"):
        ok = True
        for term in spec["must_not_have_unconditional_required_terms"]:
            for f in accepted_facts:
                if f.get("modality") == "required" and not f.get("negated"):
                    scope_t = (f.get("scope") or {}).get("scope_type", "offer_wide")
                    has_cond = bool(f.get("conditions_or_qualifiers"))
                    in_tree = bool(all_trees)
                    if _term_in_text(term, f.get("statement") or "") and scope_t == "offer_wide" and not has_cond and not in_tree:
                        ok = False
        checks["no_unconditional_flattening"] = ok

    if spec.get("must_not_have_separate_required_for"):
        terms = spec["must_not_have_separate_required_for"]
        separate_bad = False
        for term in terms:
            others = [t for t in terms if t != term]
            for f in accepted_facts:
                stmt = f.get("statement") or ""
                if (
                    f.get("modality") == "required"
                    and not f.get("negated")
                    and _term_in_text(term, stmt)
                    and not any(_term_in_text(o, stmt) for o in others)
                    and not f.get("alternatives")
                ):
                    separate_bad = True
        checks["or_not_split_to_required"] = not separate_bad

    if spec.get("must_mention_terms"):
        checks["must_mention_terms"] = all(_term_in_text(t, all_blob) for t in spec["must_mention_terms"])

    if spec.get("must_preserve_tokens"):
        checks["must_preserve_tokens"] = all(t in all_blob for t in spec["must_preserve_tokens"])

    if spec.get("forbidden_inferred_terms"):
        leaked = [t for t in spec["forbidden_inferred_terms"] if _term_in_text(t, all_stmt_blob, exact_word=True)]
        checks["zero_inference"] = len(leaked) == 0

    if spec.get("require_unresolved"):
        has_unres_fact = len(unresolved_facts) > 0
        has_unres_tree = any("unresolved" in _collect_logic_ops(t) for t in all_trees)
        checks["unresolved_flagged"] = has_unres_fact or has_unres_tree

    if spec.get("require_category_present"):
        cats = {f.get("category", "") for f in all_active_facts}
        checks["required_categories"] = set(spec["require_category_present"]).issubset(cats)

    if spec.get("require_scoped_or_conditional"):
        checks["scoped_or_conditional"] = any(
            (f.get("scope") or {}).get("scope_type", "offer_wide") != "offer_wide"
            or bool(f.get("conditions_or_qualifiers"))
            for f in all_active_facts
        )

    if spec.get("offer_isolation"):
        iso_ok = True
        for rule in spec["offer_isolation"]:
            found = False
            for o in offers:
                o_facts = (o.get("accepted_facts") or []) + (o.get("unresolved_facts") or [])
                o_blob = " ".join(f.get("statement") or "" for f in o_facts)
                if _term_in_text(rule["must_have"], o_blob) and not _term_in_text(rule["must_not_have"], o_blob):
                    found = True
            if not found:
                iso_ok = False
        checks["offer_isolation"] = iso_ok

    for idx, te in enumerate(spec.get("term_expectations") or []):
        term = te["term"]
        exact_word = bool(te.get("exact_word", False))
        matches = [f for f in all_active_facts if _term_in_text(term, f.get("statement") or "", exact_word=exact_word)]
        ok = False
        for f in matches:
            mod_ok = f.get("modality") in te["allowed_modalities"]
            neg_ok = bool(f.get("negated", False)) == bool(te["negated"])
            cat_ok = (te.get("category") is None) or (f.get("category") == te["category"])
            scope_ok = True
            if te.get("require_scoped"):
                scope_ok = (f.get("scope") or {}).get("scope_type", "offer_wide") != "offer_wide"
            if mod_ok and neg_ok and cat_ok and scope_ok:
                ok = True
                break
        checks[f"term_{idx}_{term}"] = ok

    passed = all(checks.values()) if checks else True
    return {
        "category": spec.get("category", "unknown"),
        "passed": passed,
        "checks_passed": sum(1 for v in checks.values() if v),
        "checks_total": len(checks),
        "failed_checks": sorted(k for k, v in checks.items() if not v),
    }


def score_synthetic_controls(expected_path: Path, verified_dir: Path) -> dict[str, Any]:
    expected = json.loads(expected_path.read_text(encoding="utf-8"))
    controls = expected["controls"]
    per_control: dict[str, Any] = {}
    present = 0
    passed_cnt = 0
    total_checks = 0
    passed_checks = 0

    for cid in sorted(controls.keys()):
        vf = verified_dir / f"{cid}.verified.json"
        if not vf.exists():
            per_control[cid] = {"category": controls[cid].get("category"), "status": "missing"}
            continue
        present += 1
        verified = json.loads(vf.read_text(encoding="utf-8"))
        res = score_single_control(controls[cid], verified)
        res["status"] = "pass" if res["passed"] else "fail"
        per_control[cid] = res
        if res["passed"]:
            passed_cnt += 1
        total_checks += res["checks_total"]
        passed_checks += res["checks_passed"]

    return {
        "controls_total": len(controls),
        "controls_present": present,
        "controls_passed": passed_cnt,
        "checks_passed": passed_checks,
        "checks_total": total_checks,
        "pass_rate": _safe_div(passed_cnt, present),
        "check_rate": _safe_div(passed_checks, total_checks),
        "per_control": per_control,
    }


def _sum_tokens(acc: dict[str, int], tok: dict[str, Any] | None) -> None:
    if not tok:
        return
    for k in ("input_tokens", "output_tokens", "cache_read_tokens", "total_tokens"):
        acc[k] += int(tok.get(k) or 0)


def summarize_variant_dirs(run_dir: Path, eval_dir: Path, label: str) -> dict[str, Any]:
    """Summarize run metadata (including verification cost), gate stats, and L2/L3 eval metrics."""
    ext_tok = {"input_tokens": 0, "output_tokens": 0, "cache_read_tokens": 0, "total_tokens": 0}
    ver_tok = {"input_tokens": 0, "output_tokens": 0, "cache_read_tokens": 0, "total_tokens": 0}
    eval_g_tok = {"input_tokens": 0, "output_tokens": 0, "cache_read_tokens": 0, "total_tokens": 0}
    eval_m_tok = {"input_tokens": 0, "output_tokens": 0, "cache_read_tokens": 0, "total_tokens": 0}
    ext_sec = 0.0
    ver_sec = 0.0
    eval_sec = 0.0
    ext_calls = 0
    ver_calls = 0
    retries = 0
    lit_acc = lit_rej = lit_b_err = lit_leak = lit_logic_err = 0
    gate_acc = gate_unres = gate_rej = gate_auto_unres = gate_l2_rej = gate_l2_unres = 0
    run_docs = 0

    for rf in sorted(run_dir.glob("*.json")):
        if rf.name.endswith(".verified.json"):
            vd = json.loads(rf.read_text(encoding="utf-8"))
            ls = vd.get("literal_stats") or {}
            lit_acc += int(ls.get("layer1_accepted_count", ls.get("accepted_fact_count", 0)))
            lit_rej += int(ls.get("layer1_rejected_count", ls.get("rejected_fact_count", 0)))
            lit_b_err += int(ls.get("boundary_error_count", 0))
            lit_leak += int(ls.get("cross_offer_leak_count", 0))
            lit_logic_err += int(ls.get("logic_error_count", 0))
            gs = vd.get("gate_stats") or {}
            if gs:
                gate_acc += int(gs.get("accepted_fact_count", 0))
                gate_unres += int(gs.get("unresolved_fact_count", 0))
                gate_rej += int(gs.get("rejected_fact_count", 0))
                gate_auto_unres += int(gs.get("auto_unresolved_count", 0))
                gate_l2_rej += int(gs.get("layer2_rejected_count", 0))
                gate_l2_unres += int(gs.get("layer2_unresolved_count", 0))
            continue
        run_docs += 1
        rd = json.loads(rf.read_text(encoding="utf-8"))
        ext_sec += float(rd.get("extraction_elapsed_sec", rd.get("elapsed_sec", 0.0)) or 0.0)
        ver_sec += float(rd.get("verification_elapsed_sec", 0.0) or 0.0)
        ext_calls += int(rd.get("extraction_calls", rd.get("physical_calls", 0)) or 0)
        ver_calls += int(rd.get("verification_calls", 0) or 0)
        retries += int(rd.get("retries", 0) or 0)
        _sum_tokens(ext_tok, rd.get("extraction_tokens") or rd.get("tokens_used"))
        _sum_tokens(ver_tok, rd.get("verification_tokens"))

    eval_docs = []
    if eval_dir.exists():
        for ef in sorted(eval_dir.glob("*.json")):
            ed = json.loads(ef.read_text(encoding="utf-8"))
            eval_docs.append(ed)
            eval_sec += float(ed.get("elapsed_sec", 0.0) or 0.0)
            _sum_tokens(eval_g_tok, ed.get("tokens_grounding"))
            _sum_tokens(eval_m_tok, ed.get("tokens_matching"))

    return {
        "label": label,
        "run_docs": run_docs,
        "eval_docs": len(eval_docs),
        "cost": {
            "extraction_calls": ext_calls,
            "verification_calls": ver_calls,
            "retries": retries,
            "extraction_elapsed_sec": round(ext_sec, 2),
            "verification_elapsed_sec": round(ver_sec, 2),
            "total_pipeline_elapsed_sec": round(ext_sec + ver_sec, 2),
            "eval_elapsed_sec": round(eval_sec, 2),
            "extraction_tokens": ext_tok,
            "verification_tokens": ver_tok,
            "total_pipeline_tokens": ext_tok["total_tokens"] + ver_tok["total_tokens"],
            "eval_grounding_tokens": eval_g_tok,
            "eval_matching_tokens": eval_m_tok,
        },
        "literal": {
            "accepted": lit_acc,
            "rejected": lit_rej,
            "boundary_errors": lit_b_err,
            "cross_offer_leaks": lit_leak,
            "logic_errors": lit_logic_err,
        },
        "gate": {
            "accepted": gate_acc,
            "unresolved": gate_unres,
            "rejected": gate_rej,
            "auto_unresolved": gate_auto_unres,
            "layer2_rejected": gate_l2_rej,
            "layer2_unresolved": gate_l2_unres,
        },
        "metrics_accepted_plus_unresolved": compute_eval_metrics(eval_docs, include_unresolved=True) if eval_docs else None,
        "metrics_accepted_only": compute_eval_metrics(eval_docs, include_unresolved=False) if eval_docs else None,
    }


def _main() -> int:
    parser = argparse.ArgumentParser(description="G-02 v2 deterministic metrics & control scorer")
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_ctl = sub.add_parser("score-controls")
    p_ctl.add_argument("--expected", type=Path, required=True)
    p_ctl.add_argument("--verified-dir", type=Path, required=True)
    p_ctl.add_argument("--output", type=Path, required=True)

    p_sum = sub.add_parser("summarize")
    p_sum.add_argument("--run-dir", type=Path, required=True)
    p_sum.add_argument("--eval-dir", type=Path, required=True)
    p_sum.add_argument("--label", required=True)
    p_sum.add_argument("--output", type=Path, required=True)

    p_base = sub.add_parser("summarize-baseline")
    p_base.add_argument("--baseline-dir", type=Path, required=True)
    p_base.add_argument("--output", type=Path, required=True)

    args = parser.parse_args()
    if args.cmd == "score-controls":
        out = score_synthetic_controls(args.expected, args.verified_dir)
    elif args.cmd == "summarize":
        out = summarize_variant_dirs(args.run_dir, args.eval_dir, args.label)
    else:
        b = args.baseline_dir
        out = {
            "synthetic_frozen_variant_a": summarize_variant_dirs(b / "runs" / "synthetic_frozen" / "variant_a", b / "eval" / "synthetic_frozen" / "variant_a", "synthetic_frozen/variant_a"),
            "synthetic_frozen_variant_b": summarize_variant_dirs(b / "runs" / "synthetic_frozen" / "variant_b", b / "eval" / "synthetic_frozen" / "variant_b", "synthetic_frozen/variant_b"),
            "dev_v1_variant_a": summarize_variant_dirs(b / "runs" / "dev_v1" / "variant_a", b / "eval" / "dev_v1" / "variant_a", "dev_v1/variant_a"),
            "dev_v1_variant_b": summarize_variant_dirs(b / "runs" / "dev_v1" / "variant_b", b / "eval" / "dev_v1" / "variant_b", "dev_v1/variant_b"),
        }

    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(out, sort_keys=True, indent=2, ensure_ascii=False) + "\n", encoding="utf-8", newline="\n")
    print(json.dumps({"ok": True, "cmd": args.cmd}, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(_main())
