"""Deterministic UTF-8 span, logic-tree, and verification gate for G-02 v2.

Pure Python 3.11 standard library module. Never prints raw document text or
quotes to stdout or stderr.
"""
from __future__ import annotations

import argparse
import copy
import hashlib
import json
import re
from collections import Counter
from pathlib import Path
from typing import Any

HERE = Path(__file__).resolve().parent
DEFAULT_SCHEMA_PATH = HERE / "schema_v2.json"
SCHEMA_VERSION = "g02-v2.0"
GATE_VERSION = "g02-gate-v2.1"
_HEX64_RE = re.compile(r"^[0-9a-f]{64}$")


def load_schemas(path: Path | None = None) -> dict[str, Any]:
    target = path or DEFAULT_SCHEMA_PATH
    return json.loads(target.read_text(encoding="utf-8"))


def sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _matches_type(value: Any, expected: str) -> bool:
    if expected == "object":
        return isinstance(value, dict)
    if expected == "array":
        return isinstance(value, list)
    if expected == "string":
        return isinstance(value, str)
    if expected == "boolean":
        return isinstance(value, bool)
    if expected == "integer":
        return isinstance(value, int) and not isinstance(value, bool)
    if expected == "number":
        return isinstance(value, (int, float)) and not isinstance(value, bool)
    if expected == "null":
        return value is None
    return True


def validate_schema(instance: Any, schema: dict[str, Any], path: str = "<root>") -> list[str]:
    """Minimal stdlib JSON Schema validator covering the G-02 v2 schemas."""
    errors: list[str] = []
    expected_type = schema.get("type")
    if expected_type is not None:
        allowed = expected_type if isinstance(expected_type, list) else [expected_type]
        if not any(_matches_type(instance, t) for t in allowed):
            return [f"{path}:type"]

    if "enum" in schema and instance not in schema["enum"]:
        errors.append(f"{path}:enum")

    if isinstance(instance, str):
        if "minLength" in schema and len(instance) < schema["minLength"]:
            errors.append(f"{path}:minLength")
        if "pattern" in schema and re.search(schema["pattern"], instance) is None:
            errors.append(f"{path}:pattern")

    if isinstance(instance, (int, float)) and not isinstance(instance, bool):
        if "minimum" in schema and instance < schema["minimum"]:
            errors.append(f"{path}:minimum")

    if isinstance(instance, list):
        if "minItems" in schema and len(instance) < schema["minItems"]:
            errors.append(f"{path}:minItems")
        item_schema = schema.get("items")
        if isinstance(item_schema, dict):
            for idx, item in enumerate(instance):
                errors.extend(validate_schema(item, item_schema, f"{path}[{idx}]"))

    if isinstance(instance, dict):
        for req_key in schema.get("required") or []:
            if req_key not in instance:
                errors.append(f"{path}.{req_key}:required")
        props = schema.get("properties") or {}
        if schema.get("additionalProperties") is False:
            for key in sorted(instance.keys()):
                if key not in props:
                    errors.append(f"{path}.{key}:additionalProperties")
        for key in sorted(instance.keys()):
            if key in props:
                errors.extend(validate_schema(instance[key], props[key], f"{path}.{key}"))

    return errors


def find_all_byte_occurrences(haystack: bytes, needle: bytes) -> list[tuple[int, int]]:
    if not needle:
        return []
    out: list[tuple[int, int]] = []
    pos = 0
    while True:
        idx = haystack.find(needle, pos)
        if idx == -1:
            break
        out.append((idx, idx + len(needle)))
        pos = idx + 1
    return out


def merge_intervals(intervals: list[tuple[int, int]]) -> list[tuple[int, int]]:
    if not intervals:
        return []
    ordered = sorted(intervals)
    merged: list[tuple[int, int]] = [ordered[0]]
    for s, e in ordered[1:]:
        ps, pe = merged[-1]
        if s <= pe:
            merged[-1] = (ps, max(pe, e))
        else:
            merged.append((s, e))
    return merged


def interval_contains(outer: list[tuple[int, int]], span: tuple[int, int]) -> bool:
    s, e = span
    for os, oe in outer:
        if os <= s and e <= oe:
            return True
    return False


def interval_total_bytes(intervals: list[tuple[int, int]]) -> int:
    return sum(max(0, e - s) for s, e in merge_intervals(intervals))


def intervals_intersection_bytes(
    a: list[tuple[int, int]], b: list[tuple[int, int]]
) -> int:
    ma = merge_intervals(a)
    mb = merge_intervals(b)
    i = j = total = 0
    while i < len(ma) and j < len(mb):
        s = max(ma[i][0], mb[j][0])
        e = min(ma[i][1], mb[j][1])
        if e > s:
            total += e - s
        if ma[i][1] < mb[j][1]:
            i += 1
        else:
            j += 1
    return total


def intervals_byte_iou(a: list[tuple[int, int]], b: list[tuple[int, int]]) -> float:
    inter = intervals_intersection_bytes(a, b)
    union = interval_total_bytes(a) + interval_total_bytes(b) - inter
    if union <= 0:
        return 1.0 if (not a and not b) else 0.0
    return round(inter / union, 6)


def is_valid_utf8_slice(raw: bytes, start: int, end: int) -> bool:
    if start < 0 or end < start or end > len(raw):
        return False
    try:
        raw[start:end].decode("utf-8")
        return True
    except UnicodeDecodeError:
        return False


def resolve_span_in_bytes(
    raw: bytes,
    quote: str | None,
    occurrence_index: int = 0,
    preferred_intervals: list[tuple[int, int]] | None = None,
    span_role: str | None = None,
) -> tuple[dict[str, Any], str | None]:
    """Resolve a verbatim quote to exact [utf8_start, utf8_end) bytes + quote_sha256."""
    base: dict[str, Any] = {
        "quote": quote if isinstance(quote, str) else "",
        "occurrence_index": occurrence_index,
        "utf8_start": None,
        "utf8_end": None,
        "quote_sha256": None,
    }
    if span_role is not None:
        base["span_role"] = span_role

    if not isinstance(quote, str) or not quote:
        return base, "empty_quote"

    qbytes = quote.encode("utf-8")
    all_occ = find_all_byte_occurrences(raw, qbytes)
    if not all_occ:
        return base, "quote_not_found_verbatim"

    candidates = all_occ
    scoped = False
    if preferred_intervals:
        in_scope = [occ for occ in all_occ if interval_contains(preferred_intervals, occ)]
        if in_scope:
            candidates = in_scope
            scoped = True

    if 0 <= occurrence_index < len(candidates):
        s, e = candidates[occurrence_index]
        if not is_valid_utf8_slice(raw, s, e):
            return base, "invalid_utf8_boundary"
        base["utf8_start"] = s
        base["utf8_end"] = e
        base["quote_sha256"] = sha256_hex(raw[s:e])
        reason = "outside_preferred_scope" if (preferred_intervals and not scoped) else None
        return base, reason

    if scoped and 0 <= occurrence_index < len(all_occ):
        s, e = all_occ[occurrence_index]
        if is_valid_utf8_slice(raw, s, e):
            base["utf8_start"] = s
            base["utf8_end"] = e
            base["quote_sha256"] = sha256_hex(raw[s:e])
            return base, "outside_preferred_scope"

    return base, "occurrence_index_out_of_range"


def _resolve_offer_boundaries(
    raw: bytes, offer: dict[str, Any]
) -> tuple[list[tuple[int, int]], list[dict[str, Any]], list[str]]:
    errors: list[str] = []
    mode = offer.get("boundary_mode")
    doc_len = len(raw)

    if doc_len == 0:
        return [], [], ["false_offer_on_empty", "boundary_error"]

    if mode == "full_document":
        return [(0, doc_len)], [], []

    if mode == "excerpt_range":
        sq = offer.get("start_quote")
        eq = offer.get("end_quote")
        if not sq or not eq:
            return [], [], ["missing_excerpt_anchor"]
        s_occ = find_all_byte_occurrences(raw, sq.encode("utf-8"))
        e_occ = find_all_byte_occurrences(raw, eq.encode("utf-8"))
        if not s_occ:
            errors.append("start_quote_not_found")
        if not e_occ:
            errors.append("end_quote_not_found")
        if errors:
            return [], [], errors
        s_start = s_occ[0][0]
        valid_ends = [end for (_, end) in e_occ if end >= s_start]
        if not valid_ends:
            return [], [], ["end_quote_before_start_quote"]
        e_end = valid_ends[0]
        if not is_valid_utf8_slice(raw, s_start, e_end):
            return [], [], ["invalid_utf8_boundary"]
        eq_bytes = eq.encode("utf-8")
        return (
            [(s_start, e_end)],
            [
                {
                    "quote": sq,
                    "occurrence_index": 0,
                    "utf8_start": s_start,
                    "utf8_end": s_occ[0][1],
                    "quote_sha256": sha256_hex(raw[s_start : s_occ[0][1]]),
                },
                {
                    "quote": eq,
                    "occurrence_index": 0,
                    "utf8_start": e_end - len(eq_bytes),
                    "utf8_end": e_end,
                    "quote_sha256": sha256_hex(raw[e_end - len(eq_bytes) : e_end]),
                },
            ],
            [],
        )

    if mode == "disjoint_spans":
        spans_in = offer.get("evidence_spans") or []
        if not spans_in:
            return [], [], ["empty_disjoint_spans"]
        intervals: list[tuple[int, int]] = []
        resolved: list[dict[str, Any]] = []
        for sp in spans_in:
            r, err = resolve_span_in_bytes(raw, sp.get("quote"), int(sp.get("occurrence_index", 0)))
            resolved.append(r)
            if err:
                errors.append(f"disjoint_span:{err}")
            elif r["utf8_start"] is not None and r["utf8_end"] is not None:
                intervals.append((r["utf8_start"], r["utf8_end"]))
        return merge_intervals(intervals), resolved, errors

    return [], [], ["unknown_boundary_mode"]


def verify_layer1_pass1(
    input_record: dict[str, Any],
    pass1_output: dict[str, Any],
    pass1_schema: dict[str, Any],
) -> dict[str, Any]:
    """Validate Pass 1 offer segmentation and resolve UTF-8 boundaries."""
    raw = input_record["text"].encode("utf-8")
    actual_sha = sha256_hex(raw)
    schema_errors = validate_schema(pass1_output, pass1_schema)
    format_errors = list(schema_errors)
    document_errors: list[str] = []
    if schema_errors:
        document_errors.append("pass1_schema_invalid")
    expected_sha = input_record.get("text_sha256")
    if expected_sha and actual_sha != expected_sha:
        format_errors.append("input_text_sha256_mismatch")
        document_errors.append("input_text_sha256_mismatch")

    result: dict[str, Any] = {
        "schema_version": SCHEMA_VERSION,
        "gate_version": GATE_VERSION,
        "input_id": input_record["id"],
        "input_text_sha256": actual_sha,
        "input_utf8_bytes": len(raw),
        "document_valid": len(document_errors) == 0,
        "document_errors": sorted(set(document_errors)),
        "format_valid": len(format_errors) == 0,
        "format_errors": format_errors,
        "pii_incident": bool(pass1_output.get("pii_incident", False)) if isinstance(pass1_output, dict) else False,
        "shared_context_spans": [],
        "shared_context_intervals": [],
        "non_offer_reason": pass1_output.get("non_offer_reason") if isinstance(pass1_output, dict) else None,
        "offers": [],
        "boundary_errors": [],
        "overlapping_offer_pairs": [],
    }
    if not isinstance(pass1_output, dict):
        return result

    shared_intervals: list[tuple[int, int]] = []
    for sp in pass1_output.get("shared_context_spans") or []:
        if not isinstance(sp, dict):
            continue
        r, err = resolve_span_in_bytes(raw, sp.get("quote"), int(sp.get("occurrence_index", 0)), span_role="shared_context")
        result["shared_context_spans"].append(r)
        if err:
            result["boundary_errors"].append(f"shared_context:{err}")
        elif r["utf8_start"] is not None and r["utf8_end"] is not None:
            shared_intervals.append((r["utf8_start"], r["utf8_end"]))
    shared_intervals = merge_intervals(shared_intervals)
    result["shared_context_intervals"] = [list(x) for x in shared_intervals]

    raw_offers = [o for o in (pass1_output.get("offers") or []) if isinstance(o, dict)]
    oid_counts = Counter((o.get("offer_id") or f"O{idx + 1}") for idx, o in enumerate(raw_offers))
    dup_oids = {oid for oid, cnt in oid_counts.items() if cnt > 1}
    for oid in sorted(dup_oids):
        result["format_errors"].append(f"duplicate_offer_id:{oid}")
    if dup_oids:
        result["format_valid"] = False

    offer_intervals_map: dict[str, list[tuple[int, int]]] = {}
    for idx, off in enumerate(raw_offers):
        oid = off.get("offer_id") or f"O{idx + 1}"
        intervals, res_spans, b_errs = _resolve_offer_boundaries(raw, off)
        if oid in dup_oids:
            b_errs = list(b_errs) + ["duplicate_offer_id"]
        if off.get("boundary_mode") != "disjoint_spans" and off.get("evidence_spans"):
            extra_resolved = []
            for sp in off.get("evidence_spans") or []:
                r, err = resolve_span_in_bytes(raw, sp.get("quote"), int(sp.get("occurrence_index", 0)), intervals or None)
                extra_resolved.append(r)
                if err and err != "outside_preferred_scope":
                    b_errs.append(f"offer_evidence_span:{oid}:{err}")
            res_spans = extra_resolved if not res_spans else res_spans + extra_resolved
        if b_errs:
            result["boundary_errors"].extend(f"{oid}:{e}" for e in b_errs)
        if oid not in dup_oids:
            offer_intervals_map[oid] = intervals
        result["offers"].append(
            {
                "offer_id": oid,
                "offer_type": off.get("offer_type", "ambiguous"),
                "ambiguity_reason": off.get("ambiguity_reason"),
                "boundary_mode": off.get("boundary_mode"),
                "start_quote": off.get("start_quote"),
                "end_quote": off.get("end_quote"),
                "boundary_intervals": [list(x) for x in intervals],
                "boundary_valid": len(b_errs) == 0 and len(intervals) > 0 and oid not in dup_oids,
                "boundary_errors": b_errs,
                "evidence_spans": res_spans,
            }
        )

    oids = list(offer_intervals_map.keys())
    for i in range(len(oids)):
        for j in range(i + 1, len(oids)):
            ia, ib = offer_intervals_map[oids[i]], offer_intervals_map[oids[j]]
            if ia and ib:
                iou = intervals_byte_iou(ia, ib)
                if iou > 0.5:
                    result["overlapping_offer_pairs"].append(
                        {"offer_a": oids[i], "offer_b": oids[j], "byte_iou": iou}
                    )
    return result


def slice_offer_for_pass2(
    input_record: dict[str, Any],
    resolved_pass1: dict[str, Any],
    offer_id: str,
) -> dict[str, Any]:
    """Slice one offer + shared context bytes and retain exact byte-offset mapping."""
    raw = input_record["text"].encode("utf-8")
    target = next((o for o in resolved_pass1["offers"] if o["offer_id"] == offer_id), None)
    if target is None or not target["boundary_valid"] or not target["boundary_intervals"]:
        raise ValueError(f"Offer {offer_id} has no valid resolved boundaries")

    offer_segments = []
    offer_text_parts = []
    for s, e in target["boundary_intervals"]:
        seg_text = raw[s:e].decode("utf-8")
        offer_segments.append({"orig_start": s, "orig_end": e, "text": seg_text})
        offer_text_parts.append(seg_text)

    shared_segments = []
    shared_text_parts = []
    for s, e in resolved_pass1.get("shared_context_intervals") or []:
        seg_text = raw[s:e].decode("utf-8")
        shared_segments.append({"orig_start": s, "orig_end": e, "text": seg_text})
        shared_text_parts.append(seg_text)

    return {
        "input_id": input_record["id"],
        "offer_id": offer_id,
        "offer_type": target["offer_type"],
        "offer_text": "\n...\n".join(offer_text_parts),
        "shared_context_text": "\n---\n".join(shared_text_parts),
        "offer_segments": offer_segments,
        "shared_segments": shared_segments,
    }


def _remap_span_list(
    raw: bytes,
    spans: list[dict[str, Any]],
    raw_segments: list[dict[str, Any]],
    allowed_scope: list[tuple[int, int]],
) -> list[dict[str, Any]]:
    remapped = []
    for sp in spans or []:
        q = sp.get("quote") or ""
        occ_idx = int(sp.get("occurrence_index", 0))
        role = sp.get("span_role", "fact_text")
        qb = q.encode("utf-8")
        slice_hits: list[tuple[int, int]] = []
        for seg in raw_segments:
            seg_bytes = raw[seg["orig_start"] : seg["orig_end"]]
            for ls, le in find_all_byte_occurrences(seg_bytes, qb):
                slice_hits.append((seg["orig_start"] + ls, seg["orig_start"] + le))
        if 0 <= occ_idx < len(slice_hits):
            target_span = slice_hits[occ_idx]
            in_scope_hits = [
                occ for occ in find_all_byte_occurrences(raw, qb) if interval_contains(allowed_scope, occ)
            ]
            try:
                scoped_idx = in_scope_hits.index(target_span)
            except ValueError:
                scoped_idx = occ_idx
            remapped.append({"quote": q, "occurrence_index": scoped_idx, "span_role": role})
        else:
            remapped.append({"quote": q, "occurrence_index": occ_idx + 10000, "span_role": role})
    return remapped


def remap_pass2_to_full_doc(
    input_record: dict[str, Any],
    offer_slice: dict[str, Any],
    pass2_output: dict[str, Any],
) -> dict[str, Any]:
    """Remap Pass 2 quote occurrence indices from offer slice to full document scope."""
    raw = input_record["text"].encode("utf-8")
    offer_iv = [(s["orig_start"], s["orig_end"]) for s in offer_slice["offer_segments"]]
    shared_iv = [(s["orig_start"], s["orig_end"]) for s in offer_slice["shared_segments"]]
    allowed_scope = merge_intervals(offer_iv + shared_iv)
    raw_segments = offer_slice["offer_segments"] + offer_slice["shared_segments"]

    out = copy.deepcopy(pass2_output)
    for f in out.get("facts") or []:
        f["evidence"] = _remap_span_list(raw, f.get("evidence") or [], raw_segments, allowed_scope)
        scope = f.get("scope") or {}
        if scope.get("scope_evidence"):
            scope["scope_evidence"] = _remap_span_list(raw, scope["scope_evidence"], raw_segments, allowed_scope)
    for node in out.get("logic_nodes") or []:
        if node.get("condition_evidence"):
            node["condition_evidence"] = _remap_span_list(raw, node["condition_evidence"], raw_segments, allowed_scope)
    return out


def compile_logic_trees_detailed(
    logic_nodes: list[dict[str, Any]],
    root_ids: list[str],
    valid_fact_ids: set[str],
    raw: bytes,
    preferred_intervals: list[tuple[int, int]] | None = None,
) -> tuple[list[dict[str, Any]], list[str], set[str], bool]:
    """Compile flat DAG logic_nodes into nested AST trees with fail-closed error attribution."""
    if not logic_nodes and not root_ids:
        return [], [], set(), False

    errors: list[str] = []
    affected_fact_ids: set[str] = set()
    has_unattributed_error = False
    node_map: dict[str, dict[str, Any]] = {}

    for node in logic_nodes or []:
        if not isinstance(node, dict):
            errors.append("invalid_logic_node_type")
            has_unattributed_error = True
            continue
        nid = node.get("node_id")
        if not nid:
            errors.append("missing_node_id")
            has_unattributed_error = True
            continue
        if nid in node_map:
            errors.append(f"duplicate_node_id:{nid}")
            has_unattributed_error = True
            continue
        node_map[nid] = node

    if errors:
        for node in logic_nodes or []:
            if isinstance(node, dict):
                if node.get("fact_id"):
                    affected_fact_ids.add(node["fact_id"])
                if node.get("condition_fact_id"):
                    affected_fact_ids.add(node["condition_fact_id"])
        return [], sorted(set(errors)), affected_fact_ids, has_unattributed_error

    def validate_node_fields(nid: str, node: dict[str, Any]) -> list[str]:
        op = node.get("op")
        if op not in ("ref", "and", "or", "not", "if", "unresolved"):
            return [f"invalid_logic_op:{nid}:{op}"]
        errs: list[str] = []
        has_children = bool(node.get("child_ids"))
        has_fact = node.get("fact_id") is not None
        has_cond_fact = node.get("condition_fact_id") is not None
        has_cond_text = node.get("condition_text") is not None
        has_cond_ev = bool(node.get("condition_evidence"))
        has_neg_kind = node.get("negation_kind") is not None
        has_reason = node.get("reason") is not None

        if op == "ref":
            if has_children:
                errs.append(f"ref_with_children:{nid}")
            if has_cond_fact or has_cond_text or has_cond_ev or has_neg_kind or has_reason:
                errs.append(f"invalid_field_for_op:{nid}:ref")
        elif op in ("and", "or"):
            if has_fact or has_cond_fact or has_cond_text or has_cond_ev or has_neg_kind or has_reason:
                errs.append(f"invalid_field_for_op:{nid}:{op}")
        elif op == "not":
            if has_fact or has_cond_fact or has_cond_text or has_cond_ev or has_reason:
                errs.append(f"invalid_field_for_op:{nid}:not")
        elif op == "if":
            if has_fact or has_neg_kind or has_reason:
                errs.append(f"invalid_field_for_op:{nid}:if")
        elif op == "unresolved":
            if has_neg_kind:
                errs.append(f"invalid_field_for_op:{nid}:unresolved")
        return errs

    def collect_reachable_nodes(start_nids: list[str]) -> set[str]:
        visited: set[str] = set()
        stack = [s for s in start_nids if isinstance(s, str) and s in node_map]
        while stack:
            cur = stack.pop()
            if cur in visited:
                continue
            visited.add(cur)
            nd = node_map.get(cur)
            if not nd:
                continue
            for cid in nd.get("child_ids") or []:
                if isinstance(cid, str) and cid in node_map:
                    stack.append(cid)
        return visited

    def collect_reachable_facts(start_nid: str) -> set[str]:
        found: set[str] = set()
        visited: set[str] = set()
        stack = [start_nid]
        while stack:
            cur = stack.pop()
            if cur in visited:
                continue
            visited.add(cur)
            nd = node_map.get(cur)
            if not nd:
                continue
            if nd.get("fact_id"):
                found.add(nd["fact_id"])
            if nd.get("condition_fact_id"):
                found.add(nd["condition_fact_id"])
            for cid in nd.get("child_ids") or []:
                stack.append(cid)
        return found

    def build(nid: str, visiting: set[str]) -> tuple[dict[str, Any] | None, bool]:
        if nid not in node_map:
            errors.append(f"dangling_node_ref:{nid}")
            return None, False
        if nid in visiting:
            errors.append(f"cycle_detected:{nid}")
            return None, False
        node = node_map[nid]
        field_errs = validate_node_fields(nid, node)
        if field_errs:
            errors.extend(field_errs)
            return None, False
        op = node.get("op")
        next_visiting = visiting | {nid}

        if op == "ref":
            fid = node.get("fact_id")
            if not fid or fid not in valid_fact_ids:
                errors.append(f"dangling_fact_ref:{nid}:{fid}")
                return None, False
            return {"node_id": nid, "op": "ref", "fact_id": fid}, True

        if op == "unresolved":
            ufid = node.get("fact_id")
            if ufid is not None and ufid not in valid_fact_ids:
                errors.append(f"dangling_fact_ref:{nid}:{ufid}")
                return None, False
            ucfid = node.get("condition_fact_id")
            if ucfid is not None and ucfid not in valid_fact_ids:
                errors.append(f"dangling_condition_fact_ref:{nid}:{ucfid}")
                return None, False
            cond_ev_res = []
            cond_ok = True
            for sp in node.get("condition_evidence") or []:
                r, err = resolve_span_in_bytes(
                    raw, sp.get("quote"), int(sp.get("occurrence_index", 0)), preferred_intervals, sp.get("span_role")
                )
                cond_ev_res.append(r)
                if err:
                    errors.append(f"unresolved_condition_span:{nid}:{err}")
                    cond_ok = False
            children = []
            children_ok = True
            for cid in node.get("child_ids") or []:
                child, ok = build(cid, next_visiting)
                if ok and child is not None:
                    children.append(child)
                else:
                    children_ok = False
            if not cond_ok or not children_ok:
                return None, False
            return {
                "node_id": nid,
                "op": "unresolved",
                "fact_id": ufid,
                "children": children,
                "condition_text": node.get("condition_text"),
                "condition_evidence": cond_ev_res,
                "reason": node.get("reason") or "unresolved_structure",
            }, True

        child_ids = node.get("child_ids") or []
        arity_ok = True
        if op in ("and", "or") and len(child_ids) < 2:
            errors.append(f"invalid_arity:{nid}:{op}:{len(child_ids)}")
            arity_ok = False
        if op in ("not", "if") and len(child_ids) != 1:
            errors.append(f"invalid_arity:{nid}:{op}:{len(child_ids)}")
            arity_ok = False

        children = []
        ok_all = arity_ok
        for cid in child_ids:
            child, ok = build(cid, next_visiting)
            if not ok or child is None:
                ok_all = False
            else:
                children.append(child)
        if not ok_all:
            return None, False

        tree_node: dict[str, Any] = {
            "node_id": nid,
            "op": op,
            "children": children,
        }
        if op == "not":
            tree_node["negation_kind"] = node.get("negation_kind")
        if op == "if":
            cfid = node.get("condition_fact_id")
            if cfid is not None and cfid not in valid_fact_ids:
                errors.append(f"dangling_condition_fact_ref:{nid}:{cfid}")
                return None, False
            cond_ev_res = []
            cond_ok = True
            for sp in node.get("condition_evidence") or []:
                r, err = resolve_span_in_bytes(
                    raw, sp.get("quote"), int(sp.get("occurrence_index", 0)), preferred_intervals, sp.get("span_role")
                )
                cond_ev_res.append(r)
                if err:
                    errors.append(f"if_condition_span:{nid}:{err}")
                    cond_ok = False
            if not cond_ok:
                return None, False
            tree_node["condition_fact_id"] = cfid
            tree_node["condition_text"] = node.get("condition_text")
            tree_node["condition_evidence"] = cond_ev_res
        return tree_node, True

    raw_roots = list(root_ids or [])
    valid_root_strs = [r for r in raw_roots if isinstance(r, str) and r]
    if len(valid_root_strs) != len(raw_roots):
        errors.append("invalid_root_id")
        has_unattributed_error = True

    root_counts = Counter(valid_root_strs)
    dup_roots = {rid for rid, cnt in root_counts.items() if cnt > 1}
    for rid in sorted(dup_roots):
        errors.append(f"duplicate_root_id:{rid}")
        reachable = collect_reachable_facts(rid)
        if reachable & valid_fact_ids:
            affected_fact_ids.update(reachable & valid_fact_ids)
        if not (reachable & valid_fact_ids) or (reachable - valid_fact_ids):
            has_unattributed_error = True

    trees: list[dict[str, Any]] = []
    for rid in valid_root_strs:
        if rid in dup_roots:
            continue
        t, ok = build(rid, set())
        if ok and t is not None:
            trees.append(t)
        else:
            reachable = collect_reachable_facts(rid)
            if reachable & valid_fact_ids:
                affected_fact_ids.update(reachable & valid_fact_ids)
            if not (reachable & valid_fact_ids) or (reachable - valid_fact_ids):
                has_unattributed_error = True

    # Audit reachability from declared roots (catches missing roots, partial roots, orphan cycles/nodes)
    reachable_nodes = collect_reachable_nodes([r for r in valid_root_strs if r not in dup_roots])
    unreachable_nids = sorted(set(node_map.keys()) - reachable_nodes)
    children_of_unreachable: set[str] = set()
    if unreachable_nids:
        if not valid_root_strs:
            errors.append("missing_root_expression_ids")
        for nid in unreachable_nids:
            errors.append(f"unreachable_logic_node:{nid}")
            for cid in node_map[nid].get("child_ids") or []:
                if isinstance(cid, str):
                    children_of_unreachable.add(cid)
            # Validate unreachable subgraph for hidden cycles, dangling refs, arity, and field conflicts
            build(nid, set())
            reachable = collect_reachable_facts(nid)
            valid_hits = reachable & valid_fact_ids
            if valid_hits:
                affected_fact_ids.update(valid_hits)
            if not valid_hits or (reachable - valid_fact_ids):
                has_unattributed_error = True

    if children_of_unreachable:
        trees = [t for t in trees if t.get("node_id") not in children_of_unreachable]

    return trees, sorted(set(errors)), affected_fact_ids, has_unattributed_error


def compile_logic_trees(
    logic_nodes: list[dict[str, Any]],
    root_ids: list[str],
    valid_fact_ids: set[str],
    raw: bytes,
    preferred_intervals: list[tuple[int, int]] | None = None,
) -> tuple[list[dict[str, Any]], list[str]]:
    """Compile flat DAG logic_nodes into nested AST trees, detecting cycles & dangling refs."""
    trees, errors, _, _ = compile_logic_trees_detailed(
        logic_nodes, root_ids, valid_fact_ids, raw, preferred_intervals
    )
    return trees, errors


def _collect_fact_ops(trees: list[dict[str, Any]]) -> dict[str, set[str]]:
    """Map each fact_id to the set of logic operators enclosing it."""
    ops_by_fact: dict[str, set[str]] = {}

    def walk(node: dict[str, Any], enclosing: set[str]) -> None:
        op = node.get("op", "")
        cur = enclosing | {op}
        if op == "ref" and node.get("fact_id"):
            ops_by_fact.setdefault(node["fact_id"], set()).update(enclosing)
        elif node.get("fact_id"):
            ops_by_fact.setdefault(node["fact_id"], set()).update(cur)
        for ch in node.get("children") or []:
            walk(ch, cur)

    for tree in trees:
        walk(tree, set())
    return ops_by_fact


def _collect_tree_fact_ids(tree: dict[str, Any]) -> set[str]:
    fids: set[str] = set()

    def walk(node: dict[str, Any]) -> None:
        if node.get("fact_id"):
            fids.add(node["fact_id"])
        if node.get("condition_fact_id"):
            fids.add(node["condition_fact_id"])
        for ch in node.get("children") or []:
            walk(ch)

    walk(tree)
    return fids


def verify_layer1(
    input_record: dict[str, Any],
    pass1_output: dict[str, Any],
    pass2_by_offer: dict[str, dict[str, Any]],
    schemas: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Run Layer-1 deterministic validation, span resolution, logic compilation, and anti-flattening checks."""
    sch = schemas or load_schemas()
    raw = input_record["text"].encode("utf-8")
    p1_res = verify_layer1_pass1(input_record, pass1_output, sch["pass1_offers_v2_schema"])

    format_errors = list(p1_res["format_errors"])
    document_errors = list(p1_res.get("document_errors") or [])
    document_valid = bool(p1_res.get("document_valid", True))
    cross_leaks: list[dict[str, Any]] = []
    offer_intervals_map = {
        o["offer_id"]: [tuple(iv) for iv in o["boundary_intervals"]]
        for o in p1_res["offers"]
        if o.get("boundary_valid")
    }
    shared_intervals = [tuple(iv) for iv in p1_res["shared_context_intervals"]]

    stats = {
        "offer_count": len(p1_res["offers"]),
        "layer1_accepted_count": 0,
        "layer1_rejected_count": 0,
        "quote_total": 0,
        "quote_resolved": 0,
        "quote_failed": 0,
        "cross_offer_leak_count": 0,
        "boundary_error_count": len(p1_res["boundary_errors"]),
        "logic_error_count": 0,
    }
    auto_unresolved_count = 0

    offers_out: list[dict[str, Any]] = []
    for off in p1_res["offers"]:
        oid = off["offer_id"]
        intervals = offer_intervals_map.get(oid, []) if off.get("boundary_valid") else []
        allowed_scope = merge_intervals(intervals + shared_intervals) if intervals else []
        other_iv: list[tuple[int, int]] = []
        for other_oid, oiv in offer_intervals_map.items():
            if other_oid != oid and oiv:
                other_iv.extend(oiv)
        other_iv = merge_intervals(other_iv)

        p2 = pass2_by_offer.get(oid)
        pass2_block_reasons: list[str] = []
        if p2 is not None:
            p2_errs = validate_schema(p2, sch["pass2_structured_v2_schema"], f"pass2[{oid}]")
            if p2_errs:
                format_errors.extend(p2_errs)
                pass2_block_reasons.append("pass2_schema_invalid")
            if not isinstance(p2, dict) or p2.get("offer_id") != oid:
                format_errors.append(f"pass2_offer_id_mismatch:{oid}")
                pass2_block_reasons.append("pass2_offer_id_mismatch")
            if isinstance(p2, dict) and p2.get("pii_incident"):
                p1_res["pii_incident"] = True
        pass2_invalid = bool(pass2_block_reasons)

        raw_facts = [f for f in ((p2.get("facts") if isinstance(p2, dict) else None) or []) if isinstance(f, dict)]
        fid_counts = Counter((f.get("fact_id") or "F?") for f in raw_facts)
        dup_fids = {fid for fid, cnt in fid_counts.items() if cnt > 1}
        for fid in sorted(dup_fids):
            format_errors.append(f"duplicate_fact_id:{oid}:{fid}")

        offer_block_reasons: list[str] = list(document_errors)
        if not off.get("boundary_valid") or not intervals:
            offer_block_reasons.append("invalid_offer_boundary")
        offer_block_reasons.extend(pass2_block_reasons)

        l1_facts: list[dict[str, Any]] = []
        rejected_facts: list[dict[str, Any]] = []
        valid_fact_ids: set[str] = set()

        for f in raw_facts:
            fid = f.get("fact_id") or "F?"
            fact_reasons: list[str] = list(offer_block_reasons)
            resolved_ev: list[dict[str, Any]] = []
            if len(raw) == 0:
                fact_reasons.append("empty_document")
            if fid in dup_fids:
                fact_reasons.append("duplicate_fact_id")
            ev_list = f.get("evidence") or []
            if not ev_list:
                fact_reasons.append("missing_evidence")

            scope_in = f.get("scope") or {"scope_type": "unknown", "scope_label": None, "scope_evidence": []}
            resolved_scope_ev: list[dict[str, Any]] = []
            scope_ev_failed = False

            if not offer_block_reasons:
                for sp in ev_list:
                    stats["quote_total"] += 1
                    r, err = resolve_span_in_bytes(
                        raw,
                        sp.get("quote"),
                        int(sp.get("occurrence_index", 0)),
                        allowed_scope,
                        sp.get("span_role", "fact_text"),
                    )
                    resolved_ev.append(r)
                    if err == "outside_preferred_scope":
                        s, e = r["utf8_start"], r["utf8_end"]
                        if s is not None and e is not None and interval_contains(other_iv, (s, e)):
                            fact_reasons.append("cross_offer_span_leak")
                            stats["cross_offer_leak_count"] += 1
                            cross_leaks.append({"offer_id": oid, "fact_id": fid, "span": [s, e]})
                        else:
                            fact_reasons.append("quote_outside_offer_boundary")
                        stats["quote_resolved"] += 1
                    elif err is not None:
                        fact_reasons.append(err)
                        stats["quote_failed"] += 1
                    else:
                        stats["quote_resolved"] += 1

                for sp in scope_in.get("scope_evidence") or []:
                    r, err = resolve_span_in_bytes(
                        raw,
                        sp.get("quote"),
                        int(sp.get("occurrence_index", 0)),
                        allowed_scope,
                        sp.get("span_role", "scope_anchor"),
                    )
                    resolved_scope_ev.append(r)
                    if err is not None:
                        scope_ev_failed = True
            else:
                for sp in ev_list:
                    stats["quote_total"] += 1
                    stats["quote_failed"] += 1
                    resolved_ev.append({
                        "quote": sp.get("quote") if isinstance(sp.get("quote"), str) else "",
                        "occurrence_index": int(sp.get("occurrence_index", 0)),
                        "utf8_start": None,
                        "utf8_end": None,
                        "quote_sha256": None,
                        "span_role": sp.get("span_role", "fact_text"),
                    })

            fact_obj: dict[str, Any] = {
                "fact_id": fid,
                "category": f.get("category", "unknown"),
                "statement": f.get("statement", ""),
                "modality": f.get("modality", "unknown"),
                "polarity": f.get("polarity", "positive"),
                "negated": bool(f.get("negated", False)),
                "scope": {
                    "scope_type": scope_in.get("scope_type", "unknown"),
                    "scope_label": scope_in.get("scope_label"),
                    "scope_evidence": resolved_scope_ev,
                },
                "conditions_or_qualifiers": list(f.get("conditions_or_qualifiers") or []),
                "alternatives": list(f.get("alternatives") or []),
                "structure_status": f.get("structure_status", "resolved"),
                "unresolved_reason": f.get("unresolved_reason"),
                "evidence": resolved_ev,
                "_scope_ev_failed": scope_ev_failed,
            }

            if fact_reasons:
                fact_obj.pop("_scope_ev_failed", None)
                fact_obj["rejection_reasons"] = sorted(set(fact_reasons))
                rejected_facts.append(fact_obj)
                stats["layer1_rejected_count"] += 1
            else:
                l1_facts.append(fact_obj)
                valid_fact_ids.add(fid)
                stats["layer1_accepted_count"] += 1

        logic_trees: list[dict[str, Any]] = []
        logic_errors: list[str] = []
        affected_by_logic: set[str] = set()
        has_unattributed_logic_err = False
        if not offer_block_reasons and isinstance(p2, dict) and (p2.get("logic_nodes") or p2.get("root_expression_ids")):
            logic_trees, logic_errors, affected_by_logic, has_unattributed_logic_err = compile_logic_trees_detailed(
                p2.get("logic_nodes") or [],
                p2.get("root_expression_ids") or [],
                valid_fact_ids,
                raw,
                allowed_scope,
            )
            stats["logic_error_count"] += len(logic_errors)

        fact_ops = _collect_fact_ops(logic_trees)

        # Anti-flattening, logic-DAG failure, and polarity/modality consistency guards
        for f in l1_facts:
            fid = f["fact_id"]
            ops = fact_ops.get(fid, set())
            scope_ev_failed = f.pop("_scope_ev_failed", False)
            auto_reasons: list[str] = []

            if fid in affected_by_logic:
                auto_reasons.append("broken_logic_dag")
            if has_unattributed_logic_err:
                auto_reasons.append("unattributed_logic_dag_error")
            if scope_ev_failed:
                auto_reasons.append("scope_evidence_unresolved")
            if len(f["alternatives"]) >= 2 and not ({"or", "unresolved"} & ops):
                auto_reasons.append("alternatives_without_or_logic_node")
            if f["scope"]["scope_type"] == "conditional":
                has_scope_anchor = any(sp["utf8_start"] is not None for sp in f["scope"]["scope_evidence"])
                if not has_scope_anchor and not ({"if", "unresolved"} & ops):
                    auto_reasons.append("conditional_scope_without_anchor_or_if_node")
            if f["negated"] != (f["polarity"] == "negated"):
                auto_reasons.append("polarity_modality_contradiction")
            elif f["modality"] == "required" and f["negated"]:
                auto_reasons.append("polarity_modality_contradiction")
            elif f["modality"] in ("not_required", "prohibited_or_excluded") and not f["negated"]:
                auto_reasons.append("polarity_modality_contradiction")

            if auto_reasons:
                if f["structure_status"] != "unresolved":
                    auto_unresolved_count += 1
                f["structure_status"] = "unresolved"
                existing = f["unresolved_reason"]
                merged = sorted(set(([existing] if existing else []) + auto_reasons))
                f["unresolved_reason"] = ";".join(merged)

        offers_out.append(
            {
                **off,
                "pass2_invalid": pass2_invalid,
                "layer1_facts": l1_facts,
                "accepted_facts": [],
                "unresolved_facts": [],
                "rejected_facts": rejected_facts,
                "logic_trees": logic_trees,
                "logic_errors": logic_errors,
            }
        )

    return {
        "schema_version": SCHEMA_VERSION,
        "gate_version": GATE_VERSION,
        "input_id": input_record["id"],
        "input_text_sha256": p1_res["input_text_sha256"],
        "input_utf8_bytes": p1_res["input_utf8_bytes"],
        "document_valid": document_valid,
        "document_errors": document_errors,
        "mode": "layer1_only",
        "format_valid": len(format_errors) == 0,
        "format_errors": format_errors,
        "pii_incident": p1_res["pii_incident"],
        "shared_context_spans": p1_res["shared_context_spans"],
        "shared_context_intervals": p1_res["shared_context_intervals"],
        "non_offer_reason": p1_res["non_offer_reason"],
        "offers": offers_out,
        "boundary_errors": p1_res["boundary_errors"],
        "overlapping_offer_pairs": p1_res["overlapping_offer_pairs"],
        "cross_offer_span_leaks": cross_leaks,
        "literal_stats": stats,
        "gate_stats": {
            "accepted_fact_count": 0,
            "unresolved_fact_count": 0,
            "rejected_fact_count": stats["layer1_rejected_count"],
            "auto_unresolved_count": auto_unresolved_count,
            "layer2_rejected_count": 0,
            "layer2_unresolved_count": 0,
            "false_offer_flagged_count": 0,
        },
    }


def apply_verification_gate(
    layer1_result: dict[str, Any],
    verifier_by_offer: dict[str, dict[str, Any]],
    schemas: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Apply Layer-2 independent verifier verdicts deterministically (fail-closed, no bypass)."""
    sch = schemas or load_schemas()
    result = copy.deepcopy(layer1_result)
    l1_compat = (
        isinstance(layer1_result, dict)
        and layer1_result.get("gate_version") == GATE_VERSION
        and layer1_result.get("mode") == "layer1_only"
        and isinstance(layer1_result.get("document_valid"), bool)
    )
    doc_errors = list(result.get("document_errors") or [])
    if not l1_compat:
        doc_errors.append("legacy_or_incompatible_layer1_gate_version")
        result["format_errors"].append("legacy_or_incompatible_layer1_gate_version")
        result["format_valid"] = False
    if "input_text_sha256_mismatch" in (result.get("format_errors") or []) and "input_text_sha256_mismatch" not in doc_errors:
        doc_errors.append("input_text_sha256_mismatch")
    doc_valid = l1_compat and (result.get("document_valid") is True) and len(doc_errors) == 0
    result["mode"] = "layer1_and_layer2_gated"
    result["gate_version"] = GATE_VERSION
    result["document_valid"] = doc_valid
    result["document_errors"] = sorted(set(doc_errors))

    total_acc = 0
    total_unres = 0
    total_rej = 0
    l2_rej = 0
    l2_unres = 0
    false_offers = 0

    for off in result["offers"]:
        oid = off["offer_id"]
        ver = verifier_by_offer.get(oid)
        ver_errors: list[str] = []
        if ver is not None:
            ver_errors = validate_schema(ver, sch["independent_verifier_v2_schema"], f"verifier[{oid}]")
            result["format_errors"].extend(ver_errors)
            if ver_errors:
                result["format_valid"] = False

        block_reasons: list[str] = list(result["document_errors"])
        if not off.get("boundary_valid") or not off.get("boundary_intervals"):
            block_reasons.append("invalid_offer_boundary")
        if off.get("pass2_invalid"):
            block_reasons.append("pass2_invalid")

        is_false_offer = False
        offer_type_valid = False
        offer_reason_code = "missing_verifier_output"
        if ver is None:
            block_reasons.append("missing_verifier_output")
        else:
            if ver_errors or not isinstance(ver, dict):
                block_reasons.append("verifier_schema_invalid")
            if not isinstance(ver, dict) or ver.get("offer_id") != oid:
                result["format_errors"].append(f"verifier_offer_id_mismatch:{oid}")
                result["format_valid"] = False
                block_reasons.append("verifier_offer_id_mismatch")
            if isinstance(ver, dict):
                is_false_offer = bool(ver.get("is_false_offer", False))
                offer_type_valid = bool(ver.get("offer_type_valid", False))
                offer_reason_code = str(ver.get("offer_reason_code") or "ok")
                if is_false_offer:
                    false_offers += 1
                    block_reasons.append("false_offer")
                if not offer_type_valid:
                    block_reasons.append("offer_type_invalid")

        if block_reasons:
            block_reasons = sorted(set(block_reasons))
            off["verifier_meta"] = {
                "present": ver is not None,
                "is_false_offer": is_false_offer,
                "offer_type_valid": offer_type_valid,
                "reason_code": offer_reason_code,
                "offer_gate_passed": False,
                "offer_block_reasons": block_reasons,
            }
            rejected = list(off["rejected_facts"])
            for f in off["layer1_facts"]:
                rf = copy.deepcopy(f)
                rf["verification_status"] = "rejected"
                rf["rejection_reasons"] = block_reasons
                rejected.append(rf)
                l2_rej += 1
            for tree in off.get("logic_trees") or []:
                tree["verification_status"] = "rejected"
            off["accepted_facts"] = []
            off["unresolved_facts"] = []
            off["rejected_facts"] = rejected
            off["layer1_facts"] = []
            total_rej += len(rejected)
            continue

        off["verifier_meta"] = {
            "present": True,
            "is_false_offer": False,
            "offer_type_valid": True,
            "reason_code": offer_reason_code,
            "offer_gate_passed": True,
            "offer_block_reasons": [],
        }

        raw_fv = [fv for fv in (ver.get("fact_verdicts") or []) if isinstance(fv, dict)]
        fv_counts = Counter(fv.get("fact_id") for fv in raw_fv)
        dup_ver_fids = {fid for fid, cnt in fv_counts.items() if cnt > 1}
        for fid in sorted(x for x in dup_ver_fids if x is not None):
            result["format_errors"].append(f"duplicate_verifier_fact_id:{oid}:{fid}")
        if dup_ver_fids:
            result["format_valid"] = False
        fact_vmap = {fv["fact_id"]: fv for fv in raw_fv if fv["fact_id"] not in dup_ver_fids}

        raw_lv = [lv for lv in (ver.get("logic_verdicts") or []) if isinstance(lv, dict)]
        lv_counts = Counter(lv.get("root_id") for lv in raw_lv)
        dup_ver_rids = {rid for rid, cnt in lv_counts.items() if cnt > 1}
        for rid in sorted(x for x in dup_ver_rids if x is not None):
            result["format_errors"].append(f"duplicate_verifier_logic_root_id:{oid}:{rid}")
        if dup_ver_rids:
            result["format_valid"] = False
        logic_vmap = {lv["root_id"]: lv for lv in raw_lv if lv["root_id"] not in dup_ver_rids}

        # Propagate logic tree verdicts to referenced facts
        tree_unresolved_facts: dict[str, list[str]] = {}
        tree_rejected_facts: dict[str, list[str]] = {}
        for tree in off.get("logic_trees") or []:
            rid = tree.get("node_id")
            if rid in dup_ver_rids:
                tree["verification_status"] = "rejected"
                for fid in _collect_tree_fact_ids(tree):
                    tree_rejected_facts.setdefault(fid, []).append("duplicate_verifier_logic_root_id")
                continue
            lv = logic_vmap.get(rid)
            if tree.get("op") == "unresolved":
                tree["verification_status"] = "unresolved"
                for fid in _collect_tree_fact_ids(tree):
                    tree_unresolved_facts.setdefault(fid, []).append("unresolved_logic_root")
            elif lv is None:
                tree["verification_status"] = "unresolved"
                for fid in _collect_tree_fact_ids(tree):
                    tree_unresolved_facts.setdefault(fid, []).append("missing_logic_verdict")
            elif lv["verdict"] == "reject":
                tree["verification_status"] = "rejected"
                for fid in _collect_tree_fact_ids(tree):
                    tree_rejected_facts.setdefault(fid, []).append(f"logic_reject:{lv['reason_code']}")
            elif (
                lv["verdict"] == "mark_unresolved"
                or not lv["structure_valid"]
                or not lv["no_flattening"]
                or not lv["scope_valid"]
            ):
                tree["verification_status"] = "unresolved"
                for fid in _collect_tree_fact_ids(tree):
                    tree_unresolved_facts.setdefault(fid, []).append(f"logic_unresolved:{lv['reason_code']}")
            else:
                tree["verification_status"] = "accepted"

        accepted: list[dict[str, Any]] = []
        unresolved: list[dict[str, Any]] = []
        rejected: list[dict[str, Any]] = list(off["rejected_facts"])

        for f in off["layer1_facts"]:
            fid = f["fact_id"]
            fv = fact_vmap.get(fid)
            reject_reasons: list[str] = []
            unres_reasons: list[str] = []

            if fid in dup_ver_fids:
                reject_reasons.append("duplicate_verifier_fact_id")
            elif fv is None:
                reject_reasons.append("missing_verifier_verdict")
            else:
                if not fv["entailed_by_evidence"]:
                    reject_reasons.append("not_entailed")
                if fv["has_ungrounded_inference"]:
                    reject_reasons.append("ungrounded_inference")
                if fv["offer_mixing"]:
                    reject_reasons.append("offer_mixing")
                if fv["verdict"] == "reject":
                    reject_reasons.append(f"verifier_reject:{fv['reason_code']}")
                if fid in tree_rejected_facts:
                    reject_reasons.extend(tree_rejected_facts[fid])

                if not reject_reasons:
                    if f["structure_status"] == "unresolved":
                        unres_reasons.append(f["unresolved_reason"] or "structure_unresolved")
                    if fv["verdict"] == "mark_unresolved":
                        unres_reasons.append(f"verifier_unresolved:{fv['reason_code']}")
                    if not fv["structure_valid"]:
                        unres_reasons.append("invalid_structure")
                    if not fv["modality_valid"]:
                        unres_reasons.append("invalid_modality")
                    if not fv["scope_valid"]:
                        unres_reasons.append("invalid_scope")
                    if fid in tree_unresolved_facts:
                        unres_reasons.extend(tree_unresolved_facts[fid])

            if reject_reasons:
                rf = copy.deepcopy(f)
                rf["verification_status"] = "rejected"
                rf["rejection_reasons"] = sorted(set(reject_reasons))
                rejected.append(rf)
                l2_rej += 1
            elif unres_reasons:
                uf = copy.deepcopy(f)
                uf["verification_status"] = "unresolved"
                uf["structure_status"] = "unresolved"
                uf["unresolved_reason"] = ";".join(sorted(set(unres_reasons)))
                unresolved.append(uf)
                l2_unres += 1
            else:
                af = copy.deepcopy(f)
                af["verification_status"] = "accepted"
                accepted.append(af)

        # Iterative fixpoint propagation: no accepted survivor may remain from a broken/unresolved tree
        changed = True
        while changed:
            changed = False
            rejected_fids = {f["fact_id"] for f in rejected}
            unresolved_fids = {f["fact_id"] for f in unresolved}
            demote_reasons: dict[str, set[str]] = {}
            for tree in off.get("logic_trees") or []:
                t_fids = _collect_tree_fact_ids(tree)
                if (t_fids & rejected_fids) or tree.get("verification_status") == "rejected":
                    if tree.get("verification_status") != "rejected":
                        tree["verification_status"] = "rejected"
                        changed = True
                    for fid in t_fids:
                        demote_reasons.setdefault(fid, set()).add("broken_logic_expression_rejected_sibling")
                elif (t_fids & unresolved_fids) or tree.get("verification_status") == "unresolved":
                    if tree.get("verification_status") == "accepted":
                        tree["verification_status"] = "unresolved"
                        changed = True
                    for fid in t_fids:
                        demote_reasons.setdefault(fid, set()).add("logic_tree_sibling_unresolved")
            if demote_reasons:
                still_accepted: list[dict[str, Any]] = []
                for af in accepted:
                    reasons = demote_reasons.get(af["fact_id"])
                    if reasons:
                        uf = copy.deepcopy(af)
                        uf["verification_status"] = "unresolved"
                        uf["structure_status"] = "unresolved"
                        existing = uf.get("unresolved_reason")
                        uf["unresolved_reason"] = ";".join(sorted(set(([existing] if existing else []) + list(reasons))))
                        unresolved.append(uf)
                        l2_unres += 1
                        changed = True
                    else:
                        still_accepted.append(af)
                accepted = still_accepted

        off["accepted_facts"] = accepted
        off["unresolved_facts"] = unresolved
        off["rejected_facts"] = rejected
        off["layer1_facts"] = []
        total_acc += len(accepted)
        total_unres += len(unresolved)
        total_rej += len(rejected)

    result["gate_stats"]["accepted_fact_count"] = total_acc
    result["gate_stats"]["unresolved_fact_count"] = total_unres
    result["gate_stats"]["rejected_fact_count"] = total_rej
    result["gate_stats"]["layer2_rejected_count"] = l2_rej
    result["gate_stats"]["layer2_unresolved_count"] = l2_unres
    result["gate_stats"]["false_offer_flagged_count"] = false_offers
    return result


def _sanitize_handoff_span(sp: Any, context: str) -> dict[str, Any]:
    """Validate and project a resolved span to provenance-only fields (no raw quote)."""
    if not isinstance(sp, dict):
        raise ValueError(f"Invalid span object in handoff for {context}")
    s = sp.get("utf8_start")
    e = sp.get("utf8_end")
    qsha = sp.get("quote_sha256")
    role = sp.get("span_role")
    if (
        isinstance(s, bool)
        or isinstance(e, bool)
        or not isinstance(s, int)
        or not isinstance(e, int)
        or s < 0
        or e < s
    ):
        raise ValueError(f"Invalid span byte range in handoff for {context}")
    if not isinstance(qsha, str) or _HEX64_RE.fullmatch(qsha) is None:
        raise ValueError(f"Invalid span quote_sha256 in handoff for {context}")
    if not isinstance(role, str) or not role:
        raise ValueError(f"Invalid span_role in handoff for {context}")
    return {
        "utf8_start": s,
        "utf8_end": e,
        "quote_sha256": qsha,
        "span_role": role,
    }


def _sanitize_tree_for_handoff(node: dict[str, Any], offer_id: str) -> dict[str, Any]:
    """Recursively strip raw quotes/occurrence_index from AST condition_evidence."""
    if not isinstance(node, dict):
        raise ValueError(f"Invalid logic tree node in handoff for {offer_id}")
    nid = node.get("node_id") or "?"
    out: dict[str, Any] = {}
    for k, v in node.items():
        if k == "condition_evidence":
            if not isinstance(v, list):
                raise ValueError(f"Invalid condition_evidence in handoff for {offer_id}/{nid}")
            out[k] = [
                _sanitize_handoff_span(sp, f"{offer_id}/{nid}.condition_evidence")
                for sp in v
            ]
        elif k == "children":
            if not isinstance(v, list):
                raise ValueError(f"Invalid children in handoff for {offer_id}/{nid}")
            out[k] = [_sanitize_tree_for_handoff(ch, offer_id) for ch in v]
        else:
            out[k] = copy.deepcopy(v)
    return out


def _find_fact_logic_tree(trees: list[dict[str, Any]], fact_id: str) -> dict[str, Any] | None:
    for tree in trees or []:
        if fact_id in _collect_tree_fact_ids(tree):
            return copy.deepcopy(tree)
    return None


def export_g03_handoff(
    verified_doc: dict[str, Any],
    extractor_version: str = "g02-cand-c-v2.1",
    fact_rev: int = 1,
    representation_id: str = "utf8-v1",
) -> dict[str, Any]:
    """Export G-02 verified output into the G-03 handoff contract (strict version, fail-closed)."""
    if (
        not isinstance(verified_doc, dict)
        or verified_doc.get("gate_version") != GATE_VERSION
        or verified_doc.get("mode") != "layer1_and_layer2_gated"
        or not isinstance(verified_doc.get("document_valid"), bool)
    ):
        raise ValueError(
            "Incompatible or incomplete verified artifact: requires current gate_version, gated mode, and explicit document_valid"
        )

    offers_out = []
    facts_out = []
    logic_trees_out = []
    dropped_rejected = 0
    unresolved_count = 0

    orig_id = verified_doc["input_id"]
    orig_sha = verified_doc["input_text_sha256"]
    utf8_bytes = verified_doc["input_utf8_bytes"]

    doc_ok = (
        verified_doc["document_valid"] is True
        and "input_text_sha256_mismatch" not in (verified_doc.get("format_errors") or [])
    )
    if not doc_ok:
        for off in verified_doc.get("offers") or []:
            dropped_rejected += (
                len(off.get("accepted_facts") or [])
                + len(off.get("unresolved_facts") or [])
                + len(off.get("rejected_facts") or [])
                + len(off.get("layer1_facts") or [])
            )
        return {
            "schema_version": SCHEMA_VERSION,
            "extractor_version": extractor_version,
            "input_id": orig_id,
            "offers": [],
            "facts": [],
            "logic_trees": [],
            "dropped_rejected_fact_count": dropped_rejected,
            "unresolved_fact_count": 0,
        }

    for off in verified_doc.get("offers") or []:
        oid = off["offer_id"]
        otype = off["offer_type"]
        vm = off.get("verifier_meta")
        if (
            not isinstance(off.get("boundary_valid"), bool)
            or not isinstance(off.get("pass2_invalid"), bool)
            or not isinstance(vm, dict)
            or not all(isinstance(vm.get(k), bool) for k in ("present", "is_false_offer", "offer_type_valid", "offer_gate_passed"))
        ):
            raise ValueError(f"Incomplete offer gate metadata in verified artifact for {oid}")

        offer_ok = (
            off["boundary_valid"] is True
            and bool(off.get("boundary_intervals"))
            and off["pass2_invalid"] is False
            and vm["present"] is True
            and vm["is_false_offer"] is False
            and vm["offer_type_valid"] is True
            and vm["offer_gate_passed"] is True
        )
        if not offer_ok:
            dropped_rejected += (
                len(off.get("accepted_facts") or [])
                + len(off.get("unresolved_facts") or [])
                + len(off.get("rejected_facts") or [])
                + len(off.get("layer1_facts") or [])
            )
            continue

        dropped_rejected += len(off.get("rejected_facts") or [])
        accepted_fids = {f["fact_id"] for f in (off.get("accepted_facts") or [])}
        unresolved_fids = {f["fact_id"] for f in (off.get("unresolved_facts") or [])}
        active_fids = accepted_fids | unresolved_fids
        trees = off.get("logic_trees") or []

        for t in trees:
            t_status = t.get("verification_status")
            t_fids = _collect_tree_fact_ids(t)
            if t_fids & accepted_fids:
                if t_status not in ("accepted", "unresolved") or not t_fids.issubset(active_fids):
                    raise ValueError(
                        f"Inconsistent verified artifact for {oid}: accepted fact belongs to rejected or invalid logic tree"
                    )
                if t_status == "unresolved":
                    raise ValueError(
                        f"Inconsistent verified artifact for {oid}: accepted fact belongs to unresolved logic tree"
                    )

        offers_out.append(
            {
                "offer_id": oid,
                "offer_type": otype,
                "boundary_valid": True,
                "boundary_intervals": off.get("boundary_intervals") or [],
                "ambiguity_reason": off.get("ambiguity_reason"),
            }
        )
        valid_trees = [
            t
            for t in trees
            if t.get("verification_status") in ("accepted", "unresolved")
            and _collect_tree_fact_ids(t).issubset(active_fids)
        ]
        sanitized_trees = [_sanitize_tree_for_handoff(t, oid) for t in valid_trees]
        for t in sanitized_trees:
            logic_trees_out.append({"offer_id": oid, "tree": copy.deepcopy(t)})

        for status, bucket in (("accepted", off.get("accepted_facts") or []), ("unresolved", off.get("unresolved_facts") or [])):
            for f in bucket:
                spans = [
                    _sanitize_handoff_span(sp, f"{oid}/{f.get('fact_id')}")
                    for sp in (f.get("evidence") or [])
                ]
                fact_tree = _find_fact_logic_tree(sanitized_trees, f["fact_id"])
                eff_status = status
                unres_reason = f.get("unresolved_reason") if status == "unresolved" else None
                if fact_tree is not None and fact_tree.get("verification_status") == "unresolved" and eff_status != "unresolved":
                    raise ValueError(
                        f"Inconsistent verified artifact for {oid}/{f.get('fact_id')}: accepted fact references unresolved tree"
                    )
                if eff_status == "unresolved":
                    unresolved_count += 1
                    ver_level = "layer1_verified_structure_unresolved"
                else:
                    ver_level = "layer1_and_layer2_verified"
                facts_out.append(
                    {
                        "offer_id": oid,
                        "offer_type": otype,
                        "fact_id": f["fact_id"],
                        "fact_rev": fact_rev,
                        "verification_status": eff_status,
                        "extractor_version": extractor_version,
                        "schema_version": SCHEMA_VERSION,
                        "category": f["category"],
                        "statement": f["statement"],
                        "modality": f["modality"],
                        "polarity": f["polarity"],
                        "scope": {
                            "scope_type": f["scope"]["scope_type"],
                            "scope_label": f["scope"]["scope_label"],
                        },
                        "conditions_or_qualifiers": list(f.get("conditions_or_qualifiers") or []),
                        "alternatives": list(f.get("alternatives") or []),
                        "logic_tree": fact_tree,
                        "unresolved_reason": unres_reason,
                        "provenance": {
                            "original_id": orig_id,
                            "original_sha256": orig_sha,
                            "representation_id": representation_id,
                            "representation_sha256": orig_sha,
                            "representation_utf8_bytes": utf8_bytes,
                            "spans": spans,
                            "verification_level": ver_level,
                        },
                    }
                )

    return {
        "schema_version": SCHEMA_VERSION,
        "extractor_version": extractor_version,
        "input_id": orig_id,
        "offers": offers_out,
        "facts": facts_out,
        "logic_trees": logic_trees_out,
        "dropped_rejected_fact_count": dropped_rejected,
        "unresolved_fact_count": unresolved_count,
    }


def _main() -> int:
    parser = argparse.ArgumentParser(description="G-02 v2 deterministic gate CLI")
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_handoff = sub.add_parser("handoff", help="Export verified v2 JSON to G-03 handoff JSON")
    p_handoff.add_argument("--verified", type=Path, required=True)
    p_handoff.add_argument("--output", type=Path, required=True)
    p_handoff.add_argument("--extractor-version", default="g02-cand-c-v2.1")

    p_check = sub.add_parser("check-schema", help="Validate JSONL/JSON inputs against G-02 v2 schema")
    p_check.add_argument("--input", type=Path, required=True)
    p_check.add_argument("--schema-key", required=True)

    args = parser.parse_args()
    schemas = load_schemas()

    if args.cmd == "handoff":
        verified = json.loads(args.verified.read_text(encoding="utf-8"))
        try:
            handoff = export_g03_handoff(verified, extractor_version=args.extractor_version)
        except ValueError as exc:
            print(json.dumps({"ok": False, "error": str(exc)}, sort_keys=True))
            return 1
        errs = validate_schema(handoff, schemas["g03_handoff_v2_schema"])
        if errs:
            print(json.dumps({"ok": False, "error_count": len(errs), "errors": errs[:20]}, sort_keys=True))
            return 1
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(json.dumps(handoff, sort_keys=True, indent=2, ensure_ascii=False) + "\n", encoding="utf-8", newline="\n")
        print(json.dumps({
            "ok": True,
            "input_id": handoff["input_id"],
            "offers": len(handoff["offers"]),
            "facts": len(handoff["facts"]),
            "unresolved": handoff["unresolved_fact_count"],
            "dropped_rejected": handoff["dropped_rejected_fact_count"],
        }, sort_keys=True))
        return 0

    if args.cmd == "check-schema":
        data = json.loads(args.input.read_text(encoding="utf-8"))
        errs = validate_schema(data, schemas[args.schema_key])
        print(json.dumps({"ok": len(errs) == 0, "error_count": len(errs), "errors": errs[:20]}, sort_keys=True))
        return 0 if not errs else 1

    return 1


if __name__ == "__main__":
    raise SystemExit(_main())
