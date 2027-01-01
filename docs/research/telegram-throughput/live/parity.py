"""Offline comparison. Emit counts only, never the inputs or mismatch values."""
import hashlib
import re
import unicodedata


def require(ok):
    if not ok:
        raise ValueError("parity not established")


def number(n):
    require(type(n) is int and n >= 0)
    return n


def normalize(text):
    return unicodedata.normalize("NFC", text.replace("\r\n", "\n"))


def entities(text, items):
    positions = {0}
    pos = 0
    for c in text:
        pos += 1 + (ord(c) > 0xffff)
        positions.add(pos)
    result = []
    for kind, offset, length in items:
        require(re.fullmatch("[A-Za-z][A-Za-z0-9]*", kind))
        require(number(length) > 0 and number(offset) in positions and offset + length in positions)
        result.append((kind.lower(), offset, length))
    return result


def grammers(items):
    for item in items or []:
        ((kind, data),) = item.items()
        yield kind, data["offset"], data["length"]


def gotd(types, items):
    require(isinstance(types, list))
    for kind, item in zip(types, items or [], strict=True):
        require(kind.startswith("messageEntity"))
        yield kind[len("messageEntity"):], item["Offset"], item["Length"]


def eligible(media):
    """Mirror telegram/domain/load::allowed and the resolver's document_metadata."""
    doc = media.get("Document")
    if not doc or any(media.get(flag) for flag in ("Voice", "Video", "Round")):
        return False
    if number(doc["Size"]) > 20_000_000:
        return False
    attrs = doc["Attributes"]
    if any(attr and set(attr) != {"FileName"} for attr in attrs):
        return False
    name = next((a["FileName"] for a in attrs if "FileName" in a), "")
    if "." not in name or name.rsplit(".", 1)[1].lower() not in {
        "pdf", "doc", "docx", "xls", "xlsx", "txt", "rtf", "csv", "md"
    }:
        return False
    mime = doc["MimeType"].split(";", 1)[0].strip().lower()
    if mime.startswith(("image/", "audio/", "video/")) or mime in {
        "application/zip", "application/x-zip-compressed", "application/x-rar-compressed",
        "application/vnd.rar", "application/x-7z-compressed", "application/gzip",
        "application/x-tar", "application/vnd.ms-powerpoint",
        "application/vnd.openxmlformats-officedocument.presentationml.presentation",
    }:
        return False
    # gotd JSON can map distinct TL attributes to {}. Never guess their type.
    require(all(attrs))
    return True


def select_documents(export):
    """Build the local input for the file phase without copying raw bodies."""
    channel = number(export["id"])
    require(channel > 0 and export["messages"])
    seen = set()
    selected = []
    for msg in export["messages"]:
        raw = msg["raw"]
        key = number(msg["id"])
        require(key > 0 and key not in seen and key == raw["ID"])
        require(msg["type"] == "message" and raw["PeerID"]["ChannelID"] == channel)
        seen.add(key)
        if eligible(raw["Media"] or {}):
            require(msg["file"])
            selected.append({k: msg[k] for k in ("id", "type", "file")})
    return {"id": channel, "messages": selected}


def compare(tdl, rows, folder, *, expected_files=None, upper=None):
    try:
        return _compare(tdl, rows, folder, expected_files, upper)
    except (AttributeError, LookupError, TypeError, ValueError, OSError):
        raise ValueError("parity not established") from None


def _compare(tdl, rows, folder, expected_files, upper):
    channel = number(tdl["id"])
    require(channel > 0 and tdl["messages"])
    stored = {}
    for row in rows:
        key = int(row["id"])
        require(key > 0 and key not in stored and str(row["source"]) == str(channel))
        stored[key] = row
    files = {}
    for path in folder.iterdir():
        require(path.is_file() and not path.is_symlink())
        key, sep, _ = path.name.partition("_")
        require(sep and key.isdecimal() and int(key) not in files)
        files[int(key)] = path

    if expected_files is not None:
        require(set(files) == expected_files)
    if upper is not None:
        require(number(upper) >= max(stored))

    counts = dict(messages=0, entities=0, files=0, bytes=0)
    for msg in tdl["messages"]:
        key = number(msg["id"])
        row = stored.pop(key)
        require(msg["type"] == "message" and row["body"]["format_version"] == 1)
        left = msg["raw"]
        right = row["body"]["message"]["Message"]
        require(left["ID"] == key == right["id"])
        require(left["PeerID"]["ChannelID"] == channel == right["peer_id"]["Channel"]["channel_id"])
        require(number(left["Date"]) == right["date"])
        require(normalize(left["Message"]) == normalize(right["message"]))
        spans = entities(left["Message"], gotd(msg["entity_types"], left["Entities"]))
        require(spans == entities(right["message"], grammers(right["entities"])))
        counts["messages"] += 1
        counts["entities"] += len(spans)

        doc = (left["Media"] or {}).get("Document")
        media = (right["media"] or {}).get("Document")
        require(bool(doc) == bool(media))
        if doc:
            other = media["document"]["Document"]
            require(doc["ID"] == other["id"] and number(doc["Size"]) == other["size"])
        if row["attachments"]:
            (attachment,) = row["attachments"]
            path = files.pop(key)
            require(doc and doc["Size"] == attachment["size"] == path.stat().st_size)
            with path.open("rb") as stream:
                digest = hashlib.file_digest(stream, "sha256").hexdigest()
            require(digest == attachment["sha256"] == attachment["get_sha256"])
            counts["files"] += 1
            counts["bytes"] += doc["Size"]
    require(not files and not stored)
    return counts


def timing(metrics, history_ns, files_ns):
    """RPC work can overlap. Wall clocks are distinct from sums of RPC times."""
    return {
        "jh_history_rpc_ns": number(metrics["messages.getHistory"]["ns"]),
        "jh_file_rpc_ns": number(metrics["upload.getFile"]["ns"]),
        "jh_durable_ns": number(metrics["elapsed_us"]) * 1000,
        "tdl_history_ns": number(history_ns),
        "tdl_files_ns": number(files_ns),
        "tdl_total_ns": history_ns + files_ns,
    }


def rates(baseline, verified, skip, enabled, history_ns, files_ns):
    """Only after comparing each completed run to the same frozen export."""
    n = number(verified["messages"])
    require(n > 0 and n == baseline["messages"])
    require(verified["entities"] == baseline["entities"])
    require(baseline["files"] == baseline["bytes"] == 0 and verified["files"] > 0)
    require(skip["upload.getFile"]["count"] == 0)
    history = number(skip["elapsed_us"]) * 1000
    full = timing(enabled, history_ns, files_ns)
    total = full["jh_durable_ns"]
    require(min(history, total, history_ns, files_ns) > 0)
    return {
        "tdl_history_per_s": n * 1e9 / history_ns,
        "tdl_total_per_s": n * 1e9 / full["tdl_total_ns"],
        "jh_history_per_s": n * 1e9 / history,
        "jh_total_per_s": n * 1e9 / total,
        # This difference includes network and storage variance between runs.
        "jh_increment_s": (total - history) / 1e9,
        "jh_history_calls_per_1000": number(enabled["messages.getHistory"]["count"]) * 1000 / n,
        "jh_file_calls_per_1000": number(enabled["upload.getFile"]["count"]) * 1000 / n,
    }


def trace(rows, wall_ns):
    """Aggregate only completed traces. Check each server pause across methods."""
    require(rows and number(wall_ns) > 0)
    result = {"wall_ns": wall_ns, "wait_ns": 0, "wait_count": 0}
    groups = {}
    deadline = 0
    for row in sorted(rows, key=lambda item: item["started_ns"]):
        start = number(row["started_ns"])
        require(start >= deadline)
        ns = number(row["ns"])
        method = row["method"]
        require(method in ("history", "channel", "name", "file", "other"))
        groups.setdefault(method, []).append(ns)
        if row.get("blocked"):
            wait = number(row["wait_ns"])
            require(wait > 0 and row["error"] is True)
            deadline = start + ns + wait
            result["wait_ns"] += wait
            result["wait_count"] += 1
        else:
            require(row["error"] is False)
            deadline = 0
    require(not deadline)
    for method, samples in groups.items():
        samples.sort()
        count = len(samples)
        result[method] = dict(count=count, rpc_ns=sum(samples),
                              p50_ns=samples[(count - 1) // 2],
                              p95_ns=samples[(count * 95 - 1) // 100])
    return result


def admit(source, manifest, report):
    """A source binding can survive failed resolution. Require a positive report."""
    try:
        require(source["version"] and source["version"] == manifest["version"] == report["version"])
        require(all(d["schema_version"] == 1 for d in (source, manifest, report)))
        require(report["summary"] == dict(total_inputs=1, resolved_inputs=1, unique_channels=1,
                                          alias_inputs=0, unresolved_inputs=0))
        require(report["unresolved"] == [])
        (original,) = source["entries"]
        (entry,) = manifest["entries"]
        (outcome,) = report["entries"]
        (channel,) = report["channels"]
        expected = number(original["expected_channel_id"])
        require(expected > 0 and entry["platform"] == "telegram" and entry["source"] == str(expected))
        require(outcome["status"] == "resolved" and "reason" not in outcome)
        require(channel["channel_id"] == outcome["channel_id"] == expected)
        require(original["address"] == entry["address"] == outcome["original_address"])
    except (TypeError, KeyError, ValueError):
        raise ValueError("source not approved by resolver") from None


def main():
    import argparse
    import json
    import sys
    from pathlib import Path

    parser = argparse.ArgumentParser(description=__doc__)
    if len(sys.argv) > 1 and sys.argv[1] == "select":
        parser.add_argument("command")
        parser.add_argument("export", type=Path)
        parser.add_argument("selection", type=Path)
        args = parser.parse_args()
        try:
            selected = select_documents(json.loads(args.export.read_bytes()))
            with args.selection.open("x", encoding="utf-8") as handle:
                json.dump(selected, handle)
        except (OSError, KeyError, TypeError, AttributeError, ValueError):
            parser.exit(1, "cannot create document selection\n")
        print(json.dumps({"files": len(selected["messages"])}))
        return
    if len(sys.argv) > 1 and sys.argv[1] == "admit":
        parser.add_argument("command")
        for name in ("source", "manifest", "report"):
            parser.add_argument(name, type=Path)
        args = parser.parse_args()
        try:
            admit(*(json.loads(path.read_bytes()) for path in (args.source, args.manifest, args.report)))
        except (OSError, ValueError):
            parser.exit(1, "source not approved by resolver\n")
        print("resolved")
        return
    for name in ("export", "originals", "files", "selection", "upper"):
        parser.add_argument(name, type=Path)
    args = parser.parse_args()
    try:
        data = json.loads(args.export.read_bytes())
        selected = json.loads(args.selection.read_bytes())
        require(select_documents(data) == selected)
        keys = [number(m["id"]) for m in selected["messages"]]
        require(len(set(keys)) == len(keys))
        with args.originals.open(encoding="utf-8") as rows:
            result = compare(data, map(json.loads, rows), args.files,
                             expected_files=set(keys), upper=int(args.upper.read_text()))
    except (OSError, KeyError, TypeError, AttributeError, ValueError):
        parser.exit(1, "parity not established\n")
    print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    main()
