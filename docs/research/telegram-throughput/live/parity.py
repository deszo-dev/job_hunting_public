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
        require(data["id"] == selected["id"])
        keys = [number(m["id"]) for m in selected["messages"]]
        require(len(set(keys)) == len(keys))
        with args.originals.open(encoding="utf-8") as rows:
            result = compare(data, map(json.loads, rows), args.files,
                             expected_files=set(keys), upper=int(args.upper.read_text()))
    except (OSError, KeyError, TypeError, ValueError):
        parser.exit(1, "parity not established\n")
    print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    main()
