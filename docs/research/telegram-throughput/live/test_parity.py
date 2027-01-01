import copy
import tempfile
import unittest
from pathlib import Path
from hashlib import sha256

import parity


class PairTest(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.root = Path(folder.name)
        self.path = self.root / "2_sample.md"
        self.path.write_bytes(b"abc")
        self.tdl = {"id": 7, "messages": [{
            "id": 2, "type": "message", "file": "sample.md",
            "entity_types": ["messageEntityBold"],
            "raw": {"ID": 2, "PeerID": {"ChannelID": 7}, "Message": "😄a\r\n",
                    "Date": 5, "Entities": [{"Offset": 2, "Length": 1}],
                    "Media": {"Document": {"ID": 22, "Size": 3}}}
        }]}
        digest = sha256(b"abc").hexdigest()
        self.rows = [{
            "source": "7", "id": "2", "body": {"format_version": 1, "message": {
                "Message": {"id": 2, "peer_id": {"Channel": {"channel_id": 7}},
                            "message": "😄a\n", "date": 5,
                            "entities": [{"Bold": {"offset": 2, "length": 1}}],
                            "media": {"Document": {"document": {"Document": {"id": 22, "size": 3}}}}}
            }},
            "attachments": [{"size": 3, "sha256": digest, "get_sha256": digest}]
        }]

    def check(self):
        return parity.compare(self.tdl, self.rows, self.root)

    def test_exact_and_newline_normalization(self):
        self.assertEqual(self.check(), {"messages": 1, "entities": 1, "files": 1, "bytes": 3})

    def test_entity_type_and_utf16(self):
        msg = self.tdl["messages"][0]
        for types in [[], ["messageEntityItalic"], None]:
            msg["entity_types"] = types
            with self.assertRaises(ValueError):
                self.check()
        msg["entity_types"] = ["messageEntityBold"]
        for offset in (0, 1, 3):
            msg["raw"]["Entities"][0]["Offset"] = offset
            with self.assertRaises(ValueError):
                self.check()

    def test_wrong_raw_or_missing_key(self):
        raw = self.tdl["messages"][0]["raw"]
        for key, value in [("Message", "😄a "), ("ID", 3), ("Date", 6), ("PeerID", {"ChannelID": 8}),
                           ("Media", {"Document": {"ID": 22, "Size": 4}})]:
            bad = copy.deepcopy(self.tdl)
            bad["messages"][0]["raw"][key] = value
            with self.assertRaises(ValueError):
                parity.compare(bad, self.rows, self.root)
        with self.assertRaises(ValueError):
            parity.compare(self.tdl, self.rows * 2, self.root)
        with self.assertRaises(ValueError):
            parity.compare(self.tdl, [], self.root)
        raw.pop("Entities")
        with self.assertRaises(ValueError):
            self.check()

    def test_each_byte_source_must_match(self):
        self.path.write_bytes(b"abd")
        with self.assertRaises(ValueError):
            self.check()
        self.path.write_bytes(b"abc")
        self.rows[0]["attachments"][0]["get_sha256"] = "0" * 64
        with self.assertRaises(ValueError):
            self.check()

    def test_timer_includes_all_phases(self):
        m = {"elapsed_us": 3000, "messages.getHistory": {"count": 1, "ns": 800},
             "upload.getFile": {"count": 2, "ns": 900}}
        result = parity.timing(m, 500, 600)
        self.assertEqual(result["jh_durable_ns"], 3_000_000)
        self.assertEqual(result["tdl_total_ns"], 1100)
        self.assertEqual(result["jh_file_rpc_ns"], 900)
        self.assertEqual(result["jh_history_rpc_ns"], 800)

    def test_require_exact_selected_files_and_bound(self):
        with self.assertRaises(ValueError):
            parity.compare(self.tdl, self.rows, self.root, expected_files=set(), upper=2)
        with self.assertRaises(ValueError):
            parity.compare(self.tdl, self.rows, self.root, expected_files={2}, upper=1)
        self.rows[0]["attachments"] = []
        self.path.unlink()
        with self.assertRaises(ValueError):
            parity.compare(self.tdl, self.rows, self.root, expected_files={2}, upper=2)

    def test_raw_without_entities_and_extra_file(self):
        left = self.tdl["messages"][0]
        left["entity_types"] = []
        left["raw"]["Entities"] = None
        self.rows[0]["body"]["message"]["Message"]["entities"] = None
        self.assertEqual(self.check()["entities"], 0)
        (self.root / "2_duplicate").write_bytes(b"abc")
        with self.assertRaises(ValueError):
            self.check()

    def test_date_and_peer_on_storage_side(self):
        self.rows[0]["body"]["message"]["Message"]["date"] = 100
        with self.assertRaises(ValueError):
            self.check()
        self.rows[0]["body"]["message"]["Message"]["date"] = 5
        self.rows[0]["source"] = "8"
        with self.assertRaises(ValueError):
            self.check()


    def test_trace_distinguishes_rpc_wall_and_flood(self):
        rows = [
            {"method": "history", "ns": 100, "started_ns": 10, "error": True,
             "blocked": True, "wait_ns": 1000},
            {"method": "history", "ns": 201, "started_ns": 1110, "error": False}
        ]
        summary = parity.trace(rows, 1500)
        self.assertEqual(summary["history"]["rpc_ns"], 301)
        self.assertEqual(summary["history"]["count"], 2)
        self.assertEqual(summary["history"]["p95_ns"], 201)
        self.assertEqual(summary["wait_ns"], 1000)
        for bad in (rows[:1], [rows[0], {**rows[1], "started_ns": 1109}],
                    [{**rows[0], "wait_ns": 0}, rows[1]], [{**rows[1], "error": True}]):
            with self.assertRaises(ValueError):
                parity.trace(bad, 1500)


    def test_manifest_binding_is_not_proof_of_resolution(self):
        source = {"schema_version": 1, "version": "v1", "entries": [
            {"address": "@Synthetic", "expected_channel_id": 7}]}
        manifest = {"schema_version": 1, "version": "v1", "entries": [
            {"address": "@Synthetic", "platform": "telegram", "source": "7"}]}
        report = {"schema_version": 1, "version": "v1", "unresolved": [],
                  "summary": {"total_inputs": 1, "resolved_inputs": 1, "unique_channels": 1,
                              "unresolved_inputs": 0, "alias_inputs": 0},
                  "channels": [{"channel_id": 7}],
                  "entries": [{"status": "resolved", "original_address": "@Synthetic",
                               "channel_id": 7}]}
        parity.admit(source, manifest, report)
        report["entries"][0].update(status="unresolved", bound_channel_id=7,
                                    reason="not_broadcast_channel")
        del report["entries"][0]["channel_id"]
        with self.assertRaises(ValueError):
            parity.admit(source, manifest, report)
        report["summary"].update(resolved_inputs=0, unique_channels=0, unresolved_inputs=1)
        with self.assertRaises(ValueError):
            parity.admit(source, manifest, report)

    def test_choose_documents_like_loader(self):
        raw = self.tdl["messages"][0]["raw"]
        media = raw["Media"]
        doc = media["Document"]
        doc.update(MimeType="Text/Markdown; charset=utf-8", Attributes=[{"FileName": "doc.MD"}])
        selected = parity.select_documents(self.tdl)
        self.assertEqual(selected, {"id": 7, "messages": [
            {"id": 2, "type": "message", "file": "sample.md"}]})
        for key, value in (("Size", 20_000_001), ("Attributes", [{"FileName": "photo.png"}]),
                           ("MimeType", "video/mp4"), ("MimeType", "application/zip"),
                           ("Attributes", [{"FileName": "audio.txt"}, {"Duration": 4}])):
            original = doc[key]
            doc[key] = value
            self.assertEqual(parity.select_documents(self.tdl)["messages"], [])
            doc[key] = original
        media["Voice"] = True
        self.assertEqual(parity.select_documents(self.tdl)["messages"], [])
        media["Voice"] = False
        doc["Attributes"].append({})
        with self.assertRaises(ValueError):
            parity.select_documents(self.tdl)

    def test_require_export_identity_and_no_implicit_skip(self):
        self.tdl["messages"][0]["raw"]["PeerID"]["ChannelID"] = 9
        with self.assertRaises(ValueError):
            parity.select_documents(self.tdl)

    def test_wall_rates_use_identical_coverage_and_complete_runs(self):
        verified = {"messages": 1000, "entities": 1, "files": 2, "bytes": 9}
        baseline = {"messages": 1000, "entities": 1, "files": 0, "bytes": 0}
        left = {"elapsed_us": 30_000_000, "messages.getHistory": {"count": 11, "ns": 600},
                "upload.getFile": {"count": 0, "ns": 0}}
        right = {**left, "elapsed_us": 42_000_000, "upload.getFile": {"count": 3, "ns": 600}}
        result = parity.rates(baseline, verified, left, right, 10_000_000_000, 6_000_000_000)
        self.assertEqual(result["tdl_total_per_s"], 62.5)
        self.assertAlmostEqual(result["jh_total_per_s"], 1000 / 42)
        self.assertEqual(result["jh_increment_s"], 12)
        self.assertEqual(result["jh_history_calls_per_1000"], 11)
        self.assertEqual(result["jh_file_calls_per_1000"], 3)
        for bad in (dict(baseline, messages=999), dict(baseline, files=1), dict(baseline, entities=0)):
            with self.assertRaises(ValueError):
                parity.rates(bad, verified, left, right, 10_000_000_000, 6_000_000_000)

    def test_cli_select_is_exclusive_and_matches_real_file_phase_schema(self):
        import json
        import subprocess
        import sys

        export = self.root / "export.json"
        selection = self.root / "selected.json"
        doc = self.tdl["messages"][0]["raw"]["Media"]["Document"]
        doc.update(MimeType="text/markdown", Attributes=[{"FileName": "doc.md"}])
        export.write_text(json.dumps(self.tdl), encoding="utf8")
        command = [sys.executable, "-B", parity.__file__, "select", export, selection]
        result = subprocess.run(command, capture_output=True)
        self.assertEqual(result.returncode, 0)
        self.assertEqual(json.loads(result.stdout), {"files": 1})
        self.assertEqual(json.loads(selection.read_bytes()), parity.select_documents(self.tdl))
        self.assertNotEqual(subprocess.run(command, capture_output=True).returncode, 0)
