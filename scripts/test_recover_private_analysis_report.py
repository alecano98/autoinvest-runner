import hashlib
import io
import json
import unittest
import zipfile

from recover_private_analysis_report import build_summary_archive, load_report, validate_reference


REPORT_ID = "1c4f14ff-1674-42a8-9388-50d2c99ec28b"
OBJECT_PATH = "analysis/2026-12-06/analysis-1c4f14ff-1674-42a8-9388-50d2c99ec28b.zip"


class PrivateReportRecoveryTests(unittest.TestCase):
    def test_accepts_matching_canonical_reference(self):
        validate_reference(REPORT_ID, OBJECT_PATH)

    def test_accepts_distinct_report_and_archive_uuids(self):
        validate_reference(REPORT_ID, "analysis/2026-12-06/analysis-aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa.zip")

    def test_rejects_invalid_report_uuid(self):
        with self.assertRaises(SystemExit):
            validate_reference("not-a-uuid", OBJECT_PATH)

    def test_rejects_noncanonical_path(self):
        with self.assertRaises(SystemExit):
            validate_reference(REPORT_ID, "../analysis.zip")

    def test_verifies_zip_manifest_and_json_hash(self):
        raw = json.dumps({"research_safety": {"data_only": True}}).encode()
        manifest = {
            "artifact_type": "autoinvest_intraday_full_research_report",
            "report_json_bytes": len(raw),
            "report_json_sha256": hashlib.sha256(raw).hexdigest(),
        }
        buffer = io.BytesIO()
        with zipfile.ZipFile(buffer, "w", compression=zipfile.ZIP_DEFLATED) as archive:
            archive.writestr("manifest.json", json.dumps(manifest))
            archive.writestr("intraday_research_report.json", raw)
        report, loaded_manifest = load_report(buffer.getvalue())
        self.assertTrue(report["research_safety"]["data_only"])
        self.assertEqual(loaded_manifest["report_json_sha256"], manifest["report_json_sha256"])

    def test_builds_private_summary_zip_with_integrity_manifest(self):
        payload, digest = build_summary_archive({"walk_forward": {"symbol_count": 22}}, REPORT_ID)
        with zipfile.ZipFile(io.BytesIO(payload)) as archive:
            self.assertEqual(set(archive.namelist()), {"analysis_summary.json", "manifest.json"})
            raw = archive.read("analysis_summary.json")
            manifest = json.loads(archive.read("manifest.json"))
        self.assertEqual(hashlib.sha256(raw).hexdigest(), digest)
        self.assertEqual(manifest["artifact_type"], "autoinvest_private_analysis_summary")
        self.assertEqual(manifest["source_report_id"], REPORT_ID)

    def test_rejects_unexpected_zip_member(self):
        raw = json.dumps({}).encode()
        manifest = {
            "artifact_type": "autoinvest_intraday_full_research_report",
            "report_json_bytes": len(raw),
            "report_json_sha256": hashlib.sha256(raw).hexdigest(),
        }
        buffer = io.BytesIO()
        with zipfile.ZipFile(buffer, "w", compression=zipfile.ZIP_DEFLATED) as archive:
            archive.writestr("manifest.json", json.dumps(manifest))
            archive.writestr("intraday_research_report.json", raw)
            archive.writestr("extra.txt", "no")
        with self.assertRaises(SystemExit):
            load_report(buffer.getvalue())


if __name__ == "__main__":
    unittest.main()
