from __future__ import annotations

import json
import sys
import types
import unittest

# The publisher imports the private engine package. These unit tests exercise
# report assembly only, so stub those entry points without checking out secrets.
_engine = types.ModuleType("autoinvest")
_engine.__path__ = []
sys.modules.setdefault("autoinvest", _engine)
for _module_name, _function_name in (
    ("autoinvest.intraday_research", "analyze_intraday_history"),
    ("autoinvest.intraday_walk_forward", "analyze_intraday_walk_forward"),
    ("autoinvest.intraday_trade_audit", "analyze_intraday_trade_audit"),
):
    _module = types.ModuleType(_module_name)
    setattr(_module, _function_name, lambda *args, **kwargs: {})
    sys.modules.setdefault(_module_name, _module)

from publish_intraday_report import (
    attach_analysis_sections,
    attach_report_persistence_metadata,
    build_compact_report_index,
    build_minimal_report_index,
)


class CompactReportIndexTests(unittest.TestCase):
    def test_index_keeps_summary_and_points_to_complete_artifact(self):
        full_report = {
            "analysis_schema_version": 5,
            "input_rows": 224547,
            "symbols_analyzed": 22,
            "symbols": [{"symbol": "SPY", "bars": 1000, "gross_forward_return": {"mean_bps": 1.2}}],
            "walk_forward_validation": {
                "analysis_type": "expanding_window",
                "symbols": [{
                    "symbol": "SPY",
                    "status": "walk_forward_completed",
                    "fold_count": 3,
                    "out_of_sample_sessions": 30,
                    "fold_details": [{"large": "detail"}],
                }],
            },
            "trade_level_audit": {
                "analysis_type": "trade_level_audit",
                "symbols": [{
                    "symbol": "SPY",
                    "oos_sessions": 30,
                    "baseline_holding_period_trades": {"count": 33},
                    "matched_control_summary": {"matched_windows": 9},
                    "daily_net_sensitivity": {"one_bps": {"mean_bps": -2.0}},
                    "matched_windows_detail": [{"large": "detail"}],
                }],
            },
        }
        artifact = {
            "bucket": "autoinvest-intraday-private",
            "object_path": "analysis/2026-12-06/analysis-12345678-1234-1234-1234-123456789012.zip",
            "visibility": "private",
            "append_only": True,
            "report_json_sha256": "a" * 64,
        }

        index = build_compact_report_index(full_report, artifact)

        self.assertEqual(index["input_rows"], 224547)
        self.assertEqual(index["symbols"], full_report["symbols"])
        self.assertEqual(index["full_report_artifact"], artifact)
        self.assertEqual(index["walk_forward_validation"]["symbols"][0]["fold_count"], 3)
        self.assertNotIn("fold_details", index["walk_forward_validation"]["symbols"][0])
        self.assertEqual(index["trade_level_audit"]["symbols"][0]["matched_control_summary"], {"matched_windows": 9})
        self.assertNotIn("matched_windows_detail", index["trade_level_audit"]["symbols"][0])
        self.assertIn("matched_windows_detail", full_report["trade_level_audit"]["symbols"][0])
        self.assertLess(len(json.dumps(index, separators=(",", ":")).encode("utf-8")), 100 * 1024)

    def test_minimal_index_retains_per_symbol_core_metrics(self):
        report = {
            "input_rows": 100,
            "symbols": [{
                "symbol": "QQQ", "status": "historical_evidence_available",
                "bars": 100, "sessions": 5, "latest_close": 500.0,
                "gross_forward_return": {"mean_bps": -1.0},
                "very_large_detail": "x" * 10000,
            }],
            "walk_forward_validation": {
                "analysis_type": "expanding_window",
                "symbols": [{
                    "symbol": "QQQ", "status": "walk_forward_completed",
                    "fold_count": 2, "out_of_sample_sessions": 20,
                    "fold_detail": "x" * 10000,
                }],
            },
            "trade_level_audit": {
                "analysis_type": "trade_level_audit",
                "symbols": [{
                    "symbol": "QQQ", "oos_sessions": 20,
                    "baseline_holding_period_trades": {"count": 12},
                    "trade_ledger": "x" * 10000,
                }],
            },
        }
        artifact = {"object_path": "analysis/2026-12-06/analysis-12345678-1234-1234-1234-123456789012.zip"}
        index = build_minimal_report_index(report, artifact)
        self.assertEqual(index["symbols"][0]["latest_close"], 500.0)
        self.assertEqual(index["walk_forward_validation"]["symbols"][0]["fold_count"], 2)
        self.assertEqual(index["trade_level_audit"]["symbols"][0]["baseline_holding_period_trades"], {"count": 12})
        self.assertNotIn("very_large_detail", index["symbols"][0])
        self.assertEqual(index["index_compaction_level"], "minimal")

    def test_analysis_sections_are_attached_before_persistence(self):
        base = {"analysis_type": "historical_intraday_descriptive_research"}
        walk_forward = {"analysis_type": "historical_intraday_walk_forward_validation", "symbols": [{"symbol": "AMZN", "fold_count": 3}]}
        trade_audit = {"analysis_type": "historical_intraday_trade_level_audit", "symbols": [{"symbol": "AMZN", "oos_sessions": 30}]}

        enriched = attach_analysis_sections(base, walk_forward, trade_audit)

        self.assertNotIn("walk_forward_validation", base)
        self.assertIs(enriched["walk_forward_validation"], walk_forward)
        self.assertIs(enriched["trade_level_audit"], trade_audit)
        index = build_compact_report_index(enriched, {"object_path": "analysis/2026-12-06/analysis-12345678-1234-1234-1234-123456789012.zip"})
        self.assertEqual(index["walk_forward_validation"]["symbols"][0]["fold_count"], 3)
        self.assertEqual(index["trade_level_audit"]["symbols"][0]["oos_sessions"], 30)

    def test_proxy_required_provenance_and_safety_metadata_are_attached(self):
        source_path = "intraday/2026-12-06/research-12345678-1234-1234-1234-123456789012.zip"
        report = attach_report_persistence_metadata(
            {"analysis_type": "historical_intraday_descriptive_research"},
            source_path,
        )
        self.assertEqual(report["source_archive"]["object_path"], source_path)
        self.assertEqual(report["source_archive"]["visibility"], "private")
        self.assertTrue(report["source_archive"]["append_only"])
        self.assertEqual(report["research_safety"], {
            "data_only": True,
            "orders_submitted": False,
            "paper_account_modified": False,
            "capital_allocated": False,
        })

    def test_missing_optional_sections_are_supported(self):
        index = build_compact_report_index(
            {"analysis_schema_version": 5, "input_rows": 10},
            {"object_path": "analysis/2026-12-06/analysis-12345678-1234-1234-1234-123456789012.zip"},
        )
        self.assertEqual(index["input_rows"], 10)
        self.assertIn("full_report_artifact", index)


if __name__ == "__main__":
    unittest.main()
