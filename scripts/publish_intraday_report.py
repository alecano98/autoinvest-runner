from __future__ import annotations

import io
import json
import os
import hashlib
import re
from urllib.parse import urlparse
from urllib.request import Request, urlopen
from urllib.error import HTTPError, URLError
import zipfile

import pandas as pd

from autoinvest.intraday_research import analyze_intraday_history
from autoinvest.intraday_walk_forward import analyze_intraday_walk_forward
from autoinvest.intraday_trade_audit import analyze_intraday_trade_audit

PROXY_URL = "https://qfdivgdhtkrjmyprbbmz.supabase.co/functions/v1/autoinvest-historical-data-proxy"
BUCKET = "autoinvest-intraday-private"
MAX_ARCHIVE_BYTES = 45 * 1024 * 1024
MAX_REPORT_BYTES = 100 * 1024
ANALYSIS_ARTIFACT_PREFIX = "analysis/"


def post_json(token: str, action: str, payload: dict) -> dict:
    request = Request(
        PROXY_URL,
        data=json.dumps(payload, separators=(",", ":")).encode("utf-8"),
        headers={
            "Authorization": f"Bearer {token}",
            "Content-Type": "application/json",
            "Accept": "application/json",
            "X-AutoInvest-Action": action,
        },
        method="POST",
    )
    try:
        with urlopen(request, timeout=45) as response:
            result = json.loads(response.read().decode("utf-8"))
    except HTTPError as exc:
        raise RuntimeError(f"Private research proxy returned HTTP {exc.code} for {action}.") from None
    except (URLError, TimeoutError, json.JSONDecodeError):
        raise RuntimeError(f"Private research proxy transport failed for {action}.") from None
    if not isinstance(result, dict):
        raise RuntimeError("Private research proxy returned an invalid response.")
    return result


def download_archive(url: str) -> bytes:
    parsed = urlparse(url)
    expected_host = urlparse(PROXY_URL).netloc
    expected_prefix = "/storage/v1/object/sign/autoinvest-intraday-private/"
    if parsed.scheme != "https" or parsed.netloc != expected_host or not parsed.path.startswith(expected_prefix):
        raise RuntimeError("Proxy returned a signed URL outside the expected private storage path.")
    if not parsed.query or parsed.fragment:
        raise RuntimeError("Proxy returned an invalid signed URL.")
    try:
        with urlopen(Request(url, headers={"Accept": "application/zip"}), timeout=120) as response:
            if response.status != 200:
                raise RuntimeError("Private archive download did not return HTTP 200.")
            payload = response.read(MAX_ARCHIVE_BYTES + 1)
    except (HTTPError, URLError, TimeoutError):
        raise RuntimeError("Private archive download failed.") from None
    if not payload or len(payload) > MAX_ARCHIVE_BYTES:
        raise RuntimeError("Private archive is empty or exceeds the configured size limit.")
    return payload



def upload_full_report_artifact(token: str, report_bytes: bytes, source_archive_path: str) -> dict:
    if not report_bytes or len(report_bytes) > MAX_ARCHIVE_BYTES:
        raise RuntimeError("Full research report is empty or exceeds the private archive limit.")
    report_sha256 = hashlib.sha256(report_bytes).hexdigest()
    manifest = {
        "artifact_type": "autoinvest_intraday_full_research_report",
        "artifact_schema_version": 1,
        "analysis_schema_version": 5,
        "source_archive_path": source_archive_path,
        "report_json_bytes": len(report_bytes),
        "report_json_sha256": report_sha256,
    }
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w", compression=zipfile.ZIP_DEFLATED, compresslevel=6) as archive:
        archive.writestr("intraday_research_report.json", report_bytes)
        archive.writestr(
            "manifest.json",
            json.dumps(manifest, allow_nan=False, separators=(",", ":")).encode("utf-8"),
        )
    archive_bytes = buffer.getvalue()
    if not archive_bytes or len(archive_bytes) > MAX_ARCHIVE_BYTES:
        raise RuntimeError("Compressed full research report exceeds the private archive limit.")

    signed = post_json(token, "archive-sign", {
        "size": len(archive_bytes),
        "kind": "analysis",
    })
    object_path = signed.get("object_path")
    upload_url = signed.get("upload_url")
    if (
        signed.get("bucket") != BUCKET
        or signed.get("visibility") != "private"
        or signed.get("append_only") is not True
        or not isinstance(object_path, str)
        or not re.fullmatch(
            r"analysis/[0-9]{4}-[0-9]{2}-[0-9]{2}/analysis-[0-9a-f-]{36}[.]zip",
            object_path,
        )
        or not isinstance(upload_url, str)
    ):
        raise RuntimeError("Proxy did not authorize a private append-only analysis artifact.")

    parsed = urlparse(upload_url)
    expected_host = urlparse(PROXY_URL).netloc
    expected_prefix = "/storage/v1/object/upload/sign/autoinvest-intraday-private/analysis/"
    if (
        parsed.scheme != "https"
        or parsed.netloc != expected_host
        or not parsed.path.startswith(expected_prefix)
        or not parsed.query
        or parsed.fragment
    ):
        raise RuntimeError("Proxy returned a signed upload URL outside the private analysis path.")
    request = Request(
        upload_url,
        data=archive_bytes,
        headers={"Content-Type": "application/zip", "x-upsert": "false"},
        method="PUT",
    )
    try:
        with urlopen(request, timeout=180) as response:
            if response.status not in (200, 201):
                raise RuntimeError("Private full-report artifact upload did not succeed.")
    except (HTTPError, URLError, TimeoutError):
        raise RuntimeError("Private full-report artifact upload failed.") from None

    return {
        "bucket": BUCKET,
        "object_path": object_path,
        "visibility": "private",
        "append_only": True,
        "archive_bytes": len(archive_bytes),
        "report_json_bytes": len(report_bytes),
        "report_json_sha256": report_sha256,
        "format": "zip containing JSON and manifest",
    }


def _pick_fields(value: dict, fields: tuple[str, ...]) -> dict:
    return {key: value[key] for key in fields if key in value}


def attach_analysis_sections(report: dict, walk_forward: dict, trade_audit: dict) -> dict:
    """Include separately computed validation sections in the persisted full report."""
    enriched = dict(report)
    enriched["walk_forward_validation"] = walk_forward
    enriched["trade_level_audit"] = trade_audit
    return enriched


def attach_report_persistence_metadata(report: dict, source_archive_path: str) -> dict:
    """Add the provenance and data-only assertions required by the private proxy."""
    enriched = dict(report)
    enriched["source_archive"] = {
        "bucket": BUCKET,
        "object_path": source_archive_path,
        "visibility": "private",
        "append_only": True,
    }
    enriched["research_safety"] = {
        "data_only": True,
        "orders_submitted": False,
        "paper_account_modified": False,
        "capital_allocated": False,
    }
    return enriched


def build_compact_report_index(report: dict, artifact: dict) -> dict:
    """Keep dashboard/report summaries in Postgres; preserve every detail in Storage."""
    index = dict(report)
    walk_forward = report.get("walk_forward_validation", {})
    if isinstance(walk_forward, dict):
        walk_fields = (
            "symbol", "status", "fold_count", "out_of_sample_sessions",
            "aggregate_cost_sensitivity", "session_cluster_bootstrap",
            "out_of_sample_daily_gross_strategy", "buy_and_hold_session_baseline",
            "time_exposure_matched_buy_and_hold_proxy",
        )
        index["walk_forward_validation"] = {
            key: value for key, value in walk_forward.items() if key != "symbols"
        }
        index["walk_forward_validation"]["symbols"] = [
            _pick_fields(item, walk_fields)
            for item in walk_forward.get("symbols", [])
            if isinstance(item, dict)
        ]

    trade_audit = report.get("trade_level_audit", {})
    if isinstance(trade_audit, dict):
        audit_fields = (
            "symbol", "oos_sessions", "baseline_holding_period_trades",
            "matched_control_summary", "daily_net_sensitivity",
        )
        index["trade_level_audit"] = {
            key: value for key, value in trade_audit.items() if key != "symbols"
        }
        index["trade_level_audit"]["symbols"] = [
            _pick_fields(item, audit_fields)
            for item in trade_audit.get("symbols", [])
            if isinstance(item, dict)
        ]

    index["analysis_schema_version"] = 5
    index["full_report_artifact"] = artifact
    index["persistence"] = "private_append_only_storage_full_report_plus_compact_database_index"
    index["persistence_detail_policy"] = {
        "full_report_persisted": True,
        "full_report_format": "private_zip_json",
        "database_index_persisted": True,
        "source_archive_preserved": True,
        "report_details_removed_from_index_only": True,
        "note": "The complete report, including all trade and matched-control details, is stored in the linked private artifact.",
    }
    return index


def build_minimal_report_index(report: dict, artifact: dict) -> dict:
    """Last-resort compact index; all omitted detail remains in the full artifact."""
    index = {
        key: value for key, value in report.items()
        if key not in {"symbols", "walk_forward_validation", "trade_level_audit"}
    }
    symbol_fields = (
        "symbol", "status", "bars", "sessions", "first_bar_utc", "last_bar_utc",
        "latest_close", "period_close_to_close_return_pct",
        "daily_realized_volatility_annualized", "maximum_session_close_drawdown_pct",
        "completed_signal_samples", "current_breakout_signal",
        "volatility_regime_heuristic", "gross_forward_return",
    )
    index["symbols"] = [
        _pick_fields(item, symbol_fields)
        for item in report.get("symbols", [])
        if isinstance(item, dict)
    ]
    walk_forward = report.get("walk_forward_validation", {})
    if isinstance(walk_forward, dict):
        index["walk_forward_validation"] = {
            "analysis_type": walk_forward.get("analysis_type"),
            "symbols": [
                _pick_fields(item, ("symbol", "status", "fold_count", "out_of_sample_sessions"))
                for item in walk_forward.get("symbols", [])
                if isinstance(item, dict)
            ],
        }
    trade_audit = report.get("trade_level_audit", {})
    if isinstance(trade_audit, dict):
        index["trade_level_audit"] = {
            "analysis_type": trade_audit.get("analysis_type"),
            "symbols": [
                _pick_fields(item, ("symbol", "oos_sessions", "baseline_holding_period_trades"))
                for item in trade_audit.get("symbols", [])
                if isinstance(item, dict)
            ],
        }
    index["analysis_schema_version"] = 5
    index["full_report_artifact"] = artifact
    index["persistence"] = "private_append_only_storage_full_report_plus_compact_database_index"
    index["index_compaction_level"] = "minimal"
    index["persistence_detail_policy"] = {
        "full_report_persisted": True,
        "database_index_persisted": True,
        "report_details_removed_from_index_only": True,
        "note": "The linked private artifact contains the complete report and all detailed diagnostics.",
    }
    return index

def main() -> None:
    token = os.environ.get("AUTOINVEST_OIDC_TOKEN", "").strip()
    if not token:
        raise SystemExit("Missing short-lived GitHub OIDC token.")

    signed = post_json(token, "archive-read-sign", {})
    if signed.get("bucket") != BUCKET or signed.get("visibility") != "private":
        raise SystemExit("Proxy did not confirm the expected private research bucket.")
    object_path = signed.get("object_path")
    if not isinstance(object_path, str) or not object_path.startswith("intraday/"):
        raise SystemExit("Proxy returned an unexpected source archive path.")
    payload = download_archive(signed.get("download_url", ""))

    try:
        with zipfile.ZipFile(io.BytesIO(payload)) as archive:
            names = set(archive.namelist())
            if not {"intraday_bars.csv", "intraday_metadata.json"}.issubset(names):
                raise RuntimeError("Research archive is missing required files.")
            metadata = json.loads(archive.read("intraday_metadata.json"))
            if (
                not isinstance(metadata, dict)
                or metadata.get("complete") is not True
                or metadata.get("data_only_no_orders") is not True
                or metadata.get("feed") != "SIP"
                or metadata.get("timeframe") not in {"5Min", "15Min"}
            ):
                raise RuntimeError("Research archive failed completeness or data-only validation.")
            with archive.open("intraday_bars.csv") as handle:
                bars = pd.read_csv(handle)
    except (zipfile.BadZipFile, KeyError, json.JSONDecodeError, OSError, ValueError):
        raise RuntimeError("Private research archive is corrupt or unreadable.") from None

    if bars.empty or len(bars) != int(metadata.get("rows", -1)):
        raise RuntimeError("Private archive row count does not match its metadata.")
    report = analyze_intraday_history(
        bars,
        timeframe=metadata["timeframe"],
        holding_bars=3,
        minimum_review_samples=30,
    )
    walk_forward = analyze_intraday_walk_forward(
        bars,
        timeframe=metadata["timeframe"],
        holding_bars=3,
        min_train_sessions=30,
        test_sessions=10,
        min_test_sessions=5,
    )
    trade_audit = analyze_intraday_trade_audit(
        bars,
        timeframe=metadata["timeframe"],
        min_context_sessions=30,
        test_sessions=10,
        holding_periods=(1, 2, 3, 5, 10),
        cost_sensitivity_bps=(1.0, 2.0, 5.0),
        bootstrap_iterations=2000,
        bootstrap_block_sessions=3,
    )

    # The validation modules return independent reports; attach them before
    # serializing so the full ZIP and compact index actually preserve their results.
    report = attach_analysis_sections(report, walk_forward, trade_audit)
    report["analysis_schema_version"] = 5
    report["persistence"] = "private_append_only_storage_full_report_plus_compact_database_index"
    report = attach_report_persistence_metadata(report, object_path)
    full_report_bytes = json.dumps(
        report, allow_nan=False, separators=(",", ":")
    ).encode("utf-8")
    artifact = upload_full_report_artifact(token, full_report_bytes, object_path)
    index_report = build_compact_report_index(report, artifact)
    encoded_index = json.dumps(
        index_report, allow_nan=False, separators=(",", ":")
    ).encode("utf-8")
    if len(encoded_index) > MAX_REPORT_BYTES:
        index_report = build_minimal_report_index(report, artifact)
        encoded_index = json.dumps(
            index_report, allow_nan=False, separators=(",", ":")
        ).encode("utf-8")
    if len(encoded_index) > MAX_REPORT_BYTES:
        raise SystemExit(
            "Even the minimal report index exceeds the database payload limit; "
            "full report artifact is safely stored but the index was not inserted."
        )

    stored = post_json(token, "analysis-report-write", {
        "source_archive_path": object_path,
        "report": index_report,
    })

    if stored.get("stored") is not True:
        raise SystemExit("Private database did not confirm report persistence.")

    print(json.dumps({
        "analysis_completed": True,
        "full_report_artifact": artifact,
        "source_archive_path": object_path,
        "report_id": stored.get("id"),
        "report_generated_at": stored.get("generated_at"),
        "input_rows": report.get("input_rows"),
        "symbols_analyzed": report.get("symbols_analyzed"),
        "analysis_type": report.get("analysis_type"),
        "walk_forward": {
            "analysis_type": walk_forward.get("analysis_type"),
            "symbols": [
                {
                    "symbol": item.get("symbol"),
                    "status": item.get("status"),
                    "fold_count": item.get("fold_count"),
                    "out_of_sample_sessions": item.get("out_of_sample_sessions"),
                    "aggregate_cost_sensitivity": item.get("aggregate_cost_sensitivity"),
                    "session_cluster_bootstrap": item.get("session_cluster_bootstrap"),
                    "out_of_sample_daily_gross_strategy": item.get("out_of_sample_daily_gross_strategy"),
                    "buy_and_hold_session_baseline": item.get("buy_and_hold_session_baseline"),
                    "time_exposure_matched_buy_and_hold_proxy": item.get("time_exposure_matched_buy_and_hold_proxy"),
                }
                for item in walk_forward.get("symbols", [])
            ],
        },
        "trade_level_audit": {
            "analysis_type": trade_audit.get("analysis_type"),
            "symbols": [
                {
                    "symbol": item.get("symbol"),
                    "oos_sessions": item.get("oos_sessions"),
                    "baseline_holding_period_trades": item.get("baseline_holding_period_trades"),
                    "matched_control_summary": item.get("matched_control_summary"),
                    "daily_net_sensitivity": item.get("daily_net_sensitivity"),
                }
                for item in trade_audit.get("symbols", [])
            ],
        },
        "orders_submitted": False,
        "paper_account_modified": False,
        "capital_allocated": False,
        "raw_bars_exported": False,
    }, indent=2))


if __name__ == "__main__":
    main()
