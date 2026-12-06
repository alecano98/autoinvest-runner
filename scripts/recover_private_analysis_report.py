from __future__ import annotations

import hashlib
import io
import json
import os
import re
import sys
import urllib.error
import urllib.parse
import urllib.request
import zipfile

PROXY_URL = "https://qfdivgdhtkrjmyprbbmz.supabase.co/functions/v1/autoinvest-historical-data-proxy"
BUCKET = "autoinvest-intraday-private"
MAX_ARCHIVE_BYTES = 45 * 1024 * 1024
REPORT_ID_RE = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$")
PATH_RE = re.compile(r"^analysis/(\d{4}-\d{2}-\d{2})/analysis-([0-9a-f-]{36})\.zip$")


def validate_reference(report_id: str, object_path: str) -> None:
    match = PATH_RE.fullmatch(object_path)
    if not REPORT_ID_RE.fullmatch(report_id) or not match or match.group(2) != report_id:
        raise SystemExit("Invalid report UUID or non-canonical archive path.")
    if match.group(1) < "2000-01-01" or match.group(1) > "2100-12-31":
        raise SystemExit("Archive date is outside the accepted range.")


def post_sign_request(token: str, report_id: str, object_path: str) -> str:
    payload = json.dumps(
        {"report_id": report_id, "object_path": object_path},
        separators=(",", ":"),
    ).encode("utf-8")
    request = urllib.request.Request(
        PROXY_URL,
        data=payload,
        headers={
            "Authorization": f"Bearer {token}",
            "Content-Type": "application/json",
            "Accept": "application/json",
            "X-AutoInvest-Action": "analysis-archive-read-sign",
        },
        method="POST",
    )
    try:
        with urllib.request.urlopen(request, timeout=45) as response:
            result = json.loads(response.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        raise SystemExit(f"Private report authorization returned HTTP {exc.code}.") from None
    except (urllib.error.URLError, TimeoutError, json.JSONDecodeError):
        raise SystemExit("Private report authorization request failed.") from None
    if not isinstance(result, dict):
        raise SystemExit("Private report authorization returned an invalid response.")
    if (
        result.get("report_id") != report_id
        or result.get("object_path") != object_path
        or result.get("bucket") != BUCKET
        or result.get("visibility") != "private"
        or result.get("expires_in_seconds") != 300
    ):
        raise SystemExit("Proxy response did not match the requested private report.")
    url = result.get("download_url")
    parsed = urllib.parse.urlparse(url if isinstance(url, str) else "")
    expected = urllib.parse.urlparse(PROXY_URL)
    expected_prefix = f"/storage/v1/object/sign/{BUCKET}/"
    if (
        parsed.scheme != "https"
        or parsed.netloc != expected.netloc
        or not parsed.path.startswith(expected_prefix)
        or not parsed.query
        or parsed.fragment
    ):
        raise SystemExit("Proxy returned a signed URL outside the expected private Storage path.")
    return url


def download_zip(url: str) -> bytes:
    request = urllib.request.Request(url, headers={"Accept": "application/zip"})
    try:
        with urllib.request.urlopen(request, timeout=120) as response:
            if response.status != 200:
                raise SystemExit("Private report download did not return HTTP 200.")
            payload = response.read(MAX_ARCHIVE_BYTES + 1)
    except (urllib.error.HTTPError, urllib.error.URLError, TimeoutError):
        raise SystemExit("Private report download failed.") from None
    if not payload or len(payload) > MAX_ARCHIVE_BYTES:
        raise SystemExit("Private report is empty or exceeds the size limit.")
    return payload


def load_report(payload: bytes) -> tuple[dict, dict]:
    try:
        with zipfile.ZipFile(io.BytesIO(payload)) as archive:
            names = set(archive.namelist())
            if names != {"manifest.json", "intraday_research_report.json"}:
                raise SystemExit("Private report ZIP contains unexpected files.")
            if any(info.file_size > MAX_ARCHIVE_BYTES for info in archive.infolist()):
                raise SystemExit("A report ZIP member exceeds the size limit.")
            manifest = json.loads(archive.read("manifest.json"))
            raw = archive.read("intraday_research_report.json")
    except (zipfile.BadZipFile, KeyError, json.JSONDecodeError):
        raise SystemExit("Private report ZIP or manifest is invalid.") from None
    expected_hash = manifest.get("report_json_sha256")
    actual_hash = hashlib.sha256(raw).hexdigest()
    if (
        manifest.get("artifact_type") != "autoinvest_intraday_full_research_report"
        or manifest.get("report_json_bytes") != len(raw)
        or expected_hash != actual_hash
    ):
        raise SystemExit("Private report manifest or SHA-256 verification failed.")
    report = json.loads(raw)
    if not isinstance(report, dict):
        raise SystemExit("Private report JSON has an unexpected shape.")
    return report, manifest


def summarize(report: dict, archive_bytes: int, manifest: dict) -> dict:
    wf = report.get("walk_forward_validation")
    audit = report.get("trade_level_audit")
    symbols = wf.get("symbols", []) if isinstance(wf, dict) else []
    audit_symbols = audit.get("symbols", []) if isinstance(audit, dict) else []
    fold_keys = ("fold_results", "folds", "fold_details", "fold_index")
    regime_keys = ("regime", "regimes", "regime_analysis", "regime_stability")
    def selected(item: dict) -> dict:
        return {
            key: value for key, value in item.items()
            if key in fold_keys or key in regime_keys
            or "fold" in key.lower() or "regime" in key.lower()
        }
    symbol_rows = []
    for item in symbols:
        if isinstance(item, dict):
            row = {
                key: item[key] for key in (
                    "symbol", "status", "fold_count", "out_of_sample_sessions",
                    "aggregate_cost_sensitivity", "session_cluster_bootstrap",
                    "out_of_sample_daily_gross_strategy",
                    "buy_and_hold_session_baseline",
                    "time_exposure_matched_buy_and_hold_proxy",
                ) if key in item
            }
            row.update(selected(item))
            symbol_rows.append(row)
    audit_rows = [
        {"symbol": item.get("symbol"), **selected(item)}
        for item in audit_symbols if isinstance(item, dict)
    ]
    return {
        "recovery": "success",
        "artifact_type": manifest.get("artifact_type"),
        "archive_bytes": archive_bytes,
        "report_json_bytes": manifest.get("report_json_bytes"),
        "report_json_sha256": manifest.get("report_json_sha256"),
        "report_top_level_sections": sorted(report.keys()),
        "walk_forward": {
            "status": wf.get("status") if isinstance(wf, dict) else None,
            "symbol_count": len(symbol_rows),
            "symbols": symbol_rows,
            "fold_detail_fields_present": sorted({
                key for row in symbol_rows for key in row
                if "fold" in key.lower()
            }),
            "regime_detail_fields_present": sorted({
                key for row in symbol_rows for key in row
                if "regime" in key.lower()
            }),
        },
        "trade_level_audit": {
            "symbol_count": len(audit_rows),
            "symbols": audit_rows,
        },
        "research_safety": report.get("research_safety"),
        "source_archive": report.get("source_archive"),
    }


def main() -> None:
    report_id = os.environ.get("REPORT_ID", "").strip()
    object_path = os.environ.get("OBJECT_PATH", "").strip()
    validate_reference(report_id, object_path)
    if "--validate-only" in sys.argv:
        print("Report UUID and canonical archive path validated.")
        return
    token = os.environ.get("AUTOINVEST_OIDC_TOKEN", "").strip()
    if not token:
        raise SystemExit("Missing ephemeral GitHub OIDC token.")
    url = post_sign_request(token, report_id, object_path)
    del token
    payload = download_zip(url)
    report, manifest = load_report(payload)
    result = summarize(report, len(payload), manifest)
    print(json.dumps(result, ensure_ascii=False, allow_nan=False, indent=2))


if __name__ == "__main__":
    main()
