from copy import deepcopy
from pathlib import Path
import runpy
import subprocess
import sys

import pytest


EXAMPLE = Path(__file__).resolve().parents[1] / "examples" / "envoy-blind-test"


@pytest.fixture
def evidence(monkeypatch):
    monkeypatch.syspath_prepend(str(EXAMPLE))
    import blind_evidence

    return blind_evidence


def test_native_log_mapping_preserves_nanosecond_and_trace_identity(evidence):
    trace = "a" * 32
    source = (
        'Envoy is ready\n'
        '{"timestamp":"1704067200.000000019","service":"envoy-front-proxy",'
        f'"request_id":"case-1","trace_id":"{trace}","status":504,"flags":"UT"}}'
    )
    row, = evidence.map_access_logs(source)
    assert row == {
        "timestamp_unix_nano": 1704067200000000019, "service": "envoy-front-proxy",
        "request_id": "case-1", "trace_id": trace, "status": 504, "flags": "UT", "level": "ERROR",
    }


def test_capture_waits_for_buffered_access_records(evidence, monkeypatch):
    monkeypatch.setattr(evidence, "sleep", lambda _: None, raising=False)
    log = (
        '{"timestamp":"1704067200.000000019","service":"envoy-front-proxy",'
        '"request_id":"latest","trace_id":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","status":200,"flags":"-"}'
    )
    snapshots = iter(["", log])
    raw, rows = evidence.wait_for_access_snapshot(lambda: next(snapshots), {"latest"})
    assert raw == log and [row["request_id"] for row in rows] == ["latest"]


def test_metric_samples_must_match_the_target_only_request_ratio(evidence):
    with pytest.raises(ValueError, match="ratio"):
        evidence.verify_rates([0.5, 0.5, 1.0], 100, 100)
    evidence.verify_rates([1.0, 1.0, 1.0], 100, 100)


def test_read_scope_rejects_ingestion_even_on_the_loki_query_port(evidence):
    runner = runpy.run_path(str(EXAMPLE / "run.py"))
    script = runner["READ_CLI"].split('runpy.run_module("opspilot"', 1)[0] + r"""
from types import SimpleNamespace
client = SimpleNamespace(port=3100)
for method, path in [("GET", "/loki/api/v1/query_range?limit=3"),
                     ("POST", "/loki/api/v1/push"), ("GET", "/loki/api/v1/push")]:
    try:
        sys.audit("http.client.send", client, f"{method} {path} HTTP/1.1\r\n".encode())
        print("allowed")
    except RuntimeError:
        print("denied")
"""
    process = subprocess.run(
        [sys.executable, "-c", script, '{"3100":"/loki/api/v1/query_range"}'],
        capture_output=True, encoding="utf-8", timeout=10,
    )
    assert process.returncode == 0, process.stderr
    assert process.stdout.splitlines() == ["allowed", "denied", "denied"]


def test_blind_score_rejects_unsupported_clean_and_wrong_evidence_reference(evidence):
    win = ["2024-01-01T00:00:00+00:00", "2024-01-01T00:01:10+00:00"]
    log = {
        "tool": "inspect_service_log", "outcome": "observed", "error_count": 0,
        "matched_entries": 2, "service": "envoy-front-proxy", "window_start": win[0], "window_end": win[1],
    }
    metric = {**log, "tool": "inspect_service_metrics", "outcome": "missing"}
    http = {"tool": "inspect_service_health", "outcome": "observed", "http_status": 200, "health": "healthy"}
    report = {
        "status": "undetermined", "evidence": [http, log, metric],
        "incident": {"service": "envoy-front-proxy", "current_evidence_index": 0, "current_health": "healthy", "window_start": win[0],
                     "window_end": win[1], "window_status": "undetermined", "anomaly_evidence_indexes": [],
                     "window_evidence_indexes": [1, 2], "unavailable_evidence_indexes": [2]},
    }
    expected = {
        "window": win, "current_http": 200, "historical_status": "undetermined",
        "status": "undetermined", "log": {"matched_entries": 2, "error_count": 0},
        "metric": {"outcome": "missing"}, "trace_candidates": [],
        "spans": {}, "anomalies": [], "unavailable": ["inspect_service_metrics"],
    }
    assert evidence.score_report(expected, report)["passed"]
    wrong = deepcopy(report)
    wrong["status"] = "no_failure_observed"
    wrong["incident"]["unavailable_evidence_indexes"] = [1]
    result = evidence.score_report(expected, wrong)
    assert not result["passed"]
    assert set(result["deviations"]) == {"unsupported_clean", "incorrect_attribution"}
    wrong = deepcopy(report)
    wrong["incident"]["current_health"] = "unhealthy"
    assert not evidence.score_report(expected, wrong)["passed"]
    wrong = deepcopy(report)
    wrong["evidence"].append({**metric, "service": "envoy-neighbor"})
    wrong["incident"]["unavailable_evidence_indexes"] = [3]
    assert evidence.score_report(expected, wrong)["deviations"] == ["incorrect_attribution"]

    trace = "a" * 32
    candidate = {"trace_id": trace, "timestamp_unix_nano": "1704067200000000019"}
    trace_expected = {**expected, "trace_candidates": [candidate], "spans": {trace: []}}
    skipped = deepcopy(report)
    skipped["evidence"][1]["trace_candidates"] = {"candidates": [candidate]}
    skipped["incident_traces"] = {
        "log_evidence_index": 1, "followups": [{"candidate_index": 0, "skipped_reason": "budget_exhausted"}],
    }
    score = evidence.score_report(trace_expected, skipped)
    assert not score["passed"]
    assert score["failures"][f"trace.{trace}.lookup_incomplete"]["actual"] == "budget_exhausted"
