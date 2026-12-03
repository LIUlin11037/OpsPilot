import json
import subprocess
import sys
from pathlib import Path
from time import sleep
from urllib.parse import parse_qs, urlsplit

import pytest

from test_incident_trace_cli import A, QUERY, output, respond, run as diagnose, write_target
from test_loki_incident_cli import _logs, _write_target


WINDOW = ("--incident-start", "2024-01-01T00:00:00Z", "--incident-end", "2024-01-01T00:01:30Z")
TRACE = ("--trace-id", A)
PRIVATE = "private-response-sentinel"
LOGS = "/loki/api/v1/query_range"
METRICS = "/api/v1/query_range"
READY = "/ready"


def run(folder: Path, *args: str):
    return subprocess.run(
        [sys.executable, "-m", "opspilot", "--db", "preflight.sqlite3", "check-target", "--config", "target.json", *args],
        cwd=folder, capture_output=True, encoding="utf-8", timeout=20,
    )


def checks(result, exit_code=0):
    assert result.returncode == exit_code, result.stderr
    return {entry["check"]: entry for entry in json.loads(result.stdout)["checks"]}


def mapped_log(path):
    end = int(parse_qs(urlsplit(path).query)["end"][0]) - 1
    return [str(end), json.dumps({"severityText": "ERROR", "traceId": A, "message": PRIVATE})]


def fixture_response(path):
    if urlsplit(path).path == LOGS:
        return 200, _logs(mapped_log(path))
    return respond(path)


def test_static_preview_and_bounded_live_reads_leave_no_database(tmp_path, processing_service, monkeypatch):
    monkeypatch.setenv("OPSPILOT_LOKI_TOKEN", "private-read-token")
    with processing_service(fixture_response) as (url, requests):
        _write_target(tmp_path, url.removesuffix("/processing"), json_fields={"level": ["severityText"]}, max_entries=12)
        plan = run(tmp_path, *WINDOW, *TRACE, "--plan")
        summary = checks(plan)
        assert requests == [] and not (tmp_path / "preflight.sqlite3").exists()
        assert set(summary) == {"http", "prometheus.error_rate", "loki", "jaeger"}
        assert [item["status"] for item in summary.values()] == ["planned"] * 4
        assert summary["loki"]["scope"]["service"] == "orders"
        assert summary["loki"]["scope"]["max_entries"] == 12
        assert summary["loki"]["scope"]["json_fields"] == {"level": ["severityText"]}
        report = run(tmp_path, *WINDOW, *TRACE)
        actual = checks(report)
        assert [item["status"] for item in actual.values()] == ["readable"] * 4
        assert actual["http"]["observations"] == {"health": "healthy", "http_status": 200}
        assert actual["loki"]["observations"]["matched_entries"] == 1
        assert actual["prometheus.error_rate"]["observations"]["sample_count"] == 7
        assert actual["jaeger"]["observations"]["span_count"] == 2
        assert [urlsplit(path).path for path in requests] == [READY, METRICS, LOGS, f"/api/v3/traces/{A}"]
        assert parse_qs(urlsplit(requests[2]).query)["limit"] == ["13"]
        assert all(secret not in report.stdout + plan.stdout for secret in (PRIVATE, "private-read-token"))
    assert not (tmp_path / "preflight.sqlite3").exists()


@pytest.mark.parametrize(("mode", "state", "reason", "exit_code"), [
    ("empty", "empty", "no_matching_logs", 0),
    ("denied", "unavailable", "access_denied", 1),
    ("wrong_field", "partial", "invalid_log_record", 1),
])
def test_log_gaps_keep_accessible_health_and_other_sources(tmp_path, processing_service, mode, state, reason, exit_code):
    def response(path):
        route = urlsplit(path).path
        if route == READY:
            return 503, PRIVATE.encode()
        if route == LOGS:
            if mode == "denied":
                return 403, PRIVATE.encode()
            return 200, _logs() if mode == "empty" else _logs(mapped_log(path))
        return respond(path)

    with processing_service(response) as (url, requests):
        fields = {"level": ["message" if mode == "wrong_field" else "severityText"]}
        _write_target(tmp_path, url.removesuffix("/processing"), json_fields=fields)
        actual = checks(run(tmp_path, *WINDOW), exit_code)
        assert (actual["loki"]["status"], actual["loki"]["reason"]) == (state, reason)
        assert actual["http"]["status"] == "readable" and actual["http"]["observations"]["health"] == "unhealthy"
        assert actual["prometheus.error_rate"]["status"] == "readable"
        assert actual["jaeger"]["status"] == "skipped" and actual["jaeger"]["reason"] == "missing_trace_id"
        assert [urlsplit(path).path for path in requests] == [READY, METRICS, LOGS]
        markdown = run(tmp_path, *WINDOW, "--format", "markdown")
    assert markdown.returncode == exit_code and "OpsPilot target preflight" in markdown.stdout
    assert PRIVATE not in markdown.stdout
    if mode == "wrong_field":
        assert r"loki.json\_fields.level" in markdown.stdout


def test_missing_sample_and_unscoped_jsonl_keep_independent_outcomes(tmp_path, processing_service):
    def response(path):
        if urlsplit(path).path == METRICS:
            return 200, b'{"status":"success","data":{"resultType":"matrix","result":[]}}'
        if urlsplit(path).path.startswith("/api/v3/traces/"):
            return 404, b'{"error":{"httpCode":404,"message":"No traces found"}}'
        return respond(path)

    records = [
        {"timestamp": "2024-01-01T00:01:00Z", "service": "orders", "level": "INFO", "message": PRIVATE},
        {"timestamp": "2024-01-01T00:01:15Z", "level": "WARN", "message": PRIVATE},
    ]
    (tmp_path / "service.jsonl").write_text("\n".join(map(json.dumps, records)), encoding="utf-8")
    with processing_service(response) as (url, _):
        write_target(tmp_path, url.removesuffix("/processing"))
        actual = checks(run(tmp_path, *WINDOW, *TRACE), 1)
        assert [item["status"] for item in actual.values()] == ["readable", "empty", "partial", "empty"]
        assert actual["jsonl"]["observations"]["matched_entries"] == 1
        assert actual["jsonl"]["observations"]["unscoped_entries"] == 1
        assert actual["jaeger"]["reason"] == "trace_not_found"
        assert actual["prometheus.error_rate"]["scope"]["evaluation_start"] == "2024-01-01T00:01:00+00:00"


def test_timeout_and_transport_failure_are_distinct_and_do_not_change_saved_db(tmp_path, processing_service):
    with processing_service(fixture_response) as (unused, _):
        closed = unused.removesuffix("/processing")

    def slow_logs(path):
        if urlsplit(path).path == LOGS:
            sleep(0.25)
        return fixture_response(path)

    with processing_service(slow_logs) as (url, _):
        _write_target(tmp_path, url.removesuffix("/processing"), timeout_seconds=0.05)
        target_path = tmp_path / "target.json"
        target = json.loads(target_path.read_text(encoding="utf-8"))
        target["health"]["service_url"] = closed + READY
        target_path.write_text(json.dumps(target), encoding="utf-8")
        db = tmp_path / "preflight.sqlite3"
        db.write_bytes(b"existing file, must not be opened")
        actual = checks(run(tmp_path, *WINDOW, *TRACE), 1)
    assert actual["http"]["reason"] == "transport_error"
    assert actual["loki"]["reason"] == "request_timeout"
    assert actual["prometheus.error_rate"]["status"] == actual["jaeger"]["status"] == "readable"
    assert db.read_bytes() == b"existing file, must not be opened"


def test_config_and_partial_window_errors_are_local_and_do_not_echo_credentials(tmp_path, processing_service):
    with processing_service(fixture_response) as (url, requests):
        _write_target(tmp_path, url.removesuffix("/processing"))
        invalid = run(tmp_path, *WINDOW[:2], "--plan")
        assert invalid.returncode == 2 and "--incident-end" in invalid.stderr
        target_path = tmp_path / "target.json"
        target = json.loads(target_path.read_text(encoding="utf-8"))
        target["health"]["service_url"] = "http://127.0.0.1:invalid-private-port/ready"
        target_path.write_text(json.dumps(target), encoding="utf-8")
        invalid = run(tmp_path, "--plan")
        assert invalid.returncode == 2 and "health.service_url" in invalid.stderr
        assert "invalid-private-port" not in invalid.stderr
        target["health"]["service_url"] = "http://invalid private host/ready"
        target_path.write_text(json.dumps(target), encoding="utf-8")
        invalid = run(tmp_path, "--plan")
    assert invalid.returncode == 2 and "health.service_url" in invalid.stderr
    assert requests == [] and "invalid private host" not in invalid.stderr


def test_preflight_validates_optional_mapped_json_paths_without_exposing_values(tmp_path, processing_service):
    fields = {"level": ["severityText"], "trace_id": ["traceTypo"], "status_code": ["message"], "error_code": ["errorTypo"]}
    with processing_service(fixture_response) as (url, requests):
        _write_target(tmp_path, url.removesuffix("/processing"), json_fields=fields, anomaly_status_codes=[422])
        result = run(tmp_path, *WINDOW, *TRACE)
        log = checks(result, 1)["loki"]
    assert log["status"] == "partial" and log["reason"] == "unverified_log_fields"
    assert log["observations"]["matched_entries"] == 1
    assert log["observations"]["json_field_counts"] == {
        "level": {"valid": 1, "missing": 0, "invalid": 0},
        "trace_id": {"valid": 0, "missing": 1, "invalid": 0},
        "status_code": {"valid": 0, "missing": 0, "invalid": 1},
        "error_code": {"valid": 0, "missing": 1, "invalid": 0},
    }
    assert "loki.json_fields.trace_id" in log["next_step"] and "loki.json_fields.status_code" in log["next_step"]
    assert PRIVATE not in result.stdout and [urlsplit(path).path for path in requests].count(LOGS) == 1


@pytest.mark.parametrize(("rows", "valid", "missing", "invalid", "matches", "errors", "window_status"), [
    ([{"httpStatus": 200}], 1, 0, 0, 0, 0, "no_anomaly_observed"),
    ([{"httpStatus": "422"}], 1, 0, 0, 1, 0, "anomaly_observed"),
    ([{"status": 422}], 0, 1, 0, 0, 0, "undetermined"),
    ([{"httpStatus": 422}, {"status": 200}], 1, 1, 0, 1, 0, "anomaly_observed"),
    ([{"httpStatus": 200}, {"status": 422}], 1, 1, 0, 0, 0, "undetermined"),
    ([{"httpStatus": False, "level": "ERROR"}], 0, 0, 1, 0, 1, "anomaly_observed"),
])
def test_status_rule_coverage_in_preflight_and_incident(
    tmp_path, processing_service, rows, valid, missing, invalid, matches, errors, window_status,
):
    def response(path):
        if urlsplit(path).path == LOGS:
            return 200, _logs(*[["1704067280000000000", json.dumps({"level": "INFO", **row})] for row in rows])
        return respond(path)

    partial = bool(missing or invalid)
    counts = {"valid": valid, "missing": missing, "invalid": invalid}
    with processing_service(response) as (url, _):
        _write_target(tmp_path, url.removesuffix("/processing"), anomaly_status_codes=[422],
                      json_fields={"status_code": ["httpStatus"]})
        preflight = checks(run(tmp_path, *WINDOW), int(partial))["loki"]
        report = output(diagnose(tmp_path, *QUERY, "Check the HTTP status rule"))
    assert preflight["status"] == ("partial" if partial else "readable")
    assert preflight["observations"]["json_field_counts"]["status_code"] == counts
    assert report["incident"]["window_status"] == window_status
    log = report["evidence"][1]
    assert report["incident"]["unavailable_evidence_indexes"] == ([1] if partial else [])
    assert log["scope_complete"] is (not partial)
    assert log["json_field_counts"]["status_code"] == counts
    assert (log["matched_entries"], log["error_count"], log["status_match_count"]) == (len(rows), errors, matches)
    if partial:
        assert "unverified_log_fields" in log["log_gaps"]
        assert preflight["reason"] == "unverified_log_fields"
        assert "loki.json_fields.status_code" in preflight["next_step"]
        markdown = diagnose(tmp_path, "report", report["task_id"], "--format", "markdown")
        assert markdown.returncode == 0 and "JSON field counts" in markdown.stdout
