import json
import subprocess
import sys
from threading import Event
from urllib.parse import urlsplit

from test_incident_trace_cli import A, QUERY, output, respond, run, write_target
from test_loki import GATEWAY_SIGNALS


def _write_target(directory, url, **loki):
    write_target(directory, url)
    path = directory / "target.json"
    config = json.loads(path.read_text(encoding="utf-8"))
    del config["health"]["service_log_path"]
    config["prometheus"]["queries"]["error_rate"]["threshold"] = 0.9
    config["loki"] = {"base_url": url, "service_label": "app", **loki}
    path.write_text(json.dumps(config), encoding="utf-8")


def _logs(*entries):
    return json.dumps({"status": "success", "data": {"resultType": "streams", "result": [
        {"stream": {"app": "orders"}, "values": entries},
    ] if entries else []}}).encode()


_LOGS = "/loki/api/v1/query_range"
_METRICS = "/api/v1/query_range"
_ERROR = ["1704067280000000123", json.dumps({"level": "ERROR", "trace_id": A})]


def test_loki_preview_resume_recheck_and_read_back(tmp_path, processing_service, monkeypatch):
    monkeypatch.setenv("OPSPILOT_LOKI_TOKEN", "test-read-token")
    interrupted = Event()
    allow_metrics = Event()
    event = [_ERROR[0], json.dumps({"level": "ERROR", "trace_id": A, "response": 503, "signals": "failed"})]

    def response(path):
        if urlsplit(path).path == _LOGS:
            return 200, _logs(event)
        if urlsplit(path).path == _METRICS:
            interrupted.set()
            allow_metrics.wait(10)
        return respond(path)

    with processing_service(response) as (url, requests):
        base = url.removesuffix("/processing")
        _write_target(tmp_path, base, tenant="audit", max_entries=2, gateway_signals=GATEWAY_SIGNALS)
        preview = output(run(tmp_path, *QUERY, "--follow-traces", "--plan", "Inspect Loki"))
        assert not requests and not (tmp_path / "reports.sqlite3").exists()
        check = preview["checks"][1]
        assert check["sources"] == [base + _LOGS]
        assert (check["selector"], check["tenant"], check["max_entries"]) == ('{app="orders"}', "audit", 2)
        assert check["max_response_bytes"] == 1048576

        with subprocess.Popen(
            [sys.executable, "-m", "opspilot", "--db", "reports.sqlite3", *QUERY,
             "--follow-traces", "Inspect Loki"], cwd=tmp_path, stdout=subprocess.PIPE,
             stderr=subprocess.PIPE, text=True, encoding="utf-8",
        ) as process:
            try:
                assert interrupted.wait(15)
            finally:
                process.kill()
                _, stderr = process.communicate(timeout=5)
                allow_metrics.set()
        task_id = stderr.strip().splitlines()[0].split()[-1]
        old = output(run(tmp_path, "task", task_id))
        first_log = old["checkpoint"]["evidence"][1]
        assert old["request"]["loki"]["tenant"] == "audit"
        assert old["request"]["loki"]["gateway_signals"] == GATEWAY_SIGNALS
        assert first_log["gateway_log_events"][0]["trace_id"] == A
        assert first_log["error_count"] == 1
        assert "test-read-token" not in repr(old)
        assert b"test-read-token" not in (tmp_path / "reports.sqlite3").read_bytes()

        (tmp_path / "target.json").unlink()
        report = output(run(tmp_path, "resume", task_id))
        assert report["task_id"] == task_id
        assert report["evidence"][1] == {key: value for key, value in first_log.items() if key != "gateway_log_events"}
        gateway = report["gateway_failure_evidence"]
        assert gateway["classifications"][0]["category"] == "upstream_connect_failure"
        assert report["incident_traces"]["followups"][0]["trace"]["trace_id"] == A
        check = report["next_checks"][-1]
        assert check["action"] == "inspect_historical_anomaly" and check["scope"]["trace_id"] == A
        assert [urlsplit(path).path for path in requests].count(_LOGS) == 1
        recheck = output(run(tmp_path, "recheck", task_id))
        assert recheck["previous_task_id"] == task_id and recheck["task_id"] != task_id
        assert recheck["gateway_failure_evidence"] == gateway
        assert recheck["next_checks"][-1] == check
        assert [urlsplit(path).path for path in requests].count(_LOGS) == 2

    assert output(run(tmp_path, "report", task_id)) == report
    markdown = run(tmp_path, "report", task_id, "--format", "markdown")
    assert markdown.returncode == 0, markdown.stderr
    assert "Loki result row" in markdown.stdout and f"| {A} | 1 |" in markdown.stdout
    delta = output(run(tmp_path, "compare-incident", task_id, recheck["task_id"]))
    assert delta["window_relation"] == "same_window" and delta["observations"][0]["limitations"] == []
    markdown = run(tmp_path, "compare-incident", task_id, recheck["task_id"], "--format", "markdown")
    assert markdown.returncode == 0, markdown.stderr
    assert "Loki result row" in markdown.stdout and A in markdown.stdout


def test_partial_log_window_and_different_tenant_in_comparison(tmp_path, processing_service):
    body = _logs()

    def response(path):
        return (200, body) if urlsplit(path).path == _LOGS else respond(path)

    with processing_service(response) as (url, _):
        base = url.removesuffix("/processing")
        _write_target(tmp_path, base)
        clean = output(run(tmp_path, *QUERY, "Inspect Loki"))
        assert clean["incident"]["window_status"] == "no_anomaly_observed"
        assert "trace_candidates" not in clean["evidence"][1]
        body = _logs(["1704067280000000124", "not-json"])
        partial = output(run(tmp_path, *QUERY, "Inspect Loki"))
        assert partial["incident"]["window_status"] == "undetermined"
        assert partial["incident"]["unavailable_evidence_indexes"] == [1]
        body = _logs(_ERROR)
        _write_target(tmp_path, base, tenant="elsewhere")
        other = output(run(tmp_path, *QUERY, "Inspect Loki"))
        assert other["incident"]["anomaly_evidence_indexes"] == [1]

    delta = output(run(tmp_path, "compare-incident", partial["task_id"], other["task_id"]))
    assert delta["observations"][0]["limitations"] == ["before_scope_incomplete", "different_configuration"]
    md = run(tmp_path, "compare-incident", partial["task_id"], other["task_id"], "--format", "markdown")
    assert md.returncode == 0, md.stderr
    assert "partial log counts" in md.stdout


def test_configured_http_rejection_is_a_scoped_anomaly_and_trace_candidate(tmp_path, processing_service):
    bad = ["1704067280000000123", json.dumps({"level": "INFO", "trace_id": A, "status_code": 422})]
    adjacent = ["1704067281000000000", json.dumps({"level": "INFO", "trace_id": "c" * 32, "status_code": 200})]
    body = _logs(bad, adjacent)

    def response(path):
        return (200, body) if urlsplit(path).path == _LOGS else respond(path)

    with processing_service(response) as (url, requests):
        _write_target(tmp_path, url.removesuffix("/processing"), anomaly_status_codes=[422])
        preview = output(run(tmp_path, *QUERY, "--follow-traces", "--plan", "Inspect checkout"))
        assert preview["checks"][1]["anomaly_status_codes"] == [422] and not requests
        report = output(run(tmp_path, *QUERY, "--follow-traces", "Inspect checkout"))
        log = report["evidence"][1]
        assert report["incident"]["window_status"] == "anomaly_observed"
        assert log["error_count"] == 0 and log["status_match_count"] == 1
        candidate, = log["trace_candidates"]["candidates"]
        assert (candidate["trace_id"], candidate["level"], candidate["http_status"]) == (A, "INFO", 422)
        assert [urlsplit(path).path for path in requests if "/api/v3/traces/" in path] == [f"/api/v3/traces/{A}"]
        body = _logs(adjacent)
        recovered = output(run(tmp_path, *QUERY, "--follow-traces", "Inspect recovered checkout"))
        assert recovered["incident"]["window_status"] == "no_anomaly_observed"
        assert recovered["evidence"][1]["status_match_count"] == 0
    md = run(tmp_path, "compare-incident", report["task_id"], recovered["task_id"], "--format", "markdown")
    assert md.returncode == 0 and "Entries matching configured HTTP statuses 1" in md.stdout


def test_history_requires_exactly_one_log_source(tmp_path):
    _write_target(tmp_path, "http://127.0.0.1:12345")
    path = tmp_path / "target.json"
    config = json.loads(path.read_text(encoding="utf-8"))
    config["health"]["service_log_path"] = "log.jsonl"
    path.write_text(json.dumps(config), encoding="utf-8")
    result = run(tmp_path, *QUERY, "--plan", "Inspect Loki")
    assert result.returncode == 2 and "health.service_log_path or loki" in result.stderr
    assert not (tmp_path / "reports.sqlite3").exists()
