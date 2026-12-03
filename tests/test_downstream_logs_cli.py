import json
from time import sleep
from urllib.parse import parse_qs, urlsplit

import pytest

from opspilot.core.incident_traces import _shift_trace
from opspilot.downstream_log_check import resolve_downstream_log_scope, run_downstream_log_check
from opspilot.report_markdown import render_markdown
from opspilot.task_store import save_report
from test_cross_service_failure import client
from test_incident_comparison import traced_report
from test_incident_comparison_cli import run
from test_loki import END, START, WINDOW, _body, _line, _stream
from test_request_trace import OTHER_TRACE_ID, TRACE_ID, diagnose, span


def historical():
    report = traced_report()
    scope = {"window_start": WINDOW.start.isoformat(), "window_end": WINDOW.end.isoformat()}
    report["incident"].update(scope)
    log = report["evidence"][1]
    log.update(scope)
    candidate = log["trace_candidates"]["candidates"][0]
    candidate.update(trace_id=TRACE_ID, timestamp=scope["window_start"])
    request = diagnose(client(1, status="error"), span(2, parent=1, status="error", service="inventory"))
    followup = report["incident_traces"]["followups"][0]
    followup["trace"] = _shift_trace(request["request_trace"], 3)
    report["evidence"][3:] = request["evidence"]
    return report


def command(folder, url):
    path = folder / "loki.json"
    path.write_text(json.dumps({"base_url": url, "service_label": "app", "timeout_seconds": 0.2}), encoding="utf-8")
    return ("--loki-config", str(path), "--evidence-index", "5")


def test_mapped_supplement_uses_projected_fields_and_stays_readable(tmp_path, processing_service):
    fields = {"level": ["severity"], "trace_id": ["obs", "trace_id"], "error_code": ["error.code"]}
    body = _body(_stream("inventory", [str(END), json.dumps({
        "level": "WARN", "trace_id": TRACE_ID, "error_code": "WAIT_TIMEOUT",
    })]))
    database = tmp_path / "reports.sqlite3"
    original = save_report(database, historical())
    with processing_service(lambda _: (200, body)) as (url, requests):
        path = tmp_path / "loki-native.json"
        path.write_text(json.dumps({"base_url": url, "service_label": "app", "json_fields": fields}), encoding="utf-8")
        args = ("check-downstream-logs", original["task_id"], "--loki-config", str(path), "--evidence-index", "5")
        preview = run(database, *args, "--plan")
        assert preview.returncode == 0, preview.stderr
        plan = json.loads(preview.stdout)
        assert plan["json_fields"] == fields and requests == []
        for segment in ("obs", "trace_id", "severity", "error.code"):
            assert f'"{segment}"' in plan["query"]
        assert "upper (trim $source_level)" in plan["query"]
        checked = run(database, *args)
        assert checked.returncode == 0, checked.stderr
    assert parse_qs(urlsplit(requests[0]).query)["query"] == [plan["query"]]
    saved = json.loads(checked.stdout)
    assert saved["downstream_log_check"]["result"] == "matched"
    assert saved["evidence"][0]["trace_log_records"][0]["error_code"] == "WAIT_TIMEOUT"
    replayed = run(database, "report", original["task_id"], "--include-downstream-logs")
    assert replayed.returncode == 0, replayed.stderr
    review = json.loads(replayed.stdout)
    assert review["downstream_log_checks"][0]["trace_log_records"][0]["level"] == "WARN"
    assert review["downstream_log_checks"][0]["json_fields"] == fields


def test_saved_configured_status_can_scope_a_downstream_check(tmp_path):
    report = historical()
    log = report["evidence"][1]
    log.update(log_backend="loki", anomaly_status_codes=[422], status_match_count=1, matched_entries=1, received_entries=1)
    candidate = log["trace_candidates"]["candidates"][0]
    candidate.update(level="INFO", http_status=422, loki_row=1, timestamp_unix_nano=str(START))
    scope, _ = resolve_downstream_log_scope(save_report(tmp_path / "allowed.db", report), 5)
    assert scope["trace_id"] == TRACE_ID


@pytest.mark.parametrize("problem", ["wrong_status_rule", "no_retained_rows", "missing_nanosecond_locator"])
def test_saved_status_candidate_requires_retained_and_scoped_log(tmp_path, problem):
    report = historical()
    log = report["evidence"][1]
    log.update(log_backend="loki", anomaly_status_codes=[422], status_match_count=1, matched_entries=1, received_entries=1)
    candidate = log["trace_candidates"]["candidates"][0]
    candidate.update(level="INFO", http_status=422, loki_row=1, timestamp_unix_nano=str(START))
    if problem == "wrong_status_rule":
        log["anomaly_status_codes"] = [403]
    elif problem == "no_retained_rows":
        log["matched_entries"] = 0
    else:
        del candidate["timestamp_unix_nano"]
    with pytest.raises(ValueError, match="invalid downstream evidence"):
        resolve_downstream_log_scope(save_report(tmp_path / "rejected.db", report), 5)


@pytest.mark.parametrize(("case", "expected", "count"), [
    ("matched", "matched", 1), ("empty", "no_matches", 0), ("partial", "partial", 1),
    ("403", "unavailable", 0), ("timeout", "unavailable", 0),
])
def test_preview_and_one_bounded_read_save_a_separate_report(tmp_path, processing_service, case, expected, count):
    def respond(_):
        if case == "timeout":
            sleep(0.65)
        if case == "403":
            return 403, b"private denied response"
        entries = [] if case == "empty" else [_line(END, "ERROR", TRACE_ID)]
        if case == "partial":
            entries.extend([_line(END, "ERROR", OTHER_TRACE_ID), _line(START - 1, "ERROR", TRACE_ID)])
        return 200, _body(_stream("inventory", *entries))

    database = tmp_path / "reports.sqlite3"
    original = save_report(database, historical())
    disk = database.read_bytes()
    with processing_service(respond) as (url, requests):
        args = (original["task_id"], *command(tmp_path, url))
        preview = run(database, "check-downstream-logs", *args, "--plan")
        assert preview.returncode == 0, preview.stderr
        plan = json.loads(preview.stdout)
        assert plan["service"] == "inventory" and plan["trace_id"] == TRACE_ID
        assert plan["window_start"] == WINDOW.start.isoformat() and plan["method"] == "GET"
        assert requests == [] and database.read_bytes() == disk
        saved = run(database, "check-downstream-logs", *args)
        assert saved.returncode == 0, saved.stderr
    assert len(requests) == 1
    parsed = urlsplit(requests[0])
    assert parsed.path == "/processing/loki/api/v1/query_range"
    assert parse_qs(parsed.query)["query"] == [plan["query"]]
    report = json.loads(saved.stdout)
    check = report["downstream_log_check"]
    assert check["result"] == expected and check["original_task_id"] == original["task_id"]
    assert check["downstream_evidence_index"] == 5 and report["task_id"] != original["task_id"]
    assert report["status"] == "undetermined"
    assert len(report["evidence"][0].get("trace_log_records", [])) == count
    if case in ("403", "timeout"):
        assert report["evidence"][0]["reason"] == {"403": "access_denied", "timeout": "request_timeout"}[case]
    assert "private" not in saved.stdout
    assert json.loads(run(database, "report", report["task_id"]).stdout) == report
    assert json.loads(run(database, "report", original["task_id"]).stdout) == original
    markdown = run(database, "report", report["task_id"], "--format", "markdown")
    assert markdown.returncode == 0 and "Downstream log check" in markdown.stdout and TRACE_ID in markdown.stdout


@pytest.mark.parametrize("problem", [
    "missing", "wrong_parent", "wrong_window", "foreign_log", "foreign_trace", "missing_span", "failed_lookup",
    "foreign_source", "foreign_observation",
])
def test_invalid_original_reference_stops_before_contacting_loki(tmp_path, processing_service, problem):
    report = historical()
    trace = report["incident_traces"]["followups"][0]["trace"]
    if problem == "missing":
        del trace["service_calls"]
    elif problem == "wrong_parent":
        report["evidence"][5]["parent_span_id"] = None
    elif problem == "wrong_window":
        report["evidence"][1]["trace_candidates"]["candidates"][0]["timestamp"] = "2000-01-01T00:02:00.000000001Z"
    elif problem == "foreign_log":
        report["evidence"][1]["service"] = "neighbor"
    elif problem == "foreign_trace":
        report["evidence"][5]["trace_id"] = OTHER_TRACE_ID
    elif problem == "missing_span":
        report["evidence"][5]["outcome"] = "missing"
    elif problem == "failed_lookup":
        report["evidence"][3]["outcome"] = "timeout"
    elif problem == "foreign_source":
        report["evidence"][5]["source"] = "foreign"
    else:
        report["evidence"][5]["observed_at"] = "2000-01-01T00:00:00+00:00"
    database = tmp_path / "reports.sqlite3"
    saved = save_report(database, report)
    disk = database.read_bytes()
    with processing_service(lambda _: (200, b"")) as (url, requests):
        response = run(database, "check-downstream-logs", saved["task_id"], *command(tmp_path, url))
    assert response.returncode == 2 and saved["task_id"] in response.stderr
    assert requests == [] and database.read_bytes() == disk


@pytest.mark.parametrize("problem", ["negative_index", "bool_index", "caller_markup", "foreign_service", "row_markup"])
def test_downstream_markdown_rejects_invalid_saved_evidence(tmp_path, problem):
    database = tmp_path / "reports.sqlite3"
    scope, _ = resolve_downstream_log_scope(save_report(database, historical()), 5)
    original_scope = {key: scope[key] for key in ("service", "window_start", "window_end")}
    supplemental = run_downstream_log_check(scope, lambda: {
        **original_scope, "source": "simulated:loki", "observed_at": scope["window_end"],
        "log_backend": "loki", "outcome": "observed", "scope_complete": True,
        "trace_log_records": [{"timestamp": scope["window_end"], "level": "ERROR", "loki_row": 1}],
    })
    check = supplemental["downstream_log_check"]
    row = supplemental["evidence"][0]
    if problem == "negative_index":
        check["evidence_index"] = -1
    elif problem == "bool_index":
        check["evidence_index"] = False
    elif problem == "caller_markup":
        check["caller_evidence_index"] = "\n# fake evidence"
    elif problem == "foreign_service":
        row["service"] = "neighbor"
    else:
        row["trace_log_records"][0]["loki_row"] = "\n# fake evidence"
    with pytest.raises(ValueError, match="evidence|row number"):
        render_markdown(save_report(database, supplemental))
