import sqlite3
from contextlib import closing

import pytest

from opspilot.downstream_log_check import resolve_downstream_log_scope, run_downstream_log_check
from opspilot import incident_review
from opspilot.task_store import save_report
from test_downstream_logs_cli import historical


def supplement(original, *, observed_at="2000-01-01T00:03:00+00:00", result="matched"):
    scope, _ = resolve_downstream_log_scope(original, 5)
    log = {
        **{key: scope[key] for key in ("service", "window_start", "window_end")},
        "source": "http://127.0.0.1:3100/loki/api/v1/query_range", "observed_at": observed_at,
        "log_backend": "loki", "service_label": "service_name", "tenant": None,
        "scope_complete": result in ("matched", "no_matches"), "outcome": "observed",
    }
    if result == "unavailable":
        log.update(outcome="timeout", reason="request_timeout")
    else:
        rows = [] if result == "no_matches" else [
            {"timestamp": "2000-01-01T00:02:00.000000000+00:00", "loki_row": 1, "level": "ERROR", "error_code": "DB_TIMEOUT"},
        ]
        log.update(trace_log_records=rows, matched_entries=len(rows), error_count=len(rows), received_entries=len(rows),
                   log_gaps=["backend_warnings"] if result == "partial" else [])
    return run_downstream_log_check(scope, lambda: log)


def test_review_finds_only_linked_checks_in_deterministic_order(tmp_path):
    db = tmp_path / "reports.sqlite3"
    original = save_report(db, historical())
    first = save_report(db, supplement(original, observed_at="2000-01-01T00:03:00Z"))
    tied = save_report(db, supplement(original, observed_at="2000-01-01T01:03:00+01:00", result="partial"))
    latest = save_report(db, supplement(original, observed_at="2000-01-01T00:03:00.000000001Z", result="unavailable"))
    other = save_report(db, historical())
    foreign = save_report(db, supplement(other, result="no_matches"))
    with closing(sqlite3.connect(db)) as conn, conn:
        conn.execute("INSERT INTO reports VALUES (?, ?)", ("unreadable-row", "{not JSON"))
    before = db.read_bytes()

    result = incident_review.build_incident_review(db, original)

    assert result["original"] == original
    checks = result["downstream_log_checks"]
    assert [row["task_id"] for row in checks] == [latest["task_id"], *sorted((first["task_id"], tied["task_id"]))]
    assert all(row["downstream_evidence_index"] == 5 and row["evidence_index"] == 0 for row in checks)
    assert checks[0]["result"] == "unavailable" and checks[0]["reason"] == "request_timeout"
    assert {row["result"] for row in checks} == {"matched", "partial", "unavailable"}
    assert foreign["task_id"] not in repr(result)
    assert not result["invalid_downstream_log_checks"] and db.read_bytes() == before


@pytest.mark.parametrize(("location", "key", "value"), [
    ("check", "trace_id", "b" * 32), ("check", "service", "neighbor"), ("check", "window_end", "2000-01-01T00:02:01Z"),
    ("check", "caller_evidence_index", 5), ("check", "downstream_evidence_index", 42),
    ("check", "evidence_index", False), ("check", "result", "no_matches"),
    ("log", "source", "http://different.example/loki/api/v1/query_range"), ("log", "scope_complete", False),
    ("log", "matched_entries", 99), ("log", "service", "neighbor"),
    ("log", "truncated", True), ("log", "invalid_entries", 1), ("log", "out_of_scope_entries", 1),
    ("log", "malformed_streams", 1), ("log", "error_count", 0), ("log", "http_status", 403),
    ("row", "timestamp", "2000-01-01T00:02:00.000000001Z"), ("row", "loki_row", -1),
    ("row", "error_code", "raw message <example>"),
])
def test_review_excludes_invalid_linked_reports(tmp_path, location, key, value):
    db = tmp_path / "reports.sqlite3"
    original = save_report(db, historical())
    passing = save_report(db, supplement(original, result="no_matches"))
    invalid = supplement(original)
    entries = {"check": invalid["downstream_log_check"], "log": invalid["evidence"][0],
               "row": invalid["evidence"][0]["trace_log_records"][0]}
    entries[location][key] = value
    rejected = save_report(db, invalid)

    result = incident_review.build_incident_review(db, original)

    assert result["original"] == original
    assert [row["task_id"] for row in result["downstream_log_checks"]] == [passing["task_id"]]
    assert [item["task_id"] for item in result["invalid_downstream_log_checks"]] == [rejected["task_id"]]


@pytest.mark.parametrize(("key", "value"), [
    ("matched_entries", 1), ("received_entries", 1), ("log_gaps", ["invalid_log_record"]), ("reason", "access_denied"),
])
def test_review_excludes_unavailable_reads_with_conflicting_evidence(tmp_path, key, value):
    db = tmp_path / "reports.sqlite3"
    original = save_report(db, historical())
    report = supplement(original, result="unavailable")
    report["evidence"][0][key] = value
    rejected = save_report(db, report)
    result = incident_review.build_incident_review(db, original)
    assert result["downstream_log_checks"] == []
    assert [item["task_id"] for item in result["invalid_downstream_log_checks"]] == [rejected["task_id"]]


def test_review_keeps_unexpected_three_digit_status_from_v29(tmp_path):
    db = tmp_path / "reports.sqlite3"
    original = save_report(db, historical())
    report = supplement(original, result="unavailable")
    report["evidence"][0].update(outcome="missing", reason="unexpected_http_status", http_status=600)
    report["tool_calls"][0]["outcome"] = "missing"
    saved = save_report(db, report)
    result = incident_review.build_incident_review(db, original)
    (check,) = result["downstream_log_checks"]
    assert check["task_id"] == saved["task_id"] and check["reason"] == "unexpected_http_status"


def test_review_handles_old_incidents_and_rejects_non_historical_tasks(tmp_path):
    db = tmp_path / "reports.sqlite3"
    legacy = historical()
    del legacy["incident_traces"]
    old = save_report(db, legacy)
    assert incident_review.build_incident_review(db, old) == {
        "original": old, "downstream_log_checks": [], "invalid_downstream_log_checks": [],
    }
    standalone = save_report(db, {**legacy, "incident": None})
    with pytest.raises(ValueError, match="historical incident"):
        incident_review.build_incident_review(db, standalone)
