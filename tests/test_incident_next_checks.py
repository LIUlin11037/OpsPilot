from copy import deepcopy
from urllib.parse import urlsplit

import pytest

from test_incident_trace_cli import A, B, QUERY, output, respond, run, write_rows, write_target


START = "2024-01-01T00:00:00+00:00"
END = "2024-01-01T00:01:30+00:00"
OBSERVED = "2024-01-01T00:02:00+00:00"
SCOPE = {"service": "orders", "window_start": START, "window_end": END}


def _suggest(report):
    from opspilot.core.incident_next_checks import suggest_incident_checks

    return suggest_incident_checks(report)


def _report(status=200, *, errors=1):
    log = {
        **SCOPE, "tool": "inspect_service_log", "outcome": "observed", "source": "file:///orders.jsonl",
        "observed_at": OBSERVED, "error_count": errors,
    }
    return {
        "evidence": [
            {"tool": "inspect_service_health", "source": "http://orders", "outcome": "observed",
             "http_status": status, "health": "healthy" if status == 200 else "unhealthy", "observed_at": OBSERVED},
            log,
        ],
        "incident": {
            **SCOPE, "current_evidence_index": 0,
            "current_health": "healthy" if status == 200 else "unhealthy",
            "window_status": "anomaly_observed" if errors else "no_anomaly_observed",
            "window_evidence_indexes": [1], "anomaly_evidence_indexes": [1] if errors else [],
            "unavailable_evidence_indexes": [],
        },
    }


def _add_trace(report):
    report["evidence"][1]["trace_candidates"] = {"candidates": [
        {"trace_id": A, "timestamp": "2024-01-01T00:01:15+00:00", "level": "ERROR"},
    ]}
    report["evidence"].extend([
        {"tool": "inspect_request_trace", "trace_id": A, "span_count": 1, "outcome": "observed",
         "source": "http://traces", "observed_at": OBSERVED},
        {"tool": "inspect_request_trace", "trace_id": A, "span_id": "1" * 16, "status": "unset",
         "outcome": "observed", "service": "inventory", "source": "http://traces", "observed_at": OBSERVED},
    ])
    report["incident_traces"] = {"log_evidence_index": 1, "followups": [{
        "candidate_index": 0, "lookup_evidence_index": 2, "trace": {
            "trace_id": A, "coverage": "linked", "span_evidence_indexes": [3], "leaf_error_evidence_indexes": [],
        },
    }]}


@pytest.mark.parametrize(("http", "action"), [
    (503, "verify_upstream_availability"), (504, "verify_upstream_timeout"),
])
def test_current_http_guidance_does_not_borrow_a_historical_request(http, action):
    report = _report(http)
    _add_trace(report)
    current, historical = _suggest(report)
    assert current["action"] == action
    assert current["scope"] == {"service": "orders", "observed_at": OBSERVED}
    assert current["evidence_indexes"] == [0]
    assert current["expected_observation"]
    assert historical["scope"] == {**SCOPE, "trace_id": A}


def test_recovery_checks_exact_traced_request_when_a_span_status_is_unset():
    report = _report()
    _add_trace(report)
    (check,) = _suggest(report)
    assert check["action"] == "review_trace_gap"
    assert check["scope"] == {**SCOPE, "trace_id": A}
    assert set(check["evidence_indexes"]) == {1, 2, 3}


@pytest.mark.parametrize("problem", ["lookup", "foreign_span", "window", "foreign_service", "past_end_by_nanosecond"])
def test_unverified_trace_scope_falls_back_to_the_service_window(problem):
    report = _report()
    _add_trace(report)
    if problem == "lookup":
        report["incident_traces"]["followups"][0]["lookup_evidence_index"] = -1
    elif problem == "foreign_span":
        report["evidence"][3]["trace_id"] = "b" * 32
    elif problem == "window":
        report["evidence"][1]["trace_candidates"]["candidates"][0]["timestamp"] = OBSERVED
    elif problem == "foreign_service":
        report["evidence"][1]["service"] = "neighbor"
        report["evidence"].append({
            **SCOPE, "tool": "inspect_service_metrics", "outcome": "observed", "threshold_exceeded": True,
        })
        report["incident"]["window_evidence_indexes"].append(4)
        report["incident"]["anomaly_evidence_indexes"].append(4)
    else:
        candidate = report["evidence"][1]["trace_candidates"]["candidates"][0]
        candidate.update(timestamp=END, timestamp_unix_nano="1704067290000000001")
    (check,) = _suggest(report)
    assert check["action"] == "inspect_historical_anomaly" and check["scope"] == SCOPE
    if problem == "foreign_service":
        assert check["evidence_indexes"] == [4]


def test_source_gaps_are_prioritized_and_same_source_is_combined():
    report = _report(504)
    _add_trace(report)
    missing = {
        **SCOPE, "tool": "inspect_service_metrics", "outcome": "missing", "reason": "access_denied",
        "source": "http://metrics", "observed_at": OBSERVED,
    }
    report["evidence"].extend([missing, deepcopy(missing)])
    report["incident"]["window_evidence_indexes"].extend([4, 5])
    report["incident"]["unavailable_evidence_indexes"] = [4, 5]
    checks = _suggest(report)
    assert [check["action"] for check in checks] == [
        "verify_upstream_timeout", "verify_read_access", "review_trace_gap",
    ]
    assert checks[1]["evidence_indexes"] == [4, 5]
    assert checks[1]["scope"] == SCOPE

    report["evidence"][1].update(truncated=True, scope_complete=False)
    report["incident"]["unavailable_evidence_indexes"].insert(0, 1)
    assert [check["action"] for check in _suggest(report)] == [
        "verify_upstream_timeout", "verify_log_coverage", "verify_read_access",
    ]


def test_complete_healthy_window_has_no_checks():
    assert _suggest(_report(errors=0)) == []


@pytest.mark.parametrize(("outcome", "reason", "action"), [
    ("missing", "access_denied", "verify_read_access"),
    ("timeout", "request_timeout", "retry_read"),
])
def test_trace_read_failure_precedes_an_earlier_unconfirmed_span(outcome, reason, action):
    report = _report(503)
    _add_trace(report)
    log, lookup = report["evidence"][1:3]
    log["trace_candidates"]["candidates"].append({"trace_id": B, "timestamp": END, "level": "ERROR"})
    report["evidence"].append({**lookup, "trace_id": B, "span_count": 0, "outcome": outcome, "reason": reason})
    report["incident_traces"]["followups"].append({
        "candidate_index": 1, "lookup_evidence_index": 4,
        "trace": {"trace_id": B, "coverage": "unavailable", "span_evidence_indexes": []},
    })
    current, unread, partial = _suggest(report)
    assert (current["action"], unread["action"], partial["action"]) == (
        "verify_upstream_availability", action, "review_trace_gap",
    )
    assert unread["scope"] == {**SCOPE, "trace_id": B}
    assert unread["evidence_indexes"] == [4, 1]


def test_known_read_limit_guidance_names_the_limit():
    report = _report(errors=0)
    log = report["evidence"][1]
    log.update(outcome="missing", reason="log_too_large")
    report["incident"]["unavailable_evidence_indexes"] = [1]
    (check,) = _suggest(report)
    assert check["action"] == "verify_source"
    assert "export size limit" in check["description"]


def test_jsonl_log_excludes_fractional_timestamp_past_window_end(tmp_path):
    from opspilot.connectors.jsonl_service_log import JsonlServiceLogConnector
    from opspilot.core.incident_window import parse_incident_window

    path = tmp_path / "service.jsonl"
    path.write_text(
        '{"timestamp":"2024-01-01T08:01:30.000000001+08:00","service":"orders","level":"ERROR","trace_id":"' + A + '"}\n'
        '{"timestamp":"2024-01-01T00:01:30.000000000Z","service":"orders","level":"ERROR","trace_id":"' + B + '"}\n',
        encoding="utf-8",
    )
    read = JsonlServiceLogConnector(path).inspect_window(
        parse_incident_window(START, END), "orders", include_trace_candidates=True,
    )
    assert read["outcome"] == "observed"
    assert read["error_count"] == 1
    (candidate,) = read["trace_candidates"]["candidates"]
    assert candidate["trace_id"] == B


def test_cli_persists_ordered_checks_and_shows_their_scope(tmp_path, processing_service):
    def response(path):
        if urlsplit(path).path == "/ready":
            return 504, b""
        return respond(path)

    with processing_service(response) as (endpoint, requests):
        write_target(tmp_path, endpoint.removesuffix("/processing"))
        write_rows(tmp_path)
        report = output(run(tmp_path, *QUERY, "--follow-traces", "Investigate"))
        before = list(requests)
        assert report["next_checks"][0]["action"] == "verify_upstream_timeout"
        task_id = report["task_id"]
        assert output(run(tmp_path, "report", task_id)) == report
        markdown = run(tmp_path, "report", task_id, "--format", "markdown")
        assert markdown.returncode == 0 and "Expected observation" in markdown.stdout
        assert "Evidence indexes" in markdown.stdout and START in markdown.stdout
        assert requests == before
