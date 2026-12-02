from copy import deepcopy

import pytest

from opspilot.core.incident_traces import _shift_trace
from opspilot.incident_comparison import compare_incident_reports
from test_incident_comparison import traced_report
from test_request_trace import OTHER_TRACE_ID, TRACE_ID, diagnose, span


def client(identifier, **kwargs):
    return {**span(identifier, **kwargs), "kind": "client"}


def calls(report):
    return report["request_trace"]["service_calls"]["calls"]


def test_records_a_downstream_error_with_an_exact_client_server_link():
    report = diagnose(span(1, status="error"), client(2, parent=1, status="error"),
                      span(3, parent=2, status="error", service="orders"))
    (call,) = calls(report)
    assert call == {
        "outcome": "downstream_error_recorded", "reason": None,
        "caller_service": "gateway", "caller_status": "error", "caller_evidence_index": 2,
        "downstream_service": "orders", "downstream_status": "error", "downstream_evidence_index": 3,
        "caller_context_evidence_index": None,
        "suggested_check": "inspect_downstream_logs",
    }
    shifted = _shift_trace(report["request_trace"], 4)["service_calls"]["calls"][0]
    assert (shifted["caller_evidence_index"], shifted["downstream_evidence_index"]) == (6, 7)


@pytest.mark.parametrize(("status", "outcome", "reason"), [
    ("ok", "caller_error_only", None),
    ("unset", "downstream_unconfirmed", "downstream_status_unconfirmed"),
])
def test_preserves_what_each_service_actually_recorded(status, outcome, reason):
    report = diagnose(client(1, status="error"), span(2, parent=1, status=status, service="orders"))
    (call,) = calls(report)
    assert (call["outcome"], call["reason"], call["downstream_status"]) == (outcome, reason, status)
    assert call["downstream_evidence_index"] == 2


@pytest.mark.parametrize(("server_spans", "reason"), [
    ([], "downstream_span_missing"),
    ([span(3, parent=2, service="orders", trace_id=OTHER_TRACE_ID)], "downstream_span_missing"),
    ([span(3, parent=2, service="gateway", status="error")], "downstream_service_unconfirmed"),
    ([span(3, parent=2, service="orders"), span(4, parent=2, service="payments")], "ambiguous_server_spans"),
])
def test_never_guesses_a_receiver_from_other_spans(server_spans, reason):
    report = diagnose(span(1, status="error"), client(2, parent=1, status="unset"), *server_spans)
    (call,) = calls(report)
    assert call["outcome"] == "downstream_unconfirmed" and call["reason"] == reason
    assert call["caller_context_evidence_index"] == 1
    assert call["downstream_evidence_index"] is None and call["downstream_service"] is None
    shifted = _shift_trace(report["request_trace"], 4)["service_calls"]["calls"][0]
    assert shifted["caller_context_evidence_index"] == 5 and shifted["downstream_evidence_index"] is None


def test_one_failing_branch_does_not_convert_a_successful_neighbor_to_failure():
    report = diagnose(
        span(1, status="error"),
        client(2, parent=1), span(3, parent=2, service="catalog"),
        client(4, parent=1, status="error"), span(5, parent=4, service="payments", status="error"),
        client(6, parent=1, status="error"), span(7, parent=6, service="inventory", status="error"),
    )
    assert [call["downstream_service"] for call in calls(report)] == ["payments", "inventory"]


def test_bounded_results_prioritize_linked_errors_and_leave_a_visible_omission_count():
    report = diagnose(
        client(1, status="error"), client(2, status="error"), client(3, status="error"),
        client(4, status="error"), span(5, parent=4, service="orders", status="error"),
    )
    summary = report["request_trace"]["service_calls"]
    assert [call["caller_evidence_index"] for call in summary["calls"]] == [4, 1, 2]
    assert summary["omitted_count"] == 1


def test_cycle_does_not_establish_a_cross_service_call():
    (call,) = calls(diagnose(client(1, parent=2, status="error"), span(2, parent=1, service="orders", status="error")))
    assert call["outcome"] == "downstream_unconfirmed" and call["reason"] == "cyclic_link"
    assert call["downstream_evidence_index"] is None


def test_conflicting_server_records_do_not_make_the_remaining_candidate_unique():
    report = diagnose(
        client(1, status="error"), span(2, parent=1, service="orders", status="error"),
        span(3, parent=1, service="payments", status="error"),
        span(3, parent=1, service="billing", status="error"),
        client(4, status="error"), span(5, parent=4, service="inventory", status="error"),
    )
    confirmed, unconfirmed = calls(report)
    assert confirmed["downstream_service"] == "inventory"
    assert unconfirmed["outcome"] == "downstream_unconfirmed"
    assert unconfirmed["reason"] == "conflicting_server_spans"
    assert unconfirmed["downstream_evidence_index"] is None


def test_comparison_accepts_the_saved_service_link_and_rejects_a_borrowed_reference():
    standalone = diagnose(client(1, status="error"), span(2, parent=1, service="orders", status="error"))
    before = traced_report()
    before["evidence"][1]["trace_candidates"]["candidates"][0]["trace_id"] = TRACE_ID
    followup = before["incident_traces"]["followups"][0]
    followup["trace"] = _shift_trace(standalone["request_trace"], 3)
    before["evidence"][3:] = standalone["evidence"]
    after = deepcopy(before)
    after["task_id"] = "after"
    pair = compare_incident_reports(before, after)
    record = pair["before"]["trace_followups"]["entries"][0]["followup"]["trace"]
    assert record["service_calls"]["calls"][0]["downstream_evidence_index"] == 5
    for index in (1, 5.0):
        after["incident_traces"]["followups"][0]["trace"]["service_calls"]["calls"][0]["downstream_evidence_index"] = index
        with pytest.raises(ValueError, match="after.*service call"):
            compare_incident_reports(before, after)
