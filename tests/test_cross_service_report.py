from opspilot.core.incident_traces import _shift_trace
from opspilot.report_markdown import render_markdown
from test_cross_service_failure import client
from test_incident_comparison import traced_report
from test_request_trace import TRACE_ID, diagnose, span


def test_single_request_report_shows_verified_call_and_read_only_check():
    report = diagnose(client(1, status="error"), span(2, parent=1, service="orders", status="error"))
    markdown = render_markdown({**report, "task_id": "single"})
    assert f"Service call evidence for {TRACE_ID}" in markdown
    assert "| gateway (error, evidence 1) | orders (error, evidence 2) | Downstream error recorded |" in markdown
    assert "Read downstream logs for this Trace ID" in markdown


def test_historical_report_shows_caller_context_and_unknown_receiver():
    request = diagnose(span(1, status="error"), client(2, parent=1, status="unset"))
    report = traced_report()
    report["evidence"][1]["trace_candidates"]["candidates"][0]["trace_id"] = TRACE_ID
    followup = report["incident_traces"]["followups"][0]
    followup["trace"] = _shift_trace(request["request_trace"], 3)
    report["evidence"][3:] = request["evidence"]

    markdown = render_markdown(report)
    assert f"Service call evidence for {TRACE_ID}" in markdown
    assert "| gateway (unset, evidence 5) | Unconfirmed | Downstream unconfirmed" in markdown
    assert "| Evidence 4 |" in markdown
    assert "Check trace coverage for this call" in markdown
