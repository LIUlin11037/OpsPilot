"""Follow a bounded number of request IDs supported by incident log evidence."""

from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timezone
from time import monotonic
from typing import Literal, cast

from opspilot.core.diagnosis import DiagnosisReport, Evidence, ServiceLogEvidence, measure_tool_call
from opspilot.core.investigation import IncidentJournal
from opspilot.core.request_trace import build_request_trace_report
from opspilot.core.trace_evidence import (
    MAX_INCIDENT_TRACE_LOOKUPS, IncidentTraceDetails, RequestTraceRead, RequestTraceSummary,
)

TRACE_FOLLOWUP_BUDGET_SECONDS = 10
_TRACE = "inspect_request_trace"


@dataclass(frozen=True)
class IncidentTraceTool:
    endpoint: Callable[[str], str]
    read: Callable[[str, float], RequestTraceRead]
    timeout_seconds: float


def _shift_trace(summary: RequestTraceSummary, offset: int) -> RequestTraceSummary:
    shifted: RequestTraceSummary = {
        **summary,
        "span_evidence_indexes": [offset + index for index in summary["span_evidence_indexes"]],
        "leaf_error_evidence_indexes": [offset + index for index in summary["leaf_error_evidence_indexes"]],
        "upstream_error_evidence_indexes": [offset + index for index in summary["upstream_error_evidence_indexes"]],
    }
    if "service_calls" in summary:
        calls = summary["service_calls"]
        shifted["service_calls"] = {
            "omitted_count": calls["omitted_count"],
            "calls": [{
                **call,
                "caller_evidence_index": call["caller_evidence_index"] + offset,
                "downstream_evidence_index": (
                    downstream + offset if (downstream := call["downstream_evidence_index"]) is not None else None
                ),
                "caller_context_evidence_index": (
                    context + offset if (context := call["caller_context_evidence_index"]) is not None else None
                ),
            } for call in calls["calls"]],
        }
    return shifted


def attach_incident_traces(
    report: DiagnosisReport, lookup: Callable[[str, float], RequestTraceRead],
    *, journal: IncidentJournal | None = None, trace_tool: IncidentTraceTool | None = None,
) -> DiagnosisReport:
    evidence = report["evidence"]
    log_index = next((
        index for index in report["incident"]["window_evidence_indexes"]
        if evidence[index]["tool"] == "inspect_service_log"
    ), None)
    details: IncidentTraceDetails = {
        "log_evidence_index": log_index, "max_lookups": MAX_INCIDENT_TRACE_LOOKUPS,
        "budget_seconds": TRACE_FOLLOWUP_BUDGET_SECONDS, "stop_reason": "logs_unavailable", "followups": [],
    }
    report["incident_traces"] = details
    if log_index is None:
        return report
    log = cast(ServiceLogEvidence, evidence[log_index])
    if log["outcome"] != "observed":
        return report
    selection = log.get("trace_candidates")
    if not selection or not selection["candidates"]:
        details["stop_reason"] = "no_valid_trace_ids"
        return report

    details["stop_reason"] = "lookups_complete"
    initial_checks = len(report.get("next_checks", []))
    first_trace_step = len(evidence)
    used = 0.0
    if journal is not None:
        if trace_tool is None:
            raise ValueError("A saved trace investigation requires a trace tool with a known source and timeout.")
        used = journal.spent_ms(_TRACE) / 1000
        saved = journal.checkpoint
        if "incident_traces" in saved:
            details = saved["incident_traces"]
            report["incident_traces"] = details
            evidence = report["evidence"] = list(saved["evidence"])
            report["tool_calls"] = list(saved["tool_calls"])
            report.setdefault("next_checks", []).extend(saved["incident_trace_checks"])

    def save(outcome: Evidence | None, elapsed: float) -> None:
        if journal is not None:
            journal.finish_incident_read({
                **journal.checkpoint, "evidence": evidence, "tool_calls": report["tool_calls"],
                "elapsed_ms": journal.checkpoint["elapsed_ms"] + elapsed, "incident_traces": details,
                "incident_trace_checks": report["next_checks"][initial_checks:],
            }, outcome, elapsed)

    deadline = monotonic() + TRACE_FOLLOWUP_BUDGET_SECONDS - used
    candidates = selection["candidates"][:MAX_INCIDENT_TRACE_LOOKUPS]
    for candidate_index in range(len(details["followups"]), len(candidates)):
        trace_id = candidates[candidate_index]["trace_id"]
        remaining = deadline - monotonic()
        skipped: Literal["budget_exhausted", "lookup_limit_exhausted", "interruption_retry_exhausted"] | None = None
        if journal is not None and journal.attempt_count(_TRACE) >= MAX_INCIDENT_TRACE_LOOKUPS:
            skipped = "lookup_limit_exhausted"
        elif remaining <= 0 or details["stop_reason"] == "budget_exhausted":
            skipped = "budget_exhausted"
        elif journal is not None and trace_tool is not None:
            remaining = min(remaining, trace_tool.timeout_seconds)
            if not journal.begin_incident_read(
                first_trace_step + candidate_index, _TRACE, trace_tool.endpoint(trace_id), remaining * 1000,
            ):
                skipped = "interruption_retry_exhausted"
        if skipped is not None:
            if skipped != "interruption_retry_exhausted":
                details["stop_reason"] = "budget_exhausted"
            elif details["stop_reason"] == "lookups_complete":
                details["stop_reason"] = "interruption_retry_exhausted"
            details["followups"].append({"candidate_index": candidate_index, "skipped_reason": skipped})
            save(None, 0.0)
            continue

        if journal is not None and trace_tool is not None:
            remaining = min(remaining, deadline - monotonic())
        if remaining <= 0 and trace_tool is not None:
            read: RequestTraceRead = {
                "source": trace_tool.endpoint(trace_id), "observed_at": datetime.now(timezone.utc).isoformat(),
                "outcome": "timeout", "reason": "time_budget_exhausted", "spans": [], "gaps": [],
            }
            elapsed = 0.0
            details["stop_reason"] = "budget_exhausted"
        else:
            read, elapsed = measure_tool_call(lambda: lookup(trace_id, remaining))
        request = build_request_trace_report(report["question"], trace_id, read, elapsed)
        offset = len(evidence)
        evidence.extend(request["evidence"])
        report.setdefault("tool_calls", []).extend(request["tool_calls"])
        report.setdefault("next_checks", []).extend(
            {**check, "evidence_index": offset + check["evidence_index"]} for check in request["next_checks"]
        )
        details["followups"].append({
            "candidate_index": candidate_index, "lookup_evidence_index": offset,
            "trace": _shift_trace(request["request_trace"], offset),
        })
        save(evidence[offset], elapsed)
    return report
