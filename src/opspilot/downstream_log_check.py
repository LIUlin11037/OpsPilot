"""Resolve and report a single read-only log check from saved incident evidence."""

from collections.abc import Callable
from datetime import datetime, timezone

from opspilot.core.diagnosis import (
    SERVICE_LOG_ERROR_LEVELS, DiagnosisReport, DownstreamLogResult, DownstreamLogScope, ServiceLogEvidence, ServiceLogRead,
    measure_tool_call, tool_call_from_evidence,
)
from opspilot.core.incident_window import IncidentWindow, parse_incident_window, timestamp_parts
from opspilot.core.trace_evidence import TraceLogCandidate, normalize_trace_id
from opspilot.incident_comparison import incident_trace_context
from opspilot.task_store import StoredReport


_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


def _scoped_candidate(candidate: TraceLogCandidate, window: IncidentWindow) -> bool:
    stamp, remainder = timestamp_parts(candidate["timestamp"])
    if not (window.start, "") <= (stamp, remainder) <= (window.end, ""):
        return False
    if "timestamp_unix_nano" not in candidate:
        return True
    delta = stamp - _EPOCH
    nanos = (delta.days * 86_400 + delta.seconds) * 1_000_000_000 + delta.microseconds * 1000
    return len(remainder) <= 3 and candidate["timestamp_unix_nano"] == str(nanos + int(remainder.ljust(3, "0")))


def _require_observed_trace(report: StoredReport, lookup_index: int, span_indexes: list[int]) -> None:
    items = report["evidence"]
    lookup = items[lookup_index]
    source, observed_at = lookup["source"], lookup["observed_at"]
    if lookup["outcome"] != "observed" or not source or not observed_at or any(
        items[index]["outcome"] != "observed"
        or items[index]["source"] != source or items[index]["observed_at"] != observed_at
        for index in span_indexes
    ):
        raise ValueError("The call's spans must come from the same observed trace lookup.")


def resolve_downstream_log_scope(report: StoredReport, index: int) -> tuple[DownstreamLogScope, IncidentWindow]:
    task_id = report["task_id"]
    incident = report.get("incident")
    if incident is None:
        raise ValueError(f"Task {task_id} is not a historical incident investigation.")
    try:
        window = parse_incident_window(incident["window_start"], incident["window_end"])
        if (
            timestamp_parts(incident["window_start"]) != (window.start, "")
            or timestamp_parts(incident["window_end"]) != (window.end, "")
        ):
            raise ValueError("Expected whole-second incident window bounds.")
        context = incident_trace_context(report)
        matches = []
        if context and context["entries"]:
            log = report["evidence"][context["log_evidence_index"]]
            if (
                log["outcome"] != "observed" or log.get("service") != incident["service"]
                or timestamp_parts(log["window_start"]) != (window.start, "")
                or timestamp_parts(log["window_end"]) != (window.end, "")
            ):
                raise ValueError("The original log evidence does not cover the incident scope.")
            for entry in context["entries"]:
                followup = entry["followup"]
                summary = followup.get("trace")
                lookup_index = followup.get("lookup_evidence_index")
                if summary is None or lookup_index is None or "service_calls" not in summary:
                    continue
                candidate = entry["candidate"]
                for call in summary["service_calls"]["calls"]:
                    if call["outcome"] == "downstream_error_recorded" and call["downstream_evidence_index"] == index:
                        if (
                            normalize_trace_id(candidate["trace_id"]) != candidate["trace_id"]
                            or candidate.get("level") not in SERVICE_LOG_ERROR_LEVELS
                            or not _scoped_candidate(candidate, window)
                        ):
                            raise ValueError("The trace ID does not come from an in-window error log.")
                        _require_observed_trace(report, lookup_index, summary["span_evidence_indexes"])
                        matches.append((candidate["trace_id"], call))
    except (AttributeError, IndexError, KeyError, OverflowError, TypeError, ValueError) as error:
        raise ValueError(f"Task {task_id} has invalid downstream evidence: {error}") from error
    if len(matches) != 1:
        raise ValueError(f"Task {task_id} does not confirm a unique downstream error at evidence index {index}.")
    trace_id, call = matches[0]
    service = call["downstream_service"]
    if not service:
        raise ValueError(f"Task {task_id} has no downstream service name at evidence index {index}.")
    return {
        "original_task_id": task_id, "trace_id": trace_id, "service": service,
        "caller_evidence_index": call["caller_evidence_index"], "downstream_evidence_index": index,
        "window_start": window.start.isoformat(), "window_end": window.end.isoformat(),
    }, window


def downstream_log_result(log: ServiceLogRead) -> DownstreamLogResult:
    if log["outcome"] != "observed":
        return "unavailable"
    if not log["scope_complete"]:
        return "partial"
    return "matched" if log["trace_log_records"] else "no_matches"


_RESULT_DESCRIPTIONS: dict[DownstreamLogResult, str] = {
    "unavailable": "The downstream log read was unavailable.",
    "partial": "The downstream log read provided partial coverage.",
    "matched": "The downstream log read returned records for the exact Trace ID.",
    "no_matches": "The downstream log query returned no matching records in this window.",
}


def run_downstream_log_check(scope: DownstreamLogScope, observe: Callable[[], ServiceLogRead]) -> DiagnosisReport:
    log, elapsed = measure_tool_call(observe)
    evidence: ServiceLogEvidence = {**log, "tool": "inspect_service_log"}
    result = downstream_log_result(log)
    return {
        "question": "Check logs for the confirmed downstream call.", "status": "undetermined",
        "conclusion": _RESULT_DESCRIPTIONS[result] + " The underlying cause remains undetermined.",
        "processing_correlation": None, "evidence": [evidence],
        "tool_calls": [tool_call_from_evidence(evidence, elapsed)],
        "downstream_log_check": {**scope, "result": result, "evidence_index": 0},
    }
