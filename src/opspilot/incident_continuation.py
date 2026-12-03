"""Plan and record an explicitly bounded continuation of a saved incident."""

from collections.abc import Callable, Sequence
from dataclasses import replace
from datetime import datetime, timezone
from pathlib import Path
from time import monotonic
from uuid import uuid4

from opspilot.connectors.loki import LokiConnector
from opspilot.core.diagnosis import (
    ContinuationAttempt, ContinuationCandidate, ContinuationPlan, ContinuationStop, DiagnosisReport,
    IncidentContinuation,
)
from opspilot.core.incident_window import parse_incident_window
from opspilot.downstream_log_check import resolve_downstream_log_scope, run_downstream_log_check
from opspilot.incident_comparison import incident_trace_context
from opspilot.task_store import StoredReport, load_report, save_report, update_continuation_report


def plan_continuation(
    original: StoredReport, connector: LokiConnector, allow_services: Sequence[str], max_reads: int, max_seconds: int,
) -> ContinuationPlan:
    if not 1 <= max_reads <= 3 or not 1 <= max_seconds <= 10:
        raise ValueError("--max-reads must be 1–3 and --max-seconds must be 1–10.")
    if not allow_services:
        raise ValueError("At least one --allow-service is required.")
    allowed = dict.fromkeys(allow_services)
    for service in allowed:
        connector.config.selector(service)
    incident = original.get("incident")
    if incident is None:
        raise ValueError(f"Task {original['task_id']} is not a historical incident investigation.")
    window = parse_incident_window(incident["window_start"], incident["window_end"])
    candidates: list[ContinuationCandidate] = []
    seen: set[tuple[str, str]] = set()
    selected = 0
    context = incident_trace_context(original)
    entries = [] if context is None else context["entries"]
    for entry in sorted(entries, key=lambda item: item["followup"]["candidate_index"]):
        trace_id = entry["candidate"]["trace_id"]
        followup = entry["followup"]
        summary = followup.get("trace")
        service_calls = None if summary is None else summary.get("service_calls")
        calls = [] if service_calls is None else service_calls["calls"]
        if not calls:
            candidates.append({
                "trace_id": trace_id, "decision": "unconfirmed",
                "reason": followup.get("skipped_reason") or entry["lookup_reason"] or "no_service_calls",
            })
        for call in calls:
            candidate: ContinuationCandidate = {
                "trace_id": trace_id, "decision": "unconfirmed", "caller_evidence_index": call["caller_evidence_index"],
            }
            candidates.append(candidate)
            service = call.get("downstream_service")
            if service:
                candidate["service"] = service
            downstream_index = call.get("downstream_evidence_index")
            if downstream_index is not None:
                candidate["downstream_evidence_index"] = downstream_index
            if call["outcome"] != "downstream_error_recorded" or not service or downstream_index is None:
                candidate["reason"] = call["outcome"]
                continue
            pair = service, trace_id
            if service not in allowed:
                candidate["decision"] = "service_not_allowed"
            elif pair in seen:
                candidate["decision"] = "duplicate"
            else:
                seen.add(pair)
                if selected >= max_reads:
                    candidate["decision"] = "read_limit"
                else:
                    scope, _ = resolve_downstream_log_scope(original, downstream_index)
                    if (scope["service"], scope["trace_id"]) != pair:
                        raise ValueError(f"Task {original['task_id']} has inconsistent downstream call scope.")
                    candidate.update(decision="selected", scope=scope, query=connector.trace_selector(*pair))
                    selected += 1
    return {
        "original_task_id": original["task_id"], "source": connector.config.endpoint,
        "tenant": connector.config.tenant, "allow_services": list(allowed), "max_reads": max_reads,
        "window_start": window.start.isoformat(), "window_end": window.end.isoformat(),
        "max_seconds": max_seconds, "timeout_seconds": connector.config.timeout_seconds,
        "max_entries": connector.config.max_entries, "candidates": candidates,
    }


def run_continuation(
    database: Path, connector: LokiConnector, plan: ContinuationPlan, announce: Callable[[str], None],
) -> StoredReport:
    selected = [
        (index, candidate["scope"])
        for index, candidate in enumerate(plan["candidates"])
        if candidate["decision"] == "selected"
    ]
    started = monotonic()
    deadline = started + plan["max_seconds"]
    bounded = replace(connector, deadline=deadline)
    progress: IncidentContinuation = {
        **plan, "attempts": [], "reads_used": 0, "elapsed_ms": 0, "stop_reason": "execution_incomplete",
    }
    report: DiagnosisReport = {
        "question": "Continue the historical incident with allowed downstream log reads.",
        "status": "undetermined", "conclusion": "Downstream log continuation is incomplete.",
        "processing_correlation": None, "evidence": [], "incident_continuation": progress,
    }
    task_id = save_report(database, report, timeout=plan["max_seconds"])["task_id"]

    def checkpoint(supplement: tuple[str, DiagnosisReport] | None = None) -> None:
        now = monotonic()
        progress["elapsed_ms"] = round((now - started) * 1000, 3)
        progress["reads_used"] = len(progress["attempts"])
        update_continuation_report(
            database, task_id, report, timeout=max(0, deadline - now), supplement=supplement,
        )

    stop: ContinuationStop = "no_eligible_candidates"
    if selected:
        stop = "read_limit" if any(item["decision"] == "read_limit" for item in plan["candidates"]) else "candidates_exhausted"
    try:
        announce(task_id)
        for index, scope in selected:
            window = parse_incident_window(scope["window_start"], scope["window_end"])
            remaining = deadline - monotonic()
            if remaining <= 0:
                stop = "time_limit"
                break
            attempt: ContinuationAttempt = {
                "candidate_index": index, "started_at": datetime.now(timezone.utc).isoformat(),
                "timeout_seconds": min(plan["timeout_seconds"], remaining),
            }
            progress["attempts"].append(attempt)
            checkpoint()
            if monotonic() >= deadline:
                progress["attempts"].pop()
                stop = "time_limit"
                break
            supplement = run_downstream_log_check(scope, lambda: bounded.inspect_window(
                window, scope["service"], trace_id=scope["trace_id"],
            ))
            details = supplement["downstream_log_check"]
            supplement_id = str(uuid4())
            attempt.update(task_id=supplement_id, result=details["result"], evidence_index=details["evidence_index"])
            evidence = supplement["evidence"][details["evidence_index"]]
            reason = evidence.get("reason")
            if reason is not None:
                attempt["reason"] = reason
            checkpoint((supplement_id, supplement))
            if monotonic() >= deadline:
                stop = "time_limit"
                break
            if details["result"] == "unavailable":
                stop = "source_unavailable"
                break
    except KeyboardInterrupt:
        stop = "interrupted"
        # Re-read committed progress before marking interruption. A commit may have succeeded.
        saved = load_report(database, task_id)
        if saved is not None:
            progress = saved["incident_continuation"]
            report["incident_continuation"] = progress
    progress["stop_reason"] = stop
    report["conclusion"] = f"Downstream log continuation stopped: {stop}."
    checkpoint()
    return {**report, "task_id": task_id}
