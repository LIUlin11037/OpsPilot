"""Describe errors and gaps at verified service boundaries in a single request."""

from collections import defaultdict

from opspilot.core.trace_evidence import (
    ServiceCallAction, ServiceCallEvidence, ServiceCallOutcome, ServiceCallReason, ServiceCallSummary, TraceSpan,
)


MAX_SERVICE_CALLS = 3
_OUTCOME_PRIORITY: dict[ServiceCallOutcome, int] = {
    "downstream_error_recorded": 0,
    "caller_error_only": 1,
    "downstream_unconfirmed": 2,
}
_SUGGESTED_CHECKS: dict[ServiceCallOutcome, ServiceCallAction] = {
    "downstream_error_recorded": "inspect_downstream_logs",
    "caller_error_only": "inspect_caller_logs",
    "downstream_unconfirmed": "verify_downstream_trace",
}
IndexedSpan = tuple[int, TraceSpan]


def cyclic_span_ids(parents: dict[str, str | None]) -> set[str]:
    checked: set[str] = set()
    loops: set[str] = set()
    for span_id in parents:
        cursor: str | None = span_id
        path: dict[str, int] = {}
        while cursor is not None and cursor in parents and cursor not in checked and cursor not in path:
            path[cursor] = len(path)
            cursor = parents[cursor]
        if cursor is not None and cursor in path:
            loops.update(list(path)[path[cursor]:])
        checked.update(path)
    return loops


def _receiver(
    caller: TraceSpan, candidates: list[IndexedSpan], cyclic: set[str], disputed_receivers: set[str],
) -> tuple[IndexedSpan | None, ServiceCallReason | None]:
    if caller["span_id"] in cyclic:
        return None, "cyclic_link"
    if not caller["service"]:
        return None, "caller_service_unknown"
    if caller["span_id"] in disputed_receivers:
        return None, "conflicting_server_spans"
    if not candidates:
        return None, "downstream_span_missing"
    if len(candidates) != 1:
        return None, "ambiguous_server_spans"
    (receiver,) = candidates
    service = receiver[1]["service"]
    if not service or service == caller["service"]:
        return None, "downstream_service_unconfirmed"
    return receiver, None


def _caller_error_context(caller: TraceSpan, parent: IndexedSpan | None, cyclic: set[str]) -> int | None:
    if not parent or caller["status"] == "ok" or not caller["service"] or caller["span_id"] in cyclic:
        return None
    index, span = parent
    if (
        span["span_id"] not in cyclic and span["kind"] == "server"
        and span["service"] == caller["service"] and span["status"] == "error"
    ):
        return index
    return None


def summarize_service_calls(
    spans: list[IndexedSpan], cyclic: set[str], disputed_receivers: set[str],
) -> ServiceCallSummary | None:
    by_id = {span["span_id"]: (index, span) for index, span in spans}
    servers: dict[str, list[IndexedSpan]] = defaultdict(list)
    for index, span in spans:
        parent = span["parent_span_id"]
        if parent is not None and span["kind"] == "server":
            servers[parent].append((index, span))

    calls: list[ServiceCallEvidence] = []
    for index, caller in spans:
        if caller["kind"] != "client":
            continue
        receiver, reason = _receiver(caller, servers.get(caller["span_id"], []), cyclic, disputed_receivers)
        downstream_index, downstream = receiver if receiver is not None else (None, None)
        downstream_status = downstream["status"] if downstream is not None else None
        context = None
        outcome: ServiceCallOutcome = "downstream_unconfirmed"
        if downstream_status == "error":
            outcome = "downstream_error_recorded"
        elif downstream_status == "ok" and caller["status"] == "error":
            outcome = "caller_error_only"
        elif downstream_status in (None, "unknown", "unset"):
            if caller["status"] != "error":
                parent = caller["parent_span_id"]
                context = _caller_error_context(caller, by_id.get(parent) if parent is not None else None, cyclic)
                if context is None:
                    continue
            if downstream is not None:
                reason = "downstream_status_unconfirmed"
        else:
            continue
        calls.append({
            "outcome": outcome, "reason": reason, "caller_service": caller["service"], "caller_status": caller["status"],
            "caller_evidence_index": index, "downstream_service": downstream["service"] if downstream is not None else None,
            "downstream_status": downstream_status, "downstream_evidence_index": downstream_index,
            "caller_context_evidence_index": context,
            "suggested_check": _SUGGESTED_CHECKS[outcome],
        })
    if not calls:
        return None
    calls.sort(key=lambda call: _OUTCOME_PRIORITY[call["outcome"]])
    return {"calls": calls[:MAX_SERVICE_CALLS], "omitted_count": max(0, len(calls) - MAX_SERVICE_CALLS)}
