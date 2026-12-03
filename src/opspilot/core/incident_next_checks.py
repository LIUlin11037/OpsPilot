"""Suggest bounded, evidence-backed checks for a completed historical investigation."""

from datetime import datetime, timezone
from typing import TypeVar, cast

from opspilot.core.diagnosis import (
    DiagnosisReport, Evidence, NextCheck, NextCheckAction, NextCheckScope,
    ServiceLogEvidence, is_anomalous_trace_candidate, suggest_next_checks,
)
from opspilot.core.incident_window import timestamp_parts
from opspilot.core.trace_evidence import TraceLogCandidate, normalize_trace_id


MAX_INCIDENT_NEXT_CHECKS = 3
_HISTORICAL_TOOLS = {"inspect_service_log", "inspect_service_metrics"}
_HTTP_CHECKS: dict[int, tuple[NextCheckAction, str, str]] = {
    503: (
        "verify_upstream_availability",
        "Check the configured upstream's health, deployment events, and gateway connection errors near this time.",
        "An upstream health event or gateway response detail that explains the observed HTTP 503.",
    ),
    504: (
        "verify_upstream_timeout",
        "Compare request timing near this observation with the gateway's configured upstream timeout.",
        "Timing or a timeout event that identifies the waiting step of an affected request.",
    ),
}
_GAP_EXPECTATIONS: dict[NextCheckAction, str] = {
    "retry_read": "A fresh observation for the same source and scope or a specific timeout reason.",
    "verify_read_access": "A read-only query that can access this source for the selected scope.",
    "verify_source": "A successful read for the selected scope or a specific availability or configuration error.",
    "inspect_endpoint_logs": "A request or error record for the observed endpoint and time.",
}
_LIMIT_GUIDANCE = {
    "query_limit_exceeded": "Verify the query limit and use a supported time range or query step.",
    "log_too_large": "Check the export size limit and retrieve a smaller export covering the same incident window.",
}
_Item = TypeVar("_Item")


def _at(items: list[_Item], index: object) -> _Item | None:
    if type(index) is int and 0 <= index < len(items):
        return items[index]
    return None


def _window_evidence(item: Evidence, scope: NextCheckScope) -> bool:
    return (
        item["tool"] in _HISTORICAL_TOOLS and item.get("service") == scope["service"]
        and item.get("window_start") == scope["window_start"] and item.get("window_end") == scope["window_end"]
    )


def _in_window(candidate: TraceLogCandidate, scope: NextCheckScope) -> bool:
    try:
        start = timestamp_parts(scope["window_start"])
        end = timestamp_parts(scope["window_end"])
        if "timestamp_unix_nano" in candidate:
            epoch = datetime(1970, 1, 1, tzinfo=timezone.utc)
            bounds = [point - epoch for point, _ in (start, end)]
            first, last = [
                (delta.days * 86400 + delta.seconds) * 1_000_000_000 + delta.microseconds * 1000 for delta in bounds
            ]
            return first <= int(candidate["timestamp_unix_nano"]) <= last
        return start <= timestamp_parts(candidate["timestamp"]) <= end
    except (ValueError, OverflowError):
        return False


def _check(
    action: NextCheckAction, indexes: list[int], scope: NextCheckScope, description: str, expected: str,
) -> NextCheck:
    return {
        "action": action, "evidence_index": indexes[0], "evidence_indexes": indexes,
        "scope": scope, "description": description, "expected_observation": expected,
    }


def _source_check(legacy: NextCheck, indexes: list[int], scope: NextCheckScope, row: Evidence) -> NextCheck:
    action = legacy["action"]
    limit = _LIMIT_GUIDANCE.get(row.get("reason"))
    if limit:
        return _check(action, indexes, scope, limit, "A scoped read within the source's documented limit.")
    return _check(action, indexes, scope, legacy["description"], _GAP_EXPECTATIONS[action])


def _trace_checks(
    report: DiagnosisReport, scope: NextCheckScope, historical_indexes: set[int], legacy: dict[int, NextCheck],
) -> tuple[list[NextCheck], NextCheck | None]:
    details = report.get("incident_traces")
    if not details or details["log_evidence_index"] not in historical_indexes:
        return [], None
    log_index = cast(int, details["log_evidence_index"])
    rows = report["evidence"]
    log = cast(ServiceLogEvidence, rows[log_index])
    if log["tool"] != "inspect_service_log" or log["outcome"] != "observed":
        return [], None
    candidates = log.get("trace_candidates", {}).get("candidates", [])
    failures: dict[tuple[NextCheckAction, str], NextCheck] = {}
    partial = None
    historical = None
    for followup in details["followups"]:
        candidate = _at(candidates, followup["candidate_index"])
        lookup_index = followup.get("lookup_evidence_index")
        lookup = _at(rows, lookup_index)
        trace = followup.get("trace")
        if not candidate or not lookup or not trace or not is_anomalous_trace_candidate(candidate, log):
            continue
        trace_id = candidate["trace_id"]
        try:
            if normalize_trace_id(trace_id) != trace_id:
                continue
        except ValueError:
            continue
        if (
            trace["trace_id"] != trace_id or lookup["tool"] != "inspect_request_trace"
            or lookup.get("trace_id") != trace_id or "span_count" not in lookup or not _in_window(candidate, scope)
        ):
            continue
        span_indexes = trace["span_evidence_indexes"]
        spans = [_at(rows, index) for index in span_indexes]
        if lookup["span_count"] != len(span_indexes) or len(set(span_indexes)) != len(span_indexes) or any(
            span is None or span["tool"] != "inspect_request_trace"
            or span.get("trace_id") != trace_id or "span_id" not in span for span in spans
        ):
            continue
        request_scope: NextCheckScope = {**scope, "trace_id": trace_id}
        leading = [cast(int, lookup_index), log_index]
        failure = legacy.get(leading[0])
        if lookup["outcome"] != "observed" and failure and failure["action"] in _GAP_EXPECTATIONS:
            key = (failure["action"], lookup["source"].removesuffix(trace_id))
            if key not in failures:
                failures[key] = _source_check(failure, leading, request_scope, lookup)
            continue
        unresolved = [
            index for index, span in zip(span_indexes, spans) if span.get("status") in ("unknown", "unset")
        ]
        if trace["coverage"] != "linked" or unresolved:
            if partial is None:
                partial = _check(
                    "review_trace_gap", [*leading, *unresolved[:2]], request_scope,
                    "Use the exact request ID to inspect missing or unconfirmed steps in the historical trace.",
                    "A matching step, status, or timing record that clarifies where this request failed or waited.",
                )
            continue
        reported_errors = set(trace["leaf_error_evidence_indexes"])
        errors = [
            index for index, span in zip(span_indexes, spans) if index in reported_errors and span.get("status") == "error"
        ]
        if errors and historical is None:
            historical = _check(
                "inspect_historical_anomaly", [*leading, errors[0]], request_scope,
                "Review the recorded error step for this request in the original incident window.",
                "A matching error or dependency record that explains the failure at this step.",
            )
    return list(failures.values()), partial or historical


def suggest_incident_checks(report: DiagnosisReport) -> list[NextCheck]:
    incident = report["incident"]
    rows = report["evidence"]
    window: NextCheckScope = {
        "service": incident["service"], "window_start": incident["window_start"], "window_end": incident["window_end"],
    }
    legacy = {check["evidence_index"]: check for check in suggest_next_checks(rows)}
    historical_indexes = {
        index for index in incident["window_evidence_indexes"]
        if (row := _at(rows, index)) is not None and _window_evidence(row, window)
    }
    current_index = incident["current_evidence_index"]
    current = _at(rows, current_index)
    checks: list[NextCheck] = []
    if current and current["tool"] == "inspect_service_health":
        current_scope: NextCheckScope = {"service": window["service"], "observed_at": current["observed_at"]}
        status = current.get("http_status")
        if current["outcome"] == "observed" and status in _HTTP_CHECKS:
            action, description, expected = _HTTP_CHECKS[status]
            checks.append(_check(action, [current_index], current_scope, description, expected))
        elif current_index in legacy and legacy[current_index]["action"] in _GAP_EXPECTATIONS:
            checks.append(_source_check(legacy[current_index], [current_index], current_scope, current))

    gaps: dict[tuple, NextCheck] = {}
    for index in incident["unavailable_evidence_indexes"]:
        if index not in historical_indexes:
            continue
        item = rows[index]
        if item["tool"] == "inspect_service_log" and item["outcome"] == "observed":
            description = (
                "Check the log entry limit and retrieve the omitted part of the original window."
                if item.get("truncated") else
                "Check service attribution and log record validity in the original window."
            )
            expected = "Complete log coverage for this service and window, or a record identifying the remaining gap."
            check = _check("verify_log_coverage", [index], window, description, expected)
        elif index in legacy and legacy[index]["action"] in _GAP_EXPECTATIONS:
            check = _source_check(legacy[index], [index], window, item)
        else:
            continue
        key = (check["action"], item["tool"], item["source"], check["description"])
        if key in gaps:
            if index not in gaps[key]["evidence_indexes"]:
                gaps[key]["evidence_indexes"].append(index)
        else:
            gaps[key] = check
    checks.extend(gaps.values())

    if len(checks) < MAX_INCIDENT_NEXT_CHECKS and incident["window_status"] == "anomaly_observed":
        trace_failures, trace = _trace_checks(report, window, historical_indexes, legacy)
        checks.extend(trace_failures)
        gateway = report.get("gateway_failure_evidence")
        gateway_index = gateway["evidence_index"] if gateway and gateway["classifications"] else None
        anomalies = list(dict.fromkeys(
            index for index in incident["anomaly_evidence_indexes"]
            if index in historical_indexes and rows[index]["outcome"] == "observed"
            and (index == gateway_index or rows[index].get("error_count", 0) > 0 or rows[index].get("status_match_count", 0) > 0
                 or rows[index].get("threshold_exceeded") is True)
        ))
        if trace is not None:
            checks.append(trace)
        elif anomalies:
            checks.append(_check(
                "inspect_historical_anomaly", anomalies[:3], window,
                "Check the cited logs or metrics for this service in the original incident window.",
                "A scoped error or dependency record that explains how the observed anomaly began or changed.",
            ))
    return checks[:MAX_INCIDENT_NEXT_CHECKS]
