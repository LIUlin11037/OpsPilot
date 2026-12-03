"""Normalized evidence passed from trace sources to the diagnosis workflow."""

import re
from typing import Literal, TypedDict

_TRACE_ID = re.compile(r"(?:[0-9a-fA-F]{16}|[0-9a-fA-F]{32})")
TraceCoverage = Literal["linked", "incomplete", "not_found", "unavailable"]
TraceSpanStatus = Literal["ok", "error", "unset", "unknown"]
MAX_INCIDENT_TRACE_LOOKUPS = 3


def normalize_trace_id(value: str) -> str:
    if not _TRACE_ID.fullmatch(value) or int(value, 16) == 0:
        raise ValueError("Trace ID must contain 16 or 32 hexadecimal digits and be nonzero.")
    return value.lower().zfill(32)


class TraceSpan(TypedDict):
    trace_id: str
    span_id: str
    parent_span_id: str | None
    service: str | None
    operation: str | None
    kind: str
    start_time_unix_nano: int | None
    end_time_unix_nano: int | None
    status: TraceSpanStatus


class _RequestTraceReadFields(TypedDict):
    source: str
    observed_at: str
    outcome: Literal["observed", "missing", "timeout"]
    spans: list[TraceSpan]
    gaps: list[str]


class RequestTraceRead(_RequestTraceReadFields, total=False):
    reason: str


class _TraceLookupEvidenceFields(TypedDict):
    tool: Literal["inspect_request_trace"]
    source: str
    observed_at: str
    trace_id: str
    outcome: Literal["observed", "missing", "timeout"]
    span_count: int


class TraceLookupEvidence(_TraceLookupEvidenceFields, total=False):
    reason: str


class RequestSpanEvidence(TraceSpan):
    tool: Literal["inspect_request_trace"]
    source: str
    observed_at: str
    outcome: Literal["observed"]


ServiceCallOutcome = Literal["downstream_error_recorded", "caller_error_only", "downstream_unconfirmed"]
ServiceCallReason = Literal[
    "caller_service_unknown", "downstream_span_missing", "downstream_service_unconfirmed",
    "ambiguous_server_spans", "conflicting_server_spans", "cyclic_link", "downstream_status_unconfirmed",
]
ServiceCallAction = Literal["inspect_downstream_logs", "inspect_caller_logs", "verify_downstream_trace"]


class ServiceCallEvidence(TypedDict):
    outcome: ServiceCallOutcome
    reason: ServiceCallReason | None
    caller_service: str | None
    caller_status: TraceSpanStatus
    caller_evidence_index: int
    downstream_service: str | None
    downstream_status: TraceSpanStatus | None
    downstream_evidence_index: int | None
    caller_context_evidence_index: int | None
    suggested_check: ServiceCallAction


class ServiceCallSummary(TypedDict):
    calls: list[ServiceCallEvidence]
    omitted_count: int


class _RequestTraceSummaryFields(TypedDict):
    trace_id: str
    coverage: TraceCoverage
    span_evidence_indexes: list[int]
    leaf_error_evidence_indexes: list[int]
    upstream_error_evidence_indexes: list[int]
    missing_parent_span_ids: list[str]
    gaps: list[str]


class RequestTraceSummary(_RequestTraceSummaryFields, total=False):
    service_calls: ServiceCallSummary
    conflicted_receiver_parent_span_ids: list[str]


class _TraceLogCandidateFields(TypedDict):
    trace_id: str
    timestamp: str
    level: str


class TraceLogCandidate(_TraceLogCandidateFields, total=False):
    line_number: int
    loki_row: int
    timestamp_unix_nano: str
    http_status: int


class TraceLogSelection(TypedDict):
    candidates: list[TraceLogCandidate]
    missing_ids: int
    invalid_ids: int
    duplicate_rows: int
    over_limit: int


class _FollowedRequestFields(TypedDict):
    candidate_index: int


class FollowedRequest(_FollowedRequestFields, total=False):
    lookup_evidence_index: int
    trace: RequestTraceSummary
    skipped_reason: Literal["budget_exhausted", "lookup_limit_exhausted", "interruption_retry_exhausted"]


class IncidentTraceDetails(TypedDict):
    log_evidence_index: int | None
    max_lookups: int
    budget_seconds: float
    stop_reason: Literal[
        "logs_unavailable", "no_valid_trace_ids", "lookups_complete", "budget_exhausted", "interruption_retry_exhausted",
    ]
    followups: list[FollowedRequest]
