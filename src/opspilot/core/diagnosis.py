"""Evidence-driven workflow for the queue backlog case."""

from collections.abc import Callable
from datetime import datetime, timezone
from functools import partial
from operator import add
from time import perf_counter_ns
from typing import Annotated, Literal, Protocol, TypedDict, TypeVar

from langgraph.graph import END, START, StateGraph

from opspilot.core.gateway_evidence import GatewayFailureEvidence, GatewayLogEvent, GatewaySignals
from opspilot.core.incident_report import IncidentDetails
from opspilot.core.metrics import MetricRead
from opspilot.core.trace_evidence import (
    IncidentTraceDetails, RequestSpanEvidence, RequestTraceSummary, TraceLogCandidate, TraceLogSelection, TraceLookupEvidence,
)

UnavailableOutcome = Literal["timeout", "missing"]
ObservationOutcome = Literal["observed", UnavailableOutcome]
SERVICE_LOG_ERROR_LEVELS = frozenset({"ERROR", "CRITICAL", "FATAL"})
TRACE_LOG_LEVELS = SERVICE_LOG_ERROR_LEVELS | {"TRACE", "DEBUG", "INFO", "NOTICE", "WARN", "WARNING", "ALERT", "EMERGENCY", "UNKNOWN"}
TRACE_LOG_ERROR_CODE_PATTERN = r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,63}"
ToolName = Literal[
    "inspect_queue", "inspect_consumer", "inspect_processing", "inspect_target_trace",
    "inspect_service_health", "inspect_dependency_health", "inspect_consumer_endpoint",
    "inspect_service_log", "inspect_service_metrics", "inspect_request_trace",
]
ProcessingResult = Literal["succeeded", "failed"]
ProcessingCorrelation = Literal["matched", "not_in_sample", "unknown"]
DiagnosisStatus = Literal[
    "no_backlog_observed", "no_failure_observed", "consumer_stopped", "undetermined"
]


class Observation(TypedDict):
    source: str
    observed_at: str


class QueueEvidenceFields(Observation):
    tool: Literal["inspect_queue"]
    outcome: Literal["observed"]
    pending_messages: int
    sampled_pending_message_ids: list[str]


class QueueEvidence(QueueEvidenceFields, total=False):
    registered_consumers: int | None
    unacknowledged_messages: int | None


class ConsumerEvidence(Observation):
    tool: Literal["inspect_consumer"]
    outcome: Literal["observed"]
    running: bool


class ProcessingEvidence(Observation):
    tool: Literal["inspect_processing"]
    outcome: Literal["observed"]
    result: ProcessingResult
    message_id: str | None


class EmptyProcessingEvidenceFields(Observation):
    tool: Literal["inspect_processing"]
    outcome: Literal["observed"]
    row_count: Literal[0]
    reason: Literal["record_not_found", "message_not_found"]


class EmptyProcessingEvidence(EmptyProcessingEvidenceFields, total=False):
    http_status: int


class UnavailableEvidence(Observation):
    tool: ToolName
    outcome: UnavailableOutcome


class UnavailableQueueEvidence(UnavailableEvidence, total=False):
    """Queue reads may preserve independently observed counts."""

    registered_consumers: int | None
    unacknowledged_messages: int | None


class HealthReadFields(Observation):
    outcome: ObservationOutcome
    health: Literal["healthy", "unhealthy", "unknown"]


class HealthRead(HealthReadFields, total=False):
    http_status: int
    mysql_error_code: int
    reason: str


class HealthEvidence(HealthRead):
    tool: Literal["inspect_service_health", "inspect_dependency_health", "inspect_consumer_endpoint"]


class ServiceLogReadFields(Observation):
    outcome: ObservationOutcome
    window_start: str
    window_end: str


class _TraceLogRecordFields(TypedDict):
    timestamp: str
    loki_row: int
    level: str


class TraceLogRecord(_TraceLogRecordFields, total=False):
    error_code: str


class LogFieldCount(TypedDict):
    valid: int
    missing: int
    invalid: int


class ServiceLogRead(ServiceLogReadFields, total=False):
    error_count: int
    anomaly_status_codes: list[int]
    status_match_count: int
    reason: str
    trace_candidates: TraceLogSelection
    service: str
    matched_entries: int
    unscoped_entries: int
    log_backend: Literal["loki"]
    service_label: str
    tenant: str | None
    scope_complete: bool
    received_entries: int
    invalid_entries: int
    malformed_streams: int
    out_of_scope_entries: int
    truncated: bool
    log_gaps: list[str]
    http_status: int
    gateway_log_events: list[GatewayLogEvent]
    trace_log_records: list[TraceLogRecord]
    json_fields: dict[str, list[str]]
    json_field_counts: dict[str, LogFieldCount]


class ServiceLogEvidence(ServiceLogRead):
    tool: Literal["inspect_service_log"]


def is_anomalous_trace_candidate(candidate: TraceLogCandidate, log: ServiceLogRead) -> bool:
    if candidate.get("level") in SERVICE_LOG_ERROR_LEVELS:
        return True
    status, row = candidate.get("http_status"), candidate.get("loki_row")
    codes = log.get("anomaly_status_codes")
    received, retained = log.get("received_entries"), log.get("matched_entries")
    matched = log.get("status_match_count")
    return (
        log.get("log_backend") == "loki" and type(status) is int and 400 <= status <= 599
        and isinstance(codes, list) and any(type(code) is int and code == status for code in codes)
        and type(row) is int and type(received) is int and 1 <= row <= received
        and isinstance(candidate.get("timestamp_unix_nano"), str)
        and type(matched) is int and type(retained) is int and 0 < matched <= retained <= received
    )


class _MetricEvidenceFields(MetricRead):
    tool: Literal["inspect_service_metrics"]
    trigger: str


class MetricEvidence(_MetricEvidenceFields, total=False):
    threshold_exceeded: bool


class TraceEvidenceFields(Observation):
    tool: Literal["inspect_target_trace"]
    checkpoint: str
    outcome: ObservationOutcome
    origin: str


class TraceEvidence(TraceEvidenceFields, total=False):
    duration_ms: float
    branch: str
    consumer: str
    status: str
    row_count: int
    message_id: str
    expected_recipient_listed: bool | None
    recorded_at: str
    sent_at: str
    acknowledged_at: str
    reason: str
    mysql_error_code: int
    http_status: int
    pending_messages: int | None
    unacknowledged_messages: int | None
    registered_consumers: int | None


ProcessingRead = ProcessingEvidence | EmptyProcessingEvidence | UnavailableEvidence


Evidence = (
    QueueEvidence | ConsumerEvidence | ProcessingRead |
    TraceEvidence | HealthEvidence | ServiceLogEvidence | MetricEvidence | TraceLookupEvidence | RequestSpanEvidence
)


class _ToolCallFields(TypedDict):
    tool: ToolName
    outcome: ObservationOutcome
    duration_ms: float


class ToolCall(_ToolCallFields, total=False):
    source: str


CheckCondition = Literal[
    "service_unhealthy", "service_unhealthy_or_unknown",
    "service_unhealthy_or_unknown_or_log_errors", "queue_activity",
    "queue_activity_or_unavailable", "exact_message_after_service_issue",
    "scoped_error_trace_id", "scoped_anomaly_trace_id",
]


class _PlannedCheckFields(TypedDict):
    tool: ToolName
    when: Literal["always"] | CheckCondition
    count: int


class PlannedMetricQuery(TypedDict):
    name: str
    metric: str
    unit: str
    threshold: float


class PlannedCheck(_PlannedCheckFields, total=False):
    sources: list[str]
    service: str
    queries: list[PlannedMetricQuery]
    window_seconds: int
    step_seconds: int
    timeout_seconds: float
    evaluation_start: str
    method: Literal["GET"]
    max_response_bytes: int
    max_spans: int
    total_timeout_seconds: float
    log_backend: Literal["loki"]
    selector: str
    tenant: str | None
    window_start: str
    window_end: str
    max_entries: int
    request_entry_limit: int
    gateway_signals: GatewaySignals
    anomaly_status_codes: list[int]
    json_fields: dict[str, list[str]]


class _SkippedCheckFields(TypedDict):
    tool: ToolName
    when: CheckCondition


class SkippedCheck(_SkippedCheckFields, total=False):
    source: str
    query_name: str


class QueueTool(Protocol):
    def inspect_queue(self) -> QueueEvidence | UnavailableQueueEvidence: ...


class HealthTool(Protocol):
    @property
    def endpoint(self) -> str: ...

    def inspect_health(self) -> HealthRead: ...


def read_health(tool: HealthTool) -> HealthRead:
    try:
        return tool.inspect_health()
    except OSError as error:
        timed_out = isinstance(error, TimeoutError)
        return {
            "source": tool.endpoint,
            "observed_at": datetime.now(timezone.utc).isoformat(),
            "outcome": "timeout" if timed_out else "missing",
            "health": "unknown",
            "reason": "request_timeout" if timed_out else "transport_error",
        }


class DiagnosticTools(QueueTool, Protocol):
    def inspect_consumer(self) -> ConsumerEvidence | UnavailableEvidence: ...


class ProcessingTool(Protocol):
    def inspect_processing(self) -> ProcessingRead: ...


class TargetProcessingTool(ProcessingTool, Protocol):
    def inspect_processing(
        self, *, message_id: str | None = None
    ) -> ProcessingRead: ...


class DiagnosisReportFields(TypedDict):
    question: str
    status: DiagnosisStatus
    conclusion: str
    processing_correlation: ProcessingCorrelation | None
    evidence: list[Evidence]


BranchStatus = Literal["observed", "not_observed", "unknown"]


class TargetTraceSummary(TypedDict):
    environment: str | None
    vhost: str | None
    entity_id: int | str
    message_id: str | None
    branches: dict[str, BranchStatus]


NextCheckAction = Literal[
    "retry_read",
    "verify_read_access",
    "verify_source",
    "verify_lookup",
    "inspect_endpoint_logs",
    "inspect_consumer_health",
    "inspect_processing_logs",
    "verify_upstream_availability",
    "verify_upstream_timeout",
    "verify_log_coverage",
    "review_trace_gap",
    "inspect_historical_anomaly",
]


class _NextCheckFields(TypedDict):
    action: NextCheckAction
    evidence_index: int
    description: str


class _CheckScopeFields(TypedDict):
    service: str


class NextCheckScope(_CheckScopeFields, total=False):
    observed_at: str
    window_start: str
    window_end: str
    trace_id: str


class NextCheck(_NextCheckFields, total=False):
    evidence_indexes: list[int]
    scope: NextCheckScope
    expected_observation: str


DiagnosisWorkflow = Literal["http_health", "queue", "target_trace", "investigation", "request_trace"]
RequestedCheck = Literal["check_consumer_health", "check_dependencies", "check_service_log", "check_metrics"]


class DiagnosisRouteFields(TypedDict):
    workflow: DiagnosisWorkflow
    matched_terms: list[str]


class ModelRoutingEvidence(TypedDict):
    model: str
    request_data: list[str]
    elapsed_ms: float
    input_tokens: int | None
    output_tokens: int | None


class DiagnosisRoute(DiagnosisRouteFields, total=False):
    selected_by: Literal[
        "message_id", "delivery_id", "voter_id", "entity_id", "workflow", "qualified_model", "incident_window", "trace_id"
    ] | RequestedCheck
    model: ModelRoutingEvidence


class InvestigationBudget(TypedDict):
    max_steps: int
    max_seconds: float


class DiagnosisPlanFields(TypedDict):
    question: str
    routing: DiagnosisRoute
    scope: dict[str, str | int]
    checks: list[PlannedCheck]


class DiagnosisPlan(DiagnosisPlanFields, total=False):
    budget: InvestigationBudget


class InvestigationDecision(TypedDict):
    tool: ToolName
    reason: str
    evidence_indexes: list[int]


InvestigationStopReason = Literal["service_healthy", "checks_complete", "step_budget_exhausted", "time_budget_exhausted"]


class InvestigationDetails(TypedDict):
    budget: InvestigationBudget
    decisions: list[InvestigationDecision]
    stop_reason: InvestigationStopReason
    elapsed_ms: float
    conflicting_evidence_indexes: list[int]


class DownstreamLogScope(TypedDict):
    original_task_id: str
    caller_evidence_index: int
    downstream_evidence_index: int
    trace_id: str
    service: str
    window_start: str
    window_end: str


DownstreamLogResult = Literal["matched", "no_matches", "partial", "unavailable"]


class DownstreamLogDetails(DownstreamLogScope):
    result: DownstreamLogResult
    evidence_index: int


class ContinuationCandidateFields(TypedDict):
    trace_id: str
    decision: Literal["selected", "unconfirmed", "service_not_allowed", "duplicate", "read_limit"]


class ContinuationCandidate(ContinuationCandidateFields, total=False):
    service: str
    caller_evidence_index: int
    downstream_evidence_index: int
    reason: str
    scope: DownstreamLogScope
    query: str


class ContinuationPlan(TypedDict):
    original_task_id: str
    source: str
    tenant: str | None
    window_start: str
    window_end: str
    allow_services: list[str]
    max_reads: int
    max_seconds: int
    timeout_seconds: float
    max_entries: int
    candidates: list[ContinuationCandidate]


class ContinuationAttemptFields(TypedDict):
    candidate_index: int
    started_at: str
    timeout_seconds: float


class ContinuationAttempt(ContinuationAttemptFields, total=False):
    task_id: str
    result: DownstreamLogResult
    evidence_index: int
    reason: str


ContinuationStop = Literal[
    "execution_incomplete", "interrupted", "no_eligible_candidates", "candidates_exhausted",
    "read_limit", "time_limit", "source_unavailable",
]


class IncidentContinuation(ContinuationPlan):
    attempts: list[ContinuationAttempt]
    reads_used: int
    elapsed_ms: float
    stop_reason: ContinuationStop


class DiagnosisReport(DiagnosisReportFields, total=False):
    tool_calls: list[ToolCall]
    skipped_checks: list[SkippedCheck]
    requested_message_id: str
    target_trace: TargetTraceSummary
    next_checks: list[NextCheck]
    routing: DiagnosisRoute
    planned_scope: dict[str, str | int]
    planned_checks: list[PlannedCheck]
    investigation: InvestigationDetails
    incident: IncidentDetails
    gateway_failure_evidence: GatewayFailureEvidence
    request_trace: RequestTraceSummary
    incident_traces: IncidentTraceDetails
    downstream_log_check: DownstreamLogDetails
    incident_continuation: IncidentContinuation
    previous_task_id: str


_NEXT_CHECK_DESCRIPTIONS: dict[NextCheckAction, str] = {
    "retry_read": "Collect a fresh read for the same scope and compare it with this observation.",
    "verify_read_access": "Verify that the configured read-only account can access this source.",
    "verify_source": "Verify the configured source and its availability before repeating the read.",
    "verify_lookup": "Verify the lookup keys and expected scope, then inspect the matching records.",
    "inspect_endpoint_logs": "Read request and error logs for this endpoint around the observation time.",
    "inspect_consumer_health": "Review consumer service health and read recent subscription logs.",
    "inspect_processing_logs": "Read logs for the observed processing attempt to verify its error and message ID.",
}


def _next_check_action(evidence: Evidence) -> NextCheckAction | None:
    if evidence["outcome"] == "timeout":
        return "retry_read"
    if evidence["outcome"] == "missing":
        if evidence.get("reason") in ("access_denied", "authentication_failed", "credentials_unconfigured"):
            return "verify_read_access"
        return "verify_source"
    if evidence.get("scope_complete") is False:
        return "verify_source"
    if evidence.get("health") == "unhealthy":
        return "inspect_endpoint_logs"
    if evidence.get("reason") == "ambiguous_rows":
        return "verify_lookup"
    if evidence.get("row_count") == 0:
        return "retry_read" if "branch" in evidence else "verify_lookup"
    pending = evidence.get("pending_messages")
    if evidence.get("running") is False or (
        isinstance(pending, int) and pending > 0 and evidence.get("registered_consumers") == 0
    ):
        return "inspect_consumer_health"
    if evidence.get("result") == "failed":
        return "inspect_processing_logs"
    return None


def suggest_next_checks(evidence: list[Evidence]) -> list[NextCheck]:
    checks: list[NextCheck] = []
    for index, item in enumerate(evidence):
        action = _next_check_action(item)
        if action is not None:
            checks.append({
                "action": action,
                "evidence_index": index,
                "description": _NEXT_CHECK_DESCRIPTIONS[action],
            })
    return checks


class DiagnosisInput(TypedDict):
    question: str


class DiagnosisState(DiagnosisInput, total=False):
    requested_message_id: str
    queue: QueueEvidence | UnavailableQueueEvidence
    consumer: ConsumerEvidence | UnavailableEvidence
    consumer_health: HealthEvidence
    processing: ProcessingRead
    queue_activity_checks: list[SkippedCheck]
    tool_calls: Annotated[list[ToolCall], add]
    report: DiagnosisReport


def _after_queue(state: DiagnosisState) -> Literal["inspect_consumer", "report"]:
    queue = state["queue"]
    if queue["outcome"] == "observed" and queue["pending_messages"] > 0:
        return "inspect_consumer"
    return "report"


def _has_queue_activity(state: DiagnosisState) -> bool:
    queue = state["queue"]
    if queue["outcome"] == "observed" and queue["pending_messages"] > 0:
        return True
    return queue["outcome"] != "timeout" and (queue.get("unacknowledged_messages") or 0) > 0


def _after_consumer(state: DiagnosisState) -> Literal["inspect_processing", "report"]:
    consumer = state["consumer"]
    if consumer["outcome"] == "observed" and consumer["running"]:
        return "inspect_processing"
    return "report"


def _describe_failure(outcome: UnavailableOutcome) -> str:
    return "timed out" if outcome == "timeout" else "returned no data"


def _correlate_processing(
    queue: QueueEvidence | UnavailableQueueEvidence,
    processing: ProcessingRead,
) -> ProcessingCorrelation:
    if queue["outcome"] != "observed" or processing["outcome"] != "observed":
        return "unknown"

    sampled_ids = queue.get("sampled_pending_message_ids")
    message_id = processing.get("message_id")
    if not sampled_ids or not message_id:
        return "unknown"
    if message_id in sampled_ids:
        return "matched"
    return "not_in_sample"


def _conclude_queue_snapshot(
    queue: QueueEvidence | UnavailableQueueEvidence,
) -> tuple[DiagnosisStatus, str]:
    acknowledgement = ""
    unacknowledged = queue.get("unacknowledged_messages")
    if unacknowledged is not None:
        acknowledgement = (
            f" The count of delivered messages awaiting acknowledgement is {unacknowledged}."
        )
    elif queue["outcome"] == "observed" and "unacknowledged_messages" in queue:
        acknowledgement = " The unacknowledged message count is unavailable."

    registered = queue.get("registered_consumers")
    registration = (
        f" The broker reports a registered consumer count of {registered}."
        if registered is not None else ""
    )
    if queue["outcome"] != "observed":
        if queue["outcome"] == "missing" and (unacknowledged is not None or registered is not None):
            return "undetermined", (
                f"The pending message count is unavailable.{acknowledgement}{registration}"
            )
        failure = _describe_failure(queue["outcome"])
        return "undetermined", f"Queue inspection {failure}. Queue depth is unknown."

    pending = queue["pending_messages"]
    if pending <= 0:
        return (
            "no_backlog_observed",
            f"No pending messages were observed in the queue.{acknowledgement}",
        )

    registration = registration or " The registered consumer count is unavailable."
    return "undetermined", (
        f"The broker reports a pending message count of {pending}.{acknowledgement}"
        f"{registration} The cause of the backlog is undetermined."
    )


def _processing_summary(
    processing: ProcessingRead,
    correlation: ProcessingCorrelation | None,
    *,
    targeted: bool = False,
) -> str:
    if processing["outcome"] != "observed":
        failure = _describe_failure(processing["outcome"])
        if targeted:
            return f"Processing lookup for the requested message {failure}."
        return f"Processing inspection {failure}."

    if processing.get("row_count") == 0:
        scope = " for the requested message" if targeted else ""
        return f"Processing lookup{scope} succeeded and returned zero matching records."
    subject = "The latest processing attempt"
    if targeted:
        subject = f"{subject} for the requested message"
    detail = f"{subject} {processing['result']}."
    if correlation == "matched":
        return f"{detail} Its message ID matches a sampled pending message."
    if correlation == "not_in_sample":
        return f"{detail} Its message ID was absent from the pending-message sample."
    return f"{detail} Message correlation is unknown."


def _conclude_without_consumer(
    state: DiagnosisState, correlation: ProcessingCorrelation | None
) -> tuple[DiagnosisStatus, str]:
    status, conclusion = _conclude_queue_snapshot(state["queue"])
    health = state.get("consumer_health")
    if health is not None:
        conclusion += f" Consumer endpoint health is {health['health']}."

    processing = state.get("processing")
    if processing is not None:
        detail = _processing_summary(
            processing, correlation, targeted="requested_message_id" in state
        )
        conclusion = f"{conclusion} {detail}"
    return status, conclusion


def _conclude(
    state: DiagnosisState, correlation: ProcessingCorrelation | None
) -> tuple[DiagnosisStatus, str]:
    consumer = state.get("consumer")
    if consumer is None:
        return _conclude_without_consumer(state, correlation)

    if consumer["outcome"] != "observed":
        failure = _describe_failure(consumer["outcome"])
        return "undetermined", (
            f"The queue has pending messages. Consumer inspection {failure}, "
            "so the cause of the backlog is undetermined."
        )

    if not consumer["running"]:
        return (
            "consumer_stopped",
            "The queue has pending messages and the consumer is stopped.",
        )

    detail = _processing_summary(state["processing"], correlation)
    return "undetermined", (
        "The queue has pending messages and the consumer is running. "
        f"{detail} The cause of the backlog is undetermined."
    )


def _write_report(state: DiagnosisState) -> dict[str, DiagnosisReport]:
    queue = state["queue"]
    processing = state.get("processing")
    correlation = (
        _correlate_processing(queue, processing) if processing is not None else None
    )
    status, conclusion = _conclude(state, correlation)
    report: DiagnosisReport = {
        "question": state["question"],
        "status": status,
        "conclusion": conclusion,
        "processing_correlation": correlation,
        "evidence": [queue],
        "tool_calls": state["tool_calls"],
    }
    if "requested_message_id" in state:
        report["requested_message_id"] = state["requested_message_id"]
    consumer = state.get("consumer")
    if consumer is not None:
        report["evidence"].append(consumer)
    if "consumer_health" in state:
        report["evidence"].append(state["consumer_health"])
    if processing is not None:
        report["evidence"].append(processing)
    called_tools = {call["tool"] for call in state["tool_calls"]}
    skipped = [
        check for check in state.get("queue_activity_checks", []) if check["tool"] not in called_tools
    ]
    if skipped:
        report["skipped_checks"] = skipped
    report["next_checks"] = suggest_next_checks(report["evidence"])
    return {"report": report}


ToolResult = TypeVar("ToolResult")


def measure_tool_call(tool: Callable[[], ToolResult]) -> tuple[ToolResult, float]:
    started_ns = perf_counter_ns()
    result = tool()
    return result, (perf_counter_ns() - started_ns) / 1_000_000


def tool_call_from_evidence(evidence: Evidence, duration_ms: float) -> ToolCall:
    return {
        "tool": evidence["tool"], "outcome": evidence["outcome"],
        "duration_ms": duration_ms, "source": evidence["source"],
    }


def _inspect(
    state_field: Literal["queue", "consumer", "consumer_health", "processing"],
    tool: Callable[[], Evidence],
    _state: DiagnosisState,
) -> dict[str, Evidence | list[ToolCall]]:
    evidence, duration_ms = measure_tool_call(tool)
    return {state_field: evidence, "tool_calls": [tool_call_from_evidence(evidence, duration_ms)]}


def _read_consumer_health(tool: HealthTool) -> HealthEvidence:
    return {**read_health(tool), "tool": "inspect_consumer_endpoint"}


def _queue_graph(tool: QueueTool) -> StateGraph:
    graph = StateGraph(DiagnosisState)
    graph.add_node("inspect_queue", partial(_inspect, "queue", tool.inspect_queue))
    graph.add_node("report", _write_report)
    graph.add_edge(START, "inspect_queue")
    graph.add_edge("report", END)
    return graph


def _add_processing_node(
    graph: StateGraph, inspect: Callable[[], ProcessingRead]
) -> None:
    graph.add_node(
        "inspect_processing", partial(_inspect, "processing", inspect)
    )
    graph.add_edge("inspect_processing", "report")


def run_queue_diagnosis(
    question: str,
    tool: QueueTool,
    processing_tool: TargetProcessingTool | None = None,
    *,
    message_id: str | None = None,
    consumer_health_tool: HealthTool | None = None,
    check_consumer_health: bool = False,
) -> DiagnosisReport:
    if message_id is not None and (not message_id.strip() or processing_tool is None):
        raise ValueError("A nonempty message ID requires a configured processing source.")
    if check_consumer_health and consumer_health_tool is None:
        raise ValueError("An explicit consumer health check requires a configured endpoint.")

    graph = _queue_graph(tool)
    activity_checks: list[SkippedCheck] = []
    state: DiagnosisState = {"question": question, "queue_activity_checks": activity_checks}
    processing_step = "report"
    if processing_tool is not None:
        inspect_processing = processing_tool.inspect_processing
        if message_id is not None:
            state["requested_message_id"] = message_id
            inspect_processing = partial(inspect_processing, message_id=message_id)
        else:
            activity_checks.append({"tool": "inspect_processing", "when": "queue_activity"})
        _add_processing_node(graph, inspect_processing)
        processing_step = "inspect_processing"

    active_step = processing_step
    inactive_step = processing_step if message_id is not None else "report"
    if consumer_health_tool is not None:
        graph.add_node(
            "inspect_consumer_endpoint",
            partial(_inspect, "consumer_health", partial(_read_consumer_health, consumer_health_tool)),
        )
        if check_consumer_health and processing_step != inactive_step:
            graph.add_conditional_edges(
                "inspect_consumer_endpoint", _has_queue_activity, {True: processing_step, False: inactive_step},
            )
        else:
            graph.add_edge("inspect_consumer_endpoint", processing_step)
        active_step = "inspect_consumer_endpoint"
        if check_consumer_health:
            inactive_step = active_step
        else:
            activity_checks.insert(0, {
                "tool": "inspect_consumer_endpoint", "when": "queue_activity",
                "source": consumer_health_tool.endpoint,
            })

    if active_step == inactive_step:
        graph.add_edge("inspect_queue", active_step)
    else:
        graph.add_conditional_edges(
            "inspect_queue", _has_queue_activity, {True: active_step, False: inactive_step},
        )
    return graph.compile().invoke(state)["report"]


def run_diagnosis(
    question: str, tools: DiagnosticTools, processing_tool: ProcessingTool
) -> DiagnosisReport:
    graph = _queue_graph(tools)
    graph.add_node(
        "inspect_consumer", partial(_inspect, "consumer", tools.inspect_consumer)
    )
    _add_processing_node(graph, processing_tool.inspect_processing)
    graph.add_conditional_edges("inspect_queue", _after_queue)
    graph.add_conditional_edges("inspect_consumer", _after_consumer)
    return graph.compile().invoke({"question": question})["report"]
