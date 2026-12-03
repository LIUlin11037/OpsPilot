"""Render saved diagnoses and report comparisons as Markdown."""

import re
from collections import Counter
from collections.abc import Mapping
from html import escape
from typing import cast

from opspilot.core.diagnosis import CheckCondition, Evidence, PlannedCheck, ServiceLogEvidence, ToolCall, TraceLogRecord
from opspilot.target_preflight import PreflightReport
from opspilot.core.gateway_evidence import GatewayFailureEvidence
from opspilot.core.incident_window import timestamp_parts
from opspilot.core.trace_evidence import IncidentTraceDetails, RequestTraceSummary
from opspilot.incident_comparison import IncidentComparison, IncidentObservation, IndexedWindowEvidence
from opspilot.incident_review import IncidentReview
from opspilot.report_comparison import (
    EndpointChange,
    EndpointIssue,
    HealthComparison,
    QueueComparison,
    VotingComparison,
)
from opspilot.task_store import StoredReport

_MARKDOWN = re.compile(r"([\\`*_\[\]|~])")
_ROUTE_BASES = {
    "message_id": "Requested message ID",
    "delivery_id": "Requested delivery ID",
    "voter_id": "Requested voter ID",
    "entity_id": "Requested entity ID",
    "workflow": "Explicit workflow",
    "qualified_model": "Qualified model suggestion",
    "check_consumer_health": "--check-consumer-health",
    "check_dependencies": "--check-dependencies",
    "check_service_log": "--check-service-log",
    "check_metrics": "--check-metrics",
    "incident_window": "Requested incident window",
    "trace_id": "Requested Trace ID",
}
_SCOPE_LABELS = {
    "service_url": "Service URL",
    "service": "Service",
    "incident_start": "Incident start",
    "incident_end": "Incident end",
    "queue_source": "Queue source",
    "queue": "Queue",
    "vhost": "Virtual host",
    "message_id": "Message ID",
    "delivery_id": "Delivery ID",
    "voter_id": "Voter ID",
    "entity_id": "Entity ID",
    "environment": "Environment",
    "snapshot_source": "Snapshot source",
    "trace_id": "Trace ID",
    "trace_source": "Trace source",
}
_PLAN_CONDITIONS = {
    "always": "Always",
    "service_unhealthy": "Service unhealthy",
    "service_unhealthy_or_unknown": "Service unhealthy or unknown",
    "service_unhealthy_or_unknown_or_log_errors": "Service unhealthy or unknown, or service log errors observed",
    "queue_activity": "Pending or unacknowledged messages observed",
    "queue_activity_or_unavailable": "Queue activity observed or queue read unavailable",
    "exact_message_after_service_issue": "Exact message ID supplied and service unhealthy or unknown",
    "scoped_error_trace_id": "Distinct Trace ID in a scoped error log",
    "scoped_anomaly_trace_id": "Distinct Trace ID in a scoped error log or matching HTTP status record",
}
_INVESTIGATION_REASONS = {
    "configured_service": "Configured starting endpoint",
    "service_unhealthy": "Service health check reported an issue",
    "service_health_unknown": "Service health could not be established",
    "queue_activity": "Queue activity was observed",
    "queue_read_unavailable": "Queue read was unavailable",
    "exact_message_after_service_issue": "Exact message ID supplied and service unhealthy or unknown",
}
_VOTING_FIELDS = {
    "branches.queued_vote": "Redis queue status",
    "branches.stored_vote": "PostgreSQL record status",
    "queued_vote.outcome": "Redis query outcome",
    "queued_vote.row_count": "Redis matching rows",
    "queued_vote.reason": "Redis reason",
    "stored_vote.outcome": "PostgreSQL query outcome",
    "stored_vote.row_count": "PostgreSQL matching rows",
    "stored_vote.reason": "PostgreSQL reason",
}
_WINDOW_RELATIONS = {
    "same_window": "Same historical window",
    "overlap": "Overlapping historical windows",
    "after_window_later": "Follow-up window is later",
    "after_window_earlier": "Follow-up window is earlier",
}
_GATEWAY_FAILURE_LABELS = {
    "upstream_connect_failure": "Upstream connection failure",
    "upstream_timeout": "Upstream timeout",
}
_WINDOW_LIMITATIONS = {
    "before_missing": "Baseline observation absent",
    "after_missing": "Follow-up observation absent",
    "before_unavailable": "Baseline observation unavailable",
    "after_unavailable": "Follow-up observation unavailable",
    "before_scope_incomplete": "Baseline scope incomplete",
    "after_scope_incomplete": "Follow-up scope incomplete",
    "different_configuration": "Different configurations",
    "different_window_length": "Different window lengths for raw log counts",
}
_EVIDENCE_FIELDS = {
    "health": "Health",
    "error_count": "Error-level entries",
    "anomaly_status_codes": "Configured HTTP anomaly statuses",
    "status_match_count": "Entries matching configured HTTP statuses",
    "json_fields": "JSON field mappings",
    "json_field_counts": "JSON field counts",
    "window_start": "Window start",
    "window_end": "Window end",
    "evaluation_start": "First metric evaluation time",
    "matched_entries": "Matched service log entries",
    "unscoped_entries": "Log entries without service attribution",
    "log_backend": "Log backend",
    "service_label": "Service label",
    "scope_complete": "Complete log coverage",
    "received_entries": "Received log entries",
    "invalid_entries": "Invalid log entries",
    "malformed_streams": "Malformed log streams",
    "out_of_scope_entries": "Out-of-scope log entries",
    "truncated": "Log entries truncated",
    "log_gaps": "Log coverage gaps",
    "query_name": "Query",
    "service": "Service",
    "unit": "Unit",
    "trigger": "Trigger",
    "threshold": "Threshold",
    "threshold_exceeded": "Threshold exceeded",
    "sample_count": "Samples",
    "expected_sample_count": "Expected evaluation points",
    "metric_coverage_complete": "Complete metric coverage",
    "latest_sample_at": "Latest sample at",
    "latest_value": "Latest value",
    "peak_value": "Peak value",
    "status": "State",
    "span_id": "Span ID",
    "parent_span_id": "Parent span ID",
    "operation": "Operation",
    "kind": "Span kind",
    "start_time_unix_nano": "Start (Unix ns)",
    "end_time_unix_nano": "End (Unix ns)",
    "span_count": "Matching spans",
    "pending_messages": "Pending messages",
    "unacknowledged_messages": "Unacknowledged messages",
    "registered_consumers": "Registered consumers",
    "running": "Consumer running",
    "result": "Processing result",
    "message_id": "Message ID",
    "sampled_pending_message_ids": "Sampled pending IDs",
    "consumer": "Consumer",
    "row_count": "Matching rows",
    "expected_recipient_listed": "Expected recipient listed",
    "attempted_at": "Attempted at",
    "recorded_at": "Recorded at",
    "sent_at": "Sent at",
    "acknowledged_at": "Acknowledged at",
    "duration_ms": "Read duration (ms)",
    "reason": "Reason",
    "mysql_error_code": "MySQL error code",
    "http_status": "HTTP status",
}


def _value(value: object) -> str:
    if value is None:
        return "Unavailable"
    if isinstance(value, bool):
        return "Yes" if value else "No"
    if isinstance(value, list):
        return ", ".join(_value(item) for item in value) or "Empty"
    text = escape(" ".join(str(value).split()), quote=False)
    return _MARKDOWN.sub(r"\\\1", text)


def render_target_preflight_markdown(report: PreflightReport) -> str:
    lines = ["# OpsPilot target preflight", "", f"- **Mode** {_value(report['mode'])}"]
    labels = {"readable": "Readable", "empty": "Readable, no samples", "partial": "Partial coverage",
              "unavailable": "Unavailable", "skipped": "Skipped", "planned": "Planned"}
    for result in report["checks"]:
        lines.extend(["", f"## {_value(result['check'])}", "", f"- **Status** {labels[result['status']]}",
                      f"- **Configuration** {_value(result['config_field'])}"])
        if "source" in result:
            lines.append(f"- **Source** {_value(result['source'])}")
        for label, key in (("Scope", "scope"), ("Observations", "observations")):
            details = result.get(key)
            if isinstance(details, dict) and details:
                values = [f"{_value(name)} = {_value(value)}" for name, value in details.items() if value is not None]
                lines.append(f"- **{label}** {', '.join(values)}")
        for label, key in (("Observed at", "observed_at"), ("Reason", "reason"), ("Next step", "next_step")):
            if key in result:
                lines.append(f"- **{label}** {_value(result[key])}")
    return "\n".join(lines) + "\n"


def _evidence_details(item: Mapping[str, object]) -> str:
    details = ", ".join(
        f"{label} {_value(item[key])}" for key, label in _EVIDENCE_FIELDS.items() if key in item
    )
    if item.get("tenant") is not None:
        details += f", Loki tenant {_value(item['tenant'])}"
    if item.get("scope_complete") is False and "matched_entries" in item:
        details += ", partial log counts"
    return details


def _comparison_observation(
    observation: Mapping[str, object] | None, skipped_when: CheckCondition | None = None,
) -> str:
    if observation is None:
        if skipped_when is not None:
            condition = _value(_PLAN_CONDITIONS.get(skipped_when, skipped_when))
            return f"Skipped because the condition was unmet ({condition})"
        return "No observation recorded"
    details = _evidence_details({key: value for key, value in observation.items() if value is not None})
    outcome = f"Outcome {_value(observation['outcome'])}"
    return f"{outcome}, {details}" if details else outcome


def _endpoint_change_lines(changes: list[EndpointChange]) -> list[str]:
    if not changes:
        return ["No changes in recorded endpoint observations."]
    lines = [
        "| Role | Endpoint | Occurrence | Baseline | Follow-up |",
        "| --- | --- | ---: | --- | --- |",
    ]
    for change in changes:
        before = _comparison_observation(change["before"], change.get("before_skipped_when"))
        after = _comparison_observation(change["after"], change.get("after_skipped_when"))
        lines.append(
            f"| {change['role'].capitalize()} | {_value(change['source'])} | "
            f"{change['occurrence']} | {before} | {after} |"
        )
    return lines


def _endpoint_issue_lines(issues: list[EndpointIssue]) -> list[str]:
    if not issues:
        return []
    lines = [
        "", "## Unchanged endpoint issues", "",
        "| Role | Endpoint | Occurrence | Observation in both reports |",
        "| --- | --- | ---: | --- |",
    ]
    for issue in issues:
        lines.append(
            f"| {issue['role'].capitalize()} | {_value(issue['source'])} | {issue['occurrence']} | "
            f"{_comparison_observation(issue['observation'])} |"
        )
    return lines


def render_voting_comparison_markdown(comparison: VotingComparison) -> str:
    target = comparison["target"]
    lines = [
        "# OpsPilot voting report comparison",
        "",
        f"- **Environment** {_value(target['environment'])}",
        f"- **Voter ID** {_value(target['voter_id'])}",
        f"- **Baseline task ID** {_value(comparison['before_task_id'])}",
        f"- **Follow-up task ID** {_value(comparison['after_task_id'])}",
        "",
    ]
    if not comparison["changes"]:
        lines.append("No changes in recorded voting observations.")
    else:
        lines.extend(["| Observation | Baseline | Follow-up |", "| --- | --- | --- |"])
        for change in comparison["changes"]:
            label = _VOTING_FIELDS.get(change["field"], change["field"])
            lines.append(f"| {_value(label)} | {_value(change['before'])} | {_value(change['after'])} |")
    return "\n".join(lines) + "\n"


def render_queue_comparison_markdown(comparison: QueueComparison) -> str:
    lines = [
        "# OpsPilot queue report comparison",
        "",
        f"- **Queue source** {_value(comparison['queue_source'])}",
        f"- **Baseline task ID** {_value(comparison['before_task_id'])}",
        f"- **Follow-up task ID** {_value(comparison['after_task_id'])}",
        "",
        "## Queue observation changes",
        "",
    ]
    if comparison["changes"]:
        lines.extend([
            "| Observation | Baseline | Follow-up |",
            "| --- | --- | --- |",
        ])
        for change in comparison["changes"]:
            field = change["field"].removeprefix("queue.")
            label = "Outcome" if field == "outcome" else _EVIDENCE_FIELDS.get(field, field)
            lines.append(
                f"| {_value(label)} | {_value(change['before'])} | {_value(change['after'])} |"
            )
    else:
        lines.append("No changes in recorded queue observations.")
    if "consumer_health_changes" in comparison:
        lines.extend(["", "## Consumer endpoint changes", ""])
        lines.extend(_endpoint_change_lines(comparison["consumer_health_changes"]))
    lines.extend(_endpoint_issue_lines(comparison.get("unchanged_endpoint_issues", [])))
    processing = comparison.get("message_processing")
    if processing is not None:
        lines.extend([
            "",
            "## Message processing",
            "",
            f"- **Message ID** {_value(processing['message_id'])}",
            f"- **Processing source** {_value(processing['source'])}",
            "",
            "| Baseline | Follow-up |",
            "| --- | --- |",
            f"| {_comparison_observation(processing['before'])} | {_comparison_observation(processing['after'])} |",
        ])
    return "\n".join(lines) + "\n"


def render_health_comparison_markdown(comparison: HealthComparison) -> str:
    lines = [
        "# OpsPilot health report comparison",
        "",
        f"- **Service URL** {_value(comparison['service_url'])}",
        f"- **Baseline task ID** {_value(comparison['before_task_id'])}",
        f"- **Follow-up task ID** {_value(comparison['after_task_id'])}",
        f"- **Baseline diagnosis status** {_value(comparison['before_status'])}",
        f"- **Follow-up diagnosis status** {_value(comparison['after_status'])}",
        "",
    ]
    lines.extend(_endpoint_change_lines(comparison["changes"]))
    lines.extend(_endpoint_issue_lines(comparison.get("unchanged_endpoint_issues", [])))
    if "service_log_changes" in comparison:
        lines.extend(["", "## Service log changes", ""])
        changes = comparison["service_log_changes"]
        if changes:
            lines.extend(["| Source | Baseline | Follow-up |", "| --- | --- | --- |"])
            for change in changes:
                lines.append(
                    f"| {_value(change['source'])} | {_comparison_observation(change['before'])} | "
                    f"{_comparison_observation(change['after'])} |"
                )
        else:
            lines.append("No changes in recorded service log observations.")
    if "metric_comparisons" in comparison:
        lines.extend([
            "", "## Metric observations", "",
            "| Service | Query | Baseline | Follow-up |", "| --- | --- | --- | --- |",
        ])
        for pair in comparison["metric_comparisons"]:
            before, after = pair["before"], pair["after"]
            lines.append(
                f"| {_value(before['service'])} | {_value(before['query_name'])} | "
                f"{_comparison_observation(before)} | {_comparison_observation(after)} |"
            )
    return "\n".join(lines) + "\n"


def _planned_check_lines(checks: list[PlannedCheck], calls: list[ToolCall] | None) -> list[str]:
    has_sources = any(check.get("sources") for check in checks)
    source_header = "Source | " if has_sources else ""
    source_separator = "--- | " if has_sources else ""
    lines = [
        "", "## Planned checks", "",
        f"| Tool | {source_header}When | Configured calls | Recorded calls |",
        f"| --- | {source_separator}--- | ---: | ---: |",
    ]
    recorded_counts = Counter(call["tool"] for call in calls or ())
    recorded_sources = Counter((call["tool"], call["source"]) for call in calls or () if "source" in call)
    unscoped_tools = {call["tool"] for call in calls or () if "source" not in call}
    for check in checks:
        tool = check["tool"]
        condition = _value(_PLAN_CONDITIONS.get(check["when"], check["when"]))
        sources = check.get("sources")
        if sources:
            configured_sources = Counter(sources)
            if len(configured_sources) == 1:
                configured_sources[sources[0]] = check["count"]
            for source, count in configured_sources.items():
                recorded = recorded_sources[tool, source] if calls is not None and tool not in unscoped_tools else None
                if calls is not None and check["when"] in ("scoped_error_trace_id", "scoped_anomaly_trace_id"):
                    recorded = recorded_counts[tool]
                lines.append(f"| {_value(tool)} | {_value(source)} | {condition} | {count} | {_value(recorded)} |")
        else:
            source_cell = " | " if has_sources else ""
            recorded = recorded_counts[tool] if calls is not None else None
            lines.append(f"| {_value(tool)} | {source_cell}{condition} | {check['count']} | {_value(recorded)} |")
    return lines


def _window_observation_text(observation: IndexedWindowEvidence | None) -> str:
    if observation is None:
        return "No saved observation"
    evidence = observation["evidence"]
    return (
        f"Evidence {observation['evidence_index']}, {_value(evidence['source'])}, "
        f"{_value(evidence['outcome'])}, {_evidence_details(evidence)}"
    )


def _comparison_trace_lines(side: IncidentObservation) -> list[str]:
    lines = ["", f"### Task {_value(side['task_id'])}", ""]
    traces = side["trace_followups"]
    if traces is None:
        return [*lines, "No trace follow-ups recorded."]
    lines += [
        f"- **Log evidence index** {_value(traces['log_evidence_index'])}",
        f"- **Stop reason** {_value(traces['stop_reason'])}",
    ]
    if traces["entries"]:
        location = "Loki result row" if "loki_row" in traces["entries"][0]["candidate"] else "Log line"
        lines += [
            "", f"| Trace ID | {location} | Lookup index | Span indexes | Coverage or skip | Gaps |",
            "| --- | ---: | ---: | --- | --- | --- |",
        ]
    for entry in traces["entries"]:
        candidate, followup = entry["candidate"], entry["followup"]
        trace = followup.get("trace")
        result = trace["coverage"] if trace else followup.get("skipped_reason")
        gaps = list(trace["gaps"]) if trace else []
        if entry["lookup_reason"] and entry["lookup_reason"] not in gaps:
            gaps.append(entry["lookup_reason"])
        lines.append(
            f"| {_value(candidate['trace_id'])} | {_value(candidate.get('loki_row', candidate.get('line_number')))} | "
            f"{_value(followup.get('lookup_evidence_index'))} | "
            f"{_value(trace['span_evidence_indexes'] if trace else [])} | {_value(result)} | {_value(gaps)} |"
        )
    return lines


def _gateway_comparison_summary(gateway: GatewayFailureEvidence | None) -> tuple[str, str, str, str]:
    if gateway is None:
        return "Not recorded", "—", "—", "—"
    evidence = f"Evidence {gateway['evidence_index']}"
    if gateway["coverage"] == "unavailable":
        return "Log read unavailable", evidence, "Unavailable", "Unavailable"
    complete = gateway["coverage"] == "complete"
    coverage = "Complete log coverage" if complete else "Partial log coverage"
    counts = ", ".join(
        f"{_GATEWAY_FAILURE_LABELS[group['category']]} ({group['count']} "
        f"{'record' if group['count'] == 1 else 'records'})"
        for group in gateway["classifications"]
    )
    if not counts:
        counts = "No matches in covered logs" if complete else "No matches in available logs"
    return coverage, evidence, counts, str(gateway["unknown_count"])


def _comparison_gateway_lines(before: IncidentObservation, after: IncidentObservation) -> list[str]:
    baseline = before.get("gateway_failure_evidence")
    followup = after.get("gateway_failure_evidence")
    if baseline is None and followup is None:
        return []
    lines = [
        "", "## Gateway failure evidence", "",
        f"| Observation | Baseline {_value(before['task_id'])} | Follow-up {_value(after['task_id'])} |",
        "| --- | --- | --- |",
    ]
    fields = ("Coverage", "Historical log reference", "Classifications", "Logs with unknown classification")
    for label, left, right in zip(fields, _gateway_comparison_summary(baseline), _gateway_comparison_summary(followup)):
        lines.append(f"| {label} | {left} | {right} |")
    samples = []
    for task, gateway in ((before["task_id"], baseline), (after["task_id"], followup)):
        if gateway is None:
            continue
        for group in gateway["classifications"]:
            label = _GATEWAY_FAILURE_LABELS[group["category"]]
            for item in group["samples"]:
                utc, remainder = timestamp_parts(item["timestamp"])
                utc_time = utc.isoformat(timespec="microseconds").removesuffix("+00:00") + remainder.ljust(3, "0") + "+00:00"
                samples.append(
                    f"| {_value(task)} | {label} | {gateway['evidence_index']} | {item['loki_row']} | "
                    f"{utc_time} | {item['status']} | {_value(item['markers'])} | "
                    f"{_value(item.get('trace_id'))} |"
                )
    if samples:
        lines.extend([
            "", "| Task | Classification | Log evidence index | Loki result row | Sample UTC time | HTTP | Markers | Trace ID |",
            "| --- | --- | ---: | ---: | --- | ---: | --- | --- |", *samples,
        ])
    return lines


def render_incident_comparison_markdown(comparison: IncidentComparison) -> str:
    before, after = comparison["before"], comparison["after"]
    lines = [
        "# OpsPilot incident window comparison", "",
        f"- **Service** {_value(comparison['service'])}",
        f"- **HTTP probe** {_value(comparison['service_url'])}",
        f"- **Window relation** {_WINDOW_RELATIONS[comparison['window_relation']]}",
        "", "Evidence indexes refer to the task in their own column.", "",
        f"| Observation | Baseline {_value(before['task_id'])} | Follow-up {_value(after['task_id'])} |",
        "| --- | --- | --- |",
    ]
    baseline_http, followup_http = before["current_http"], after["current_http"]
    lines.append(
        f"| Current HTTP | Evidence {baseline_http['evidence_index']}, {_evidence_details(baseline_http['evidence'])} | "
        f"Evidence {followup_http['evidence_index']}, {_evidence_details(followup_http['evidence'])} |"
    )
    lines.append(
        f"| HTTP observed at | {_value(baseline_http['evidence']['observed_at'])} | "
        f"{_value(followup_http['evidence']['observed_at'])} |"
    )
    for field, label in (
        ("window_start", "Historical start"), ("window_end", "Historical end"),
        ("window_status", "Historical status"), ("anomaly_evidence_indexes", "Anomaly evidence indexes"),
        ("unavailable_evidence_indexes", "Incomplete evidence indexes"), ("stop_reason", "Stop reason"),
    ):
        lines.append(f"| {label} | {_value(before['window'][field])} | {_value(after['window'][field])} |")
    lines.extend([
        "", "## Historical observations", "",
        "| Check | Baseline | Follow-up | Comparison |", "| --- | --- | --- | --- |",
    ])
    for pair in comparison["observations"]:
        limitations = ", ".join(_WINDOW_LIMITATIONS[item] for item in pair["limitations"])
        lines.append(
            f"| {_value(pair['name'])} | {_window_observation_text(pair['before'])} | "
            f"{_window_observation_text(pair['after'])} | {limitations or 'Comparable'} |"
        )
    lines.extend(_comparison_gateway_lines(before, after))
    lines.extend(["", "## Request trace follow-ups"])
    lines.extend(_comparison_trace_lines(before))
    lines.extend(_comparison_trace_lines(after))
    return "\n".join(lines) + "\n"


def _call_side(service: str | None, status: str | None, index: int | None) -> str:
    return "Unconfirmed" if index is None else f"{_value(service)} ({_value(status)}, evidence {index})"


def _service_call_lines(trace: RequestTraceSummary) -> list[str]:
    summary = trace.get("service_calls")
    if summary is None:
        return []
    outcomes = {
        "downstream_error_recorded": "Downstream error recorded",
        "caller_error_only": "Caller recorded an error, downstream recorded OK",
        "downstream_unconfirmed": "Downstream unconfirmed",
    }
    reasons = {
        "caller_service_unknown": "Caller service is missing",
        "downstream_span_missing": "No direct server span was returned",
        "downstream_service_unconfirmed": "A distinct receiving service could not be confirmed",
        "ambiguous_server_spans": "Multiple direct server span candidates",
        "conflicting_server_spans": "Conflicting records for a possible receiving span",
        "cyclic_link": "Cyclic span links",
        "downstream_status_unconfirmed": "Receiving span status is unconfirmed",
    }
    checks = {
        "inspect_downstream_logs": "Read downstream logs for this Trace ID near the recorded span time.",
        "inspect_caller_logs": "Read caller logs for this Trace ID and check where the caller observed the error.",
        "verify_downstream_trace": "Check trace coverage for this call using the same Trace ID.",
    }
    lines = [
        "", f"### Service call evidence for {_value(trace['trace_id'])}", "",
        "| Caller | Receiving service | Recorded result | Caller error context | Suggested read-only check |",
        "| --- | --- | --- | --- | --- |",
    ]
    for call in summary["calls"]:
        caller = _call_side(call["caller_service"], call["caller_status"], call["caller_evidence_index"])
        downstream = _call_side(call["downstream_service"], call["downstream_status"], call["downstream_evidence_index"])
        result = outcomes[call["outcome"]]
        if call["reason"] is not None:
            result += f" ({reasons[call['reason']]})"
        context = call["caller_context_evidence_index"]
        reference = f"Evidence {context}" if context is not None else "—"
        lines.append(f"| {caller} | {downstream} | {result} | {reference} | {checks[call['suggested_check']]} |")
    if summary["omitted_count"]:
        lines.extend(["", f"Additional relevant calls omitted: {summary['omitted_count']}."])
    return lines


def _incident_trace_lines(details: IncidentTraceDetails, evidence: list[Evidence]) -> list[str]:
    index = details["log_evidence_index"]
    lines = [
        "", "## Request trace follow-ups", "",
        f"- **Service log evidence index** {_value(index)}",
        f"- **Budget** {details['max_lookups']} lookups, {details['budget_seconds']:g} seconds",
        f"- **Stop reason** {_value(details['stop_reason'])}",
    ]
    if index is None:
        return lines
    selection = cast(ServiceLogEvidence, evidence[index]).get("trace_candidates")
    if selection is None:
        return lines
    status_codes = evidence[index].get("anomaly_status_codes")
    missing_label = "Anomaly rows without an ID" if status_codes else "Error rows without an ID"
    lines.extend([
        f"- **{missing_label}** {selection['missing_ids']}",
        f"- **Invalid IDs** {selection['invalid_ids']}",
        f"- **Duplicate rows** {selection['duplicate_rows']}",
        f"- **Distinct IDs beyond the limit** {selection['over_limit']}",
    ])
    if details["followups"]:
        location = "Loki result row" if evidence[index].get("log_backend") == "loki" else "Log line"
        time_label = "Log time and signal" if status_codes else "Error time"
        lines.extend([
            "", f"| Trace ID | {location} | {time_label} | Lookup index | Span indexes | Error indexes | Upstream error indexes | Coverage or skip | Gaps |",
            "| --- | ---: | --- | ---: | --- | --- | --- | --- | --- |",
        ])
    for followup in details["followups"]:
        candidate = selection["candidates"][followup["candidate_index"]]
        trace = followup.get("trace")
        row = candidate.get("loki_row", candidate.get("line_number"))
        observation = _value(candidate['timestamp'])
        if "http_status" in candidate:
            observation += f" · {_value(candidate['level'])}, HTTP {_value(candidate['http_status'])}"
        prefix = f"| {_value(candidate['trace_id'])} | {_value(row)} | {observation} |"
        if trace is None:
            lines.append(f"{prefix} | | | | {_value(followup['skipped_reason'])} | |")
            continue
        lines.append(
            f"{prefix} {followup['lookup_evidence_index']} | {_value(trace['span_evidence_indexes'])} | "
            f"{_value(trace['leaf_error_evidence_indexes'])} | {_value(trace['upstream_error_evidence_indexes'])} | "
            f"{_value(trace['coverage'])} | {_value(trace['gaps'])} |"
        )
    for followup in details["followups"]:
        trace = followup.get("trace")
        if trace is not None:
            lines.extend(_service_call_lines(trace))
    return lines


def _gateway_failure_lines(gateway: GatewayFailureEvidence) -> list[str]:
    lines = [
        "", "## Gateway failure evidence", "",
        f"- **Historical log evidence index** {gateway['evidence_index']}",
        f"- **Log coverage** {_value(gateway['coverage'])}",
    ]
    if gateway["coverage"] == "unavailable":
        return [*lines, "- The log read did not establish a gateway failure classification."]
    lines.append(f"- **Logs with unknown classification** {gateway['unknown_count']}")
    if not gateway["classifications"]:
        return [*lines, "- No configured failure markers were confirmed in the available log records."]
    lines.extend([
        "", "| Classification | Matching log records | Sample UTC time | Loki result row | HTTP | Markers | Trace ID |",
        "| --- | ---: | --- | ---: | ---: | --- | --- |",
    ])
    for category in gateway["classifications"]:
        for item in category["samples"]:
            lines.append(
                f"| {_value(_GATEWAY_FAILURE_LABELS.get(category['category'], category['category']))} | {category['count']} | "
                f"{_value(item['timestamp'])} | {item['loki_row']} | {item['status']} | "
                f"{_value(item['markers'])} | {_value(item.get('trace_id'))} |"
            )
    return lines


def _append_trace_log_rows(lines: list[str], records: list[TraceLogRecord]) -> None:
    if not records:
        return
    lines.extend(["", "| UTC time | Loki result row | Level | Error code |", "| --- | ---: | --- | --- |"])
    for record in records:
        if type(record["loki_row"]) is not int or record["loki_row"] < 1:
            raise ValueError("Invalid Loki result row number.")
        lines.append(
            f"| {_value(record['timestamp'])} | {record['loki_row']} | {_value(record['level'])} | "
            f"{_value(record.get('error_code'))} |"
        )


def render_incident_review_markdown(review: IncidentReview) -> str:
    lines = ["", "## Downstream log checks", ""]
    checks = review["downstream_log_checks"]
    invalid = review["invalid_downstream_log_checks"]
    if not checks:
        lines.append("No valid downstream log checks." if invalid else "No downstream log checks saved.")
    for check in checks:
        lines.extend([
            f"### Task {_value(check['task_id'])}", "",
            f"- **Result** {_value(check['result'])}",
            f"- **Downstream service** {_value(check['service'])}",
            f"- **Trace ID** {_value(check['trace_id'])}",
            f"- **Historical window** {_value(check['window_start'])} to {_value(check['window_end'])}",
            f"- **Original caller and downstream evidence** {check['caller_evidence_index']}, {check['downstream_evidence_index']}",
            f"- **Supplemental log evidence** {check['evidence_index']}",
            f"- **Source** {_value(check['source'])}",
            f"- **Service label** {_value(check['service_label'])}",
            f"- **Observed at** {_value(check['observed_at'])}",
        ])
        if check["tenant"] is not None:
            lines.append(f"- **Tenant** {_value(check['tenant'])}")
        if "json_fields" in check:
            lines.append(f"- **JSON field mappings** {_value(check['json_fields'])}")
        if check["reason"] is not None:
            lines.append(f"- **Read reason** {_value(check['reason'])}")
        if check["log_gaps"]:
            lines.append(f"- **Coverage gaps** {_value(check['log_gaps'])}")
        _append_trace_log_rows(lines, check["trace_log_records"])
        lines.append("")
    if invalid:
        lines.append("Saved downstream log checks excluded because their evidence could not be verified.")
        lines.append("")
        lines.extend(f"- {_value(check['task_id'])}" for check in invalid)
    return render_markdown(review["original"]) + "\n".join(lines).rstrip("\n") + "\n"


def render_markdown(report: StoredReport) -> str:
    lines = [
        "# OpsPilot diagnosis report",
        "",
        f"- **Task ID** {_value(report['task_id'])}",
        f"- **Question** {_value(report['question'])}",
        f"- **Status** {_value(report['status'])}",
        f"- **Conclusion** {_value(report['conclusion'])}",
    ]
    if "previous_task_id" in report:
        lines.append(f"- **Previous task ID** {_value(report['previous_task_id'])}")
    correlation = report.get("processing_correlation")
    routing = report.get("routing")
    if routing is not None:
        lines.append(f"- **Selected workflow** {_value(routing['workflow'])}")
        basis = _ROUTE_BASES.get(routing.get("selected_by", ""))
        if basis is not None:
            lines.append(f"- **Selection basis** {basis}")
        if routing["matched_terms"]:
            lines.append(f"- **Matched terms** {_value(routing['matched_terms'])}")
        if "model" in routing:
            model = routing["model"]
            lines.append(f"- **Routing model** {_value(model['model'])}")
            lines.append(f"- **Data sent for routing** {_value(model['request_data'])}")
    if correlation is not None:
        lines.append(f"- **Message correlation** {_value(correlation)}")
    if "requested_message_id" in report:
        lines.append(f"- **Requested message ID** {_value(report['requested_message_id'])}")

    downstream_check = report.get("downstream_log_check")
    if downstream_check is not None:
        index = downstream_check["evidence_index"]
        caller = downstream_check["caller_evidence_index"]
        downstream = downstream_check["downstream_evidence_index"]
        if any(type(value) is not int or value < 0 for value in (index, caller, downstream)) or index >= len(report["evidence"]):
            raise ValueError("Invalid downstream log evidence indexes.")
        evidence = report["evidence"][index]
        if (
            evidence["tool"] != "inspect_service_log" or evidence.get("log_backend") != "loki"
            or any(evidence.get(field) != downstream_check[field] for field in ("service", "window_start", "window_end"))
        ):
            raise ValueError("Supplemental log evidence does not match the downstream log scope.")
        lines.extend([
            "", "## Downstream log check", "",
            f"- **Original task ID** {_value(downstream_check['original_task_id'])}",
            f"- **Original caller and downstream evidence** {caller}, {downstream}",
            f"- **Trace ID** {_value(downstream_check['trace_id'])}",
            f"- **Downstream service** {_value(downstream_check['service'])}",
            f"- **Historical window** {_value(downstream_check['window_start'])} to "
            f"{_value(downstream_check['window_end'])}",
            f"- **Result** {_value(downstream_check['result'])}",
            f"- **Supplemental log evidence** {index}",
        ])
        _append_trace_log_rows(lines, evidence.get("trace_log_records", []))

    continuation = report.get("incident_continuation")
    if continuation is not None:
        lines.extend([
            "", "## Incident continuation", "",
            f"- **Original task ID** {_value(continuation['original_task_id'])}",
            f"- **Loki source** {_value(continuation['source'])}",
            f"- **Loki tenant** {_value(continuation['tenant'])}",
            f"- **Historical window** {_value(continuation['window_start'])} to {_value(continuation['window_end'])}",
            f"- **Allowed services** {_value(continuation['allow_services'])}",
            f"- **Reads charged** {_value(continuation['reads_used'])} / {_value(continuation['max_reads'])}",
            f"- **Time** {_value(continuation['elapsed_ms'])} ms / {_value(continuation['max_seconds'])} s",
            f"- **Stop reason** {_value(continuation['stop_reason'])}",
            "", "### Candidates", "",
        ])
        if not continuation["candidates"]:
            lines.append("No saved trace candidates.")
        for index, candidate in enumerate(continuation["candidates"]):
            indexes = [
                _value(candidate[key]) for key in ("caller_evidence_index", "downstream_evidence_index")
                if key in candidate
            ]
            refs = f" · original evidence {', '.join(indexes)}" if indexes else ""
            reason = f" · {_value(candidate['reason'])}" if "reason" in candidate else ""
            lines.append(
                f"- {index} · {_value(candidate.get('service', 'unknown service'))} · "
                f"{_value(candidate['trace_id'])} · {_value(candidate['decision'])}{reason}{refs}"
            )
        if continuation["attempts"]:
            lines.extend(["", "### Attempts", ""])
        for attempt in continuation["attempts"]:
            item = (
                f"- Candidate {_value(attempt['candidate_index'])} · {_value(attempt['started_at'])} · "
                f"timeout up to {attempt['timeout_seconds']:.3f} s · "
            )
            if "task_id" in attempt:
                item += (
                    f"{_value(attempt['result'])} · task {_value(attempt['task_id'])}, "
                    f"evidence {_value(attempt['evidence_index'])}"
                )
                if "reason" in attempt:
                    item += f" · {_value(attempt['reason'])}"
            else:
                item += "Outcome unknown. No supplemental report was committed."
            lines.append(item)

    planned_scope = report.get("planned_scope")
    if planned_scope:
        lines.extend(["", "## Planned scope", ""])
        lines.extend(
            f"- **{_value(_SCOPE_LABELS.get(key, key))}** {_value(value)}"
            for key, value in planned_scope.items()
        )

    trace = report.get("target_trace")
    if trace is not None:
        lines.extend([
            "", "## Target trace", "",
            f"- **Environment** {_value(trace['environment'])}",
            f"- **Virtual host** {_value(trace['vhost'])}",
            f"- **Entity ID** {_value(trace['entity_id'])}",
            f"- **Message ID** {_value(trace['message_id'])}",
        ])
        lines.extend(
            f"- **{_value(branch)} branch** {_value(status)}"
            for branch, status in trace["branches"].items()
        )

    request_trace = report.get("request_trace")
    if request_trace is not None:
        lines.extend([
            "", "## Request trace", "",
            f"- **Trace ID** {_value(request_trace['trace_id'])}",
            f"- **Coverage** {_value(request_trace['coverage'])}",
            f"- **Span evidence indexes** {_value(request_trace['span_evidence_indexes'])}",
            f"- **Errors without a linked downstream error** {_value(request_trace['leaf_error_evidence_indexes'])}",
            f"- **Upstream error evidence indexes** {_value(request_trace['upstream_error_evidence_indexes'])}",
            f"- **Missing parent span IDs** {_value(request_trace['missing_parent_span_ids'])}",
            f"- **Gaps** {_value(request_trace['gaps'])}",
        ])
        lines.extend(_service_call_lines(request_trace))

    incident = report.get("incident")
    if incident is not None:
        lines.extend([
            "", "## Incident window", "",
            f"- **Service** {_value(incident['service'])}",
            f"- **Start** {_value(incident['window_start'])}",
            f"- **End** {_value(incident['window_end'])}",
            f"- **Current endpoint health** {_value(incident['current_health'])} "
            f"(evidence {incident['current_evidence_index']})",
            f"- **Historical observation** {_value(incident['window_status'])}",
            f"- **Historical evidence indexes** {_value(incident['window_evidence_indexes'])}",
            f"- **Anomaly evidence indexes** {_value(incident['anomaly_evidence_indexes'])}",
            f"- **Incomplete evidence indexes** {_value(incident['unavailable_evidence_indexes'])}",
            f"- **Stop reason** {_value(incident['stop_reason'])}",
        ])

    gateway = report.get("gateway_failure_evidence")
    if gateway is not None:
        lines.extend(_gateway_failure_lines(gateway))

    incident_traces = report.get("incident_traces")
    if incident_traces is not None:
        lines.extend(_incident_trace_lines(incident_traces, report["evidence"]))

    investigation = report.get("investigation")
    if investigation is not None:
        budget = investigation["budget"]
        lines.extend([
            "", "## Investigation", "",
            f"- **Stop reason** {_value(investigation['stop_reason'])}",
            f"- **Budget** {budget['max_steps']} reads, {budget['max_seconds']:g} seconds",
            f"- **Elapsed** {investigation['elapsed_ms']:.3f} ms",
        ])
        if investigation["conflicting_evidence_indexes"]:
            indexes = _value(investigation["conflicting_evidence_indexes"])
            lines.append(f"- **Different signals (evidence indexes)** {indexes}")
        if investigation["decisions"]:
            lines.extend([
                "", "| Read | Decision | Basis (zero-based evidence indexes) |",
                "| --- | --- | --- |",
            ])
            for decision in investigation["decisions"]:
                reason = _INVESTIGATION_REASONS.get(decision["reason"], decision["reason"])
                indexes = ", ".join(str(index) for index in decision["evidence_indexes"])
                lines.append(f"| {_value(decision['tool'])} | {_value(reason)} | {indexes} |")

    if report.get("next_checks"):
        lines.extend(["", "## Suggested read-only checks", ""])
        for number, check in enumerate(report["next_checks"], start=1):
            item = report["evidence"][check["evidence_index"]]
            tool = item["tool"]
            if tool == "inspect_service_health":
                label = f"Service endpoint {item['source']}"
            elif tool == "inspect_dependency_health":
                label = f"Dependency endpoint {item['source']}"
            elif tool == "inspect_consumer_endpoint":
                label = f"Consumer endpoint {item['source']}"
            else:
                label = item.get("checkpoint", tool)
            scope = check.get("scope")
            if scope is None:
                lines.append(f"- **{_value(label)}** {_value(check['description'])}")
                continue
            lines.append(f"{number}. **{_value(label)}** {_value(check['description'])}")
            lines.append(f"   - **Evidence indexes** {_value(check.get('evidence_indexes', [check['evidence_index']]))}")
            if tool != "inspect_service_health":
                lines.append(f"   - **Source** {_value(item['source'])}")
            lines.append(f"   - **Service** {_value(scope['service'])}")
            if "observed_at" in scope:
                lines.append(f"   - **Observed at** {_value(scope['observed_at'])}")
            elif "window_start" in scope and "window_end" in scope:
                lines.append(f"   - **Historical window** {_value(scope['window_start'])} to {_value(scope['window_end'])}")
            if "trace_id" in scope:
                lines.append(f"   - **Trace ID** {_value(scope['trace_id'])}")
            if "expected_observation" in check:
                lines.append(f"   - **Expected observation** {_value(check['expected_observation'])}")

    lines.extend(["", "## Evidence", ""])
    if report["evidence"]:
        show_indexes = incident is not None or request_trace is not None or downstream_check is not None
        index_header = "Index | " if show_indexes else ""
        index_separator = "---: | " if show_indexes else ""
        lines.extend([
            f"| {index_header}Check | Outcome | Details | Origin | Source | Observed at |",
            f"| {index_separator}--- | --- | --- | --- | --- | --- |",
        ])
        for index, item in enumerate(report["evidence"]):
            check = item.get("checkpoint", item["tool"])
            index_column = f"{index} | " if show_indexes else ""
            lines.append(
                f"| {index_column}{_value(check)} | {_value(item['outcome'])} | {_evidence_details(item)} | "
                f"{_value(item.get('origin', ''))} | {_value(item['source'])} | "
                f"{_value(item['observed_at'])} |"
            )
    else:
        lines.append("No evidence was recorded.")

    calls = report.get("tool_calls")
    if report.get("planned_checks"):
        lines.extend(_planned_check_lines(report["planned_checks"], calls))

    skipped_checks = report.get("skipped_checks")
    if skipped_checks:
        has_sources = any("source" in check for check in skipped_checks)
        source_header = " Source |" if has_sources else ""
        source_separator = " --- |" if has_sources else ""
        lines.extend([
            "", "## Skipped checks", "",
            f"| Tool | Unmet condition |{source_header}",
            f"| --- | --- |{source_separator}",
        ])
        for check in skipped_checks:
            condition = _PLAN_CONDITIONS.get(check["when"], check["when"])
            source = f" {_value(check.get('source', ''))} |" if has_sources else ""
            tool = check["tool"]
            label = f"{tool} ({check['query_name']})" if "query_name" in check else tool
            lines.append(f"| {_value(label)} | {_value(condition)} |{source}")

    if calls:
        has_sources = any("source" in call for call in calls)
        source_header = "Source | " if has_sources else ""
        source_separator = "--- | " if has_sources else ""
        lines.extend([
            "", "## Tool calls", "",
            f"| Tool | {source_header}Outcome | Duration (ms) |",
            f"| --- | {source_separator}--- | ---: |",
        ])
        for call in calls:
            source = f"{_value(call.get('source'))} | " if has_sources else ""
            lines.append(
                f"| {_value(call['tool'])} | {source}{_value(call['outcome'])} | {call['duration_ms']:.3f} |"
            )
    return "\n".join(lines) + "\n"
