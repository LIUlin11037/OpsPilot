"""Compare saved incident windows without reading their original sources."""

from collections.abc import Mapping
from datetime import datetime, timezone
from typing import Literal, TypedDict, cast

from opspilot.core.diagnosis import DiagnosisStatus, Evidence, HealthEvidence, MetricEvidence, ServiceLogEvidence
from opspilot.core.gateway_evidence import GATEWAY_FAILURE_CATEGORIES, GatewayFailureEvidence
from opspilot.core.incident_report import IncidentDetails
from opspilot.core.incident_window import timestamp_parts
from opspilot.core.service_calls import cyclic_span_ids, summarize_service_calls
from opspilot.core.trace_evidence import FollowedRequest, TraceLogCandidate, TraceSpan, normalize_trace_id
from opspilot.task_store import StoredReport


WindowRelation = Literal["same_window", "overlap", "after_window_later", "after_window_earlier"]
WindowBounds = tuple[datetime, datetime]
GatewayWindow = tuple[tuple[datetime, str], tuple[datetime, str]]
ObservationKey = tuple[Literal["log", "metric"], str]
_METRIC_IDENTITY = ("source", "service", "expression", "unit", "step_seconds", "threshold")
_LOG_IDENTITY = ("source", "service")
_LOG_SOURCE_FIELDS = ("log_backend", "tenant", "service_label", "anomaly_status_codes", "json_fields")
_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


class IndexedHealth(TypedDict):
    evidence_index: int
    evidence: HealthEvidence


class IndexedWindowEvidence(TypedDict):
    evidence_index: int
    evidence: MetricEvidence | ServiceLogEvidence


class TraceEntry(TypedDict):
    candidate: TraceLogCandidate
    followup: FollowedRequest
    lookup_reason: str | None


class TraceContext(TypedDict):
    log_evidence_index: int | None
    stop_reason: str
    entries: list[TraceEntry]


class _IncidentObservationFields(TypedDict):
    task_id: str
    status: DiagnosisStatus
    current_http: IndexedHealth
    window: IncidentDetails
    trace_followups: TraceContext | None


class IncidentObservation(_IncidentObservationFields, total=False):
    gateway_failure_evidence: GatewayFailureEvidence


class WindowEvidenceComparison(TypedDict):
    kind: Literal["log", "metric"]
    name: str
    before: IndexedWindowEvidence | None
    after: IndexedWindowEvidence | None
    limitations: list[str]


class IncidentComparison(TypedDict):
    service: str
    service_url: str
    window_relation: WindowRelation
    before: IncidentObservation
    after: IncidentObservation
    observations: list[WindowEvidenceComparison]


def _utc(value: object) -> datetime:
    if not isinstance(value, str):
        raise ValueError("Expected a timestamp.")
    stamp = datetime.fromisoformat(value.removesuffix("Z") + "+00:00" if value.endswith("Z") else value)
    if stamp.utcoffset() is None:
        raise ValueError("Expected a timestamp with a time zone.")
    return stamp.astimezone(timezone.utc)


def _bounds(item: Mapping[str, object]) -> WindowBounds:
    start, end = _utc(item.get("window_start")), _utc(item.get("window_end"))
    if start >= end:
        raise ValueError("Expected a positive incident window.")
    return start, end


def _relation(before: WindowBounds, after: WindowBounds) -> WindowRelation:
    if before == after:
        return "same_window"
    if before[1] < after[0]:
        return "after_window_later"
    if after[1] < before[0]:
        return "after_window_earlier"
    return "overlap"


def _at(report: StoredReport, index: int) -> Evidence:
    if type(index) is not int or not 0 <= index < len(report["evidence"]):
        raise ValueError(f"Task {report['task_id']} has an invalid evidence index.")
    return report["evidence"][index]


def _trace_evidence(report: StoredReport, index: int, trace_id: str, *, span: bool) -> Evidence:
    item = _at(report, index)
    marker = "span_id" if span else "span_count"
    if item["tool"] != "inspect_request_trace" or item.get("trace_id") != trace_id or marker not in item:
        raise ValueError(f"Task {report['task_id']} has invalid trace evidence for {trace_id}.")
    return item


def _trace_entry(report: StoredReport, followup: FollowedRequest, candidate: TraceLogCandidate) -> TraceEntry:
    trace = followup.get("trace")
    lookup_index = followup.get("lookup_evidence_index")
    trace_id = candidate["trace_id"]
    reason = None
    if trace is not None:
        if trace["trace_id"] != trace_id or lookup_index is None:
            raise ValueError(f"Task {report['task_id']} has a trace follow-up that does not match its candidate.")
        lookup = _trace_evidence(report, lookup_index, trace_id, span=False)
        reason = lookup.get("reason")
        spans = set(trace["span_evidence_indexes"])
        errors = set(trace["leaf_error_evidence_indexes"]) | set(trace["upstream_error_evidence_indexes"])
        if not errors <= spans:
            raise ValueError(f"Task {report['task_id']} has trace error references outside its spans.")
        for index in spans:
            _trace_evidence(report, index, trace_id, span=True)
        if "service_calls" in trace:
            try:
                indexed = [(index, cast(TraceSpan, _at(report, index))) for index in trace["span_evidence_indexes"]]
                parents = {span["span_id"]: span["parent_span_id"] for _, span in indexed}
                disputed = set(trace.get("conflicted_receiver_parent_span_ids", []))
                clients = {span["span_id"] for _, span in indexed if span["kind"] == "client"}
                saved = trace["service_calls"]
                refs = ("caller_evidence_index", "downstream_evidence_index", "caller_context_evidence_index")
                if (
                    len(indexed) != len(parents) or lookup["span_count"] != len(indexed)
                    or not disputed <= clients or (disputed and "conflicting_span_id" not in trace["gaps"])
                    or any(type(call[ref]) is not int for call in saved["calls"] for ref in refs if call[ref] is not None)
                    or saved != summarize_service_calls(indexed, cyclic_span_ids(parents), disputed)
                ):
                    raise ValueError("The computed service calls disagree with the stored references.")
            except (KeyError, TypeError, ValueError) as error:
                raise ValueError(f"Task {report['task_id']} has invalid service call evidence for {trace_id}.") from error
    elif lookup_index is not None or "skipped_reason" not in followup:
        raise ValueError(f"Task {report['task_id']} has an invalid skipped trace follow-up.")
    return {"candidate": candidate, "followup": followup, "lookup_reason": reason}


def incident_trace_context(report: StoredReport) -> TraceContext | None:
    details = report.get("incident_traces")
    if details is None:
        return None
    log_index = details["log_evidence_index"]
    entries: list[TraceEntry] = []
    if details["followups"]:
        log = _at(report, log_index)
        if log["tool"] != "inspect_service_log" or log_index not in report["incident"]["window_evidence_indexes"]:
            raise ValueError(f"Task {report['task_id']} has invalid trace log evidence.")
        candidates = cast(ServiceLogEvidence, log).get("trace_candidates", {}).get("candidates", [])
        for followup in details["followups"]:
            index = followup["candidate_index"]
            if type(index) is not int or not 0 <= index < len(candidates):
                raise ValueError(f"Task {report['task_id']} has an invalid trace candidate index.")
            entries.append(_trace_entry(report, followup, candidates[index]))
    return {"log_evidence_index": log_index, "stop_reason": details["stop_reason"], "entries": entries}


def _incident(report: StoredReport) -> IncidentObservation:
    summary = report.get("incident")
    task_id = report["task_id"]
    if summary is None:
        raise ValueError(f"Task {task_id} is not a historical incident investigation.")
    current_index = summary["current_evidence_index"]
    current = _at(report, current_index)
    if current["tool"] != "inspect_service_health":
        raise ValueError(f"Task {task_id} has invalid HTTP probe evidence.")
    return {
        "task_id": task_id, "status": report["status"], "window": summary,
        "current_http": {"evidence_index": current_index, "evidence": cast(HealthEvidence, current)},
        "trace_followups": incident_trace_context(report),
    }


def _observations(report: StoredReport, summary: IncidentDetails) -> dict[ObservationKey, IndexedWindowEvidence]:
    collected: dict[ObservationKey, IndexedWindowEvidence] = {}
    for index in summary["window_evidence_indexes"]:
        item = _at(report, index)
        key: ObservationKey
        if item["tool"] == "inspect_service_log":
            key = "log", "service_log"
        elif item["tool"] == "inspect_service_metrics":
            key = "metric", cast(MetricEvidence, item)["query_name"]
        else:
            raise ValueError(f"Task {report['task_id']} has a non-historical window evidence index.")
        if key in collected:
            raise ValueError(f"Task {report['task_id']} has duplicate historical observations for {key[1]}.")
        collected[key] = {"evidence_index": index, "evidence": cast(MetricEvidence | ServiceLogEvidence, item)}
    return collected


def _unix_nanos(stamp: datetime) -> int:
    delta = stamp - _EPOCH
    return (delta.days * 86_400 + delta.seconds) * 1_000_000_000 + delta.microseconds * 1000


def _gateway_window(item: Mapping[str, object]) -> GatewayWindow:
    return timestamp_parts(cast(str, item["window_start"])), timestamp_parts(cast(str, item["window_end"]))


def _validate_gateway_counts(gateway: GatewayFailureEvidence, log: ServiceLogEvidence, bounds: GatewayWindow) -> None:
    groups = gateway["classifications"]
    unknown = gateway["unknown_count"]
    if not isinstance(groups, list) or type(unknown) is not int or unknown < 0:
        raise ValueError("Invalid gateway counts.")
    if gateway["coverage"] == "unavailable":
        if groups or unknown:
            raise ValueError("Unavailable logs cannot have gateway observations.")
        return
    matched, received = log.get("matched_entries"), log.get("received_entries")
    if type(matched) is not int or type(received) is not int or not 0 <= matched <= received:
        raise ValueError("Invalid retained and received log counts.")
    if gateway["coverage"] == "complete" and (matched != received or log.get("truncated") or log.get("log_gaps")):
        raise ValueError("Complete coverage disagrees with retained rows or recorded log gaps.")
    first, last = bounds
    categories, locators = set(), set()
    total = unknown
    for group in groups:
        category, count, samples = group["category"], group["count"], group["samples"]
        if (
            category not in GATEWAY_FAILURE_CATEGORIES or category in categories or type(count) is not int or count < 1
            or not isinstance(samples, list) or not 1 <= len(samples) <= min(count, 3)
        ):
            raise ValueError("Invalid gateway classification or sample count.")
        categories.add(category)
        total += count
        for sample in samples:
            row, status, markers = sample["loki_row"], sample["status"], sample["markers"]
            readable, remainder = timestamp_parts(sample["timestamp"])
            stamp_text = sample["timestamp_unix_nano"]
            stamp = int(stamp_text)
            if (
                type(row) is not int or not 1 <= row <= received or row in locators
                or type(status) is not int or not 500 <= status <= 599
                or not isinstance(markers, list) or not markers or not all(isinstance(marker, str) and marker for marker in markers)
                or len(remainder) > 3 or _unix_nanos(readable) + int(remainder.ljust(3, "0")) != stamp
                or str(stamp) != stamp_text or not first <= (readable, remainder) <= last
            ):
                raise ValueError("Invalid gateway log sample.")
            if "trace_id" in sample and normalize_trace_id(sample["trace_id"]) != sample["trace_id"]:
                raise ValueError("Invalid gateway log sample Trace ID.")
            locators.add(row)
    if total > matched:
        raise ValueError("Gateway observations exceed the retained log rows.")


def _add_gateway_evidence(
    report: StoredReport, side: IncidentObservation, indexed: IndexedWindowEvidence | None,
) -> None:
    gateway = report.get("gateway_failure_evidence")
    if gateway is None:
        return
    try:
        if indexed is None or type(gateway["evidence_index"]) is not int or gateway["evidence_index"] != indexed["evidence_index"]:
            raise ValueError("Expected the historical log evidence index.")
        log = cast(ServiceLogEvidence, indexed["evidence"])
        bounds = _gateway_window(side["window"])
        if (
            log.get("log_backend") != "loki" or log.get("service") != side["window"]["service"]
            or _gateway_window(log) != bounds or not log.get("source")
        ):
            raise ValueError("Expected Loki evidence for this service and window.")
        coverage = "unavailable"
        if log["outcome"] == "observed":
            coverage = "complete" if log.get("scope_complete") is True else "partial"
        if gateway["coverage"] != coverage:
            raise ValueError("Gateway and log coverage disagree.")
        _validate_gateway_counts(gateway, log, bounds)
    except (KeyError, AttributeError, TypeError, ValueError, OverflowError) as error:
        raise ValueError(f"Task {report['task_id']} has invalid gateway evidence. {error}") from error
    side["gateway_failure_evidence"] = gateway


def _covers_scope(item: Mapping[str, object], service: str, bounds: WindowBounds) -> bool:
    if item.get("service") != service or item.get("unscoped_entries", 0) or item.get("metric_coverage_complete") is False:
        return False
    if item.get("log_backend") == "loki" and (
        item.get("scope_complete") is not True or not item.get("service_label") or "tenant" not in item
    ):
        return False
    try:
        return _bounds(item) == bounds
    except (ValueError, OverflowError):
        return False


def _limitations(
    key: ObservationKey, service: str, before: IndexedWindowEvidence | None, after: IndexedWindowEvidence | None,
    before_bounds: WindowBounds, after_bounds: WindowBounds,
) -> list[str]:
    limitations = []
    fields = _LOG_IDENTITY if key[0] == "log" else _METRIC_IDENTITY
    for side, observation, bounds in (("before", before, before_bounds), ("after", after, after_bounds)):
        if observation is None:
            limitations.append(f"{side}_missing")
            continue
        evidence = observation["evidence"]
        if evidence["outcome"] != "observed":
            limitations.append(f"{side}_unavailable")
        if not _covers_scope(evidence, service, bounds) or any(evidence.get(field) is None for field in fields):
            limitations.append(f"{side}_scope_incomplete")
    if before is not None and after is not None:
        identity = fields + _LOG_SOURCE_FIELDS if key[0] == "log" else fields
        if any(before["evidence"].get(field) != after["evidence"].get(field) for field in identity):
            limitations.append("different_configuration")
        if key[0] == "log" and before_bounds[1] - before_bounds[0] != after_bounds[1] - after_bounds[0]:
            limitations.append("different_window_length")
    return limitations


def compare_incident_reports(before: StoredReport, after: StoredReport) -> IncidentComparison:
    first, second = _incident(before), _incident(after)
    service = first["window"]["service"]
    if not service or service != second["window"]["service"]:
        raise ValueError("Reports must refer to the same incident service.")
    endpoint = first["current_http"]["evidence"]["source"]
    if not endpoint or endpoint != second["current_http"]["evidence"]["source"]:
        raise ValueError("Reports must use the same HTTP probe URL.")
    windows = []
    for side in (first, second):
        try:
            windows.append(_bounds(side["window"]))
        except (ValueError, OverflowError) as error:
            raise ValueError(f"Task {side['task_id']} has an invalid incident window.") from error
    before_bounds, after_bounds = windows
    baseline = _observations(before, first["window"])
    followup = _observations(after, second["window"])
    _add_gateway_evidence(before, first, baseline.get(("log", "service_log")))
    _add_gateway_evidence(after, second, followup.get(("log", "service_log")))
    observations: list[WindowEvidenceComparison] = []
    for key in sorted(baseline.keys() | followup.keys()):
        earlier, later = baseline.get(key), followup.get(key)
        observations.append({
            "kind": key[0], "name": key[1], "before": earlier, "after": later,
            "limitations": _limitations(key, service, earlier, later, before_bounds, after_bounds),
        })
    return {
        "service": service, "service_url": endpoint, "window_relation": _relation(before_bounds, after_bounds),
        "before": first, "after": second, "observations": observations,
    }
