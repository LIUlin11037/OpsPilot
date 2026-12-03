"""Check explicitly configured sources without starting an investigation."""

import os
from collections.abc import Callable, Mapping
from datetime import datetime, timezone
from functools import partial
from typing import Literal, TypedDict, cast
from urllib.parse import urlsplit

from opspilot.connectors.http_health import HttpHealthConnector
from opspilot.connectors.jaeger import JaegerConnector
from opspilot.connectors.jsonl_service_log import JsonlServiceLogConnector
from opspilot.connectors.loki import LokiConnector
from opspilot.connectors.prometheus import PrometheusConnector
from opspilot.core.diagnosis import LogFieldCount
from opspilot.core.incident_window import IncidentWindow, parse_incident_window
from opspilot.core.trace_evidence import normalize_trace_id
from opspilot.jaeger_config import MAX_RESPONSE_BYTES, MAX_SPANS
from opspilot.loki_config import LOKI_MAX_RESPONSE_BYTES
from opspilot.target_config import TargetConfig


class _CheckFields(TypedDict):
    check: str
    config_field: str
    status: Literal["planned", "readable", "empty", "partial", "unavailable", "skipped"]


class CheckResult(_CheckFields, total=False):
    source: str
    scope: dict[str, object]
    observations: dict[str, object]
    observed_at: str
    reason: str
    next_step: str


class PreflightReport(TypedDict):
    mode: Literal["preview", "check"]
    checks: list[CheckResult]


_HINTS = {
    "access_denied": "Check the read permissions and source scope for {field}.",
    "authentication_failed": "Check the credentials configured for {field}.",
    "insecure_auth_endpoint": "Use a secure endpoint for {field} before sending a token.",
    "transport_error": "Check the address and connectivity for {field}.",
    "request_timeout": "Check the response time and timeout for {field}.",
    "query_timeout": "Check the query cost and timeout for {field}.",
    "unexpected_health_status": "Check that {field} points to the intended health endpoint.",
    "no_data": "Check the service, metric name and sample times for {field}.",
    "stale_samples": "Check the latest scrape and the evaluation window for {field}.",
    "incomplete_metric_coverage": "Check the missing evaluation points in the selected window for {field}.",
    "no_matching_logs": "Check the service selector and choose a window with known logs for {field}.",
    "trace_not_found": "Check the supplied Trace ID and retention for {field}.",
    "invalid_log_record": "Check the JSON format and level field for {field}.",
    "unscoped_log_records": "Check the service field in {field} so records can be attributed.",
    "not_configured": "Add {field} if this source is available for the target.",
    "missing_window": "Supply --incident-start and --incident-end to sample {field}.",
    "missing_trace_id": "Supply a known --trace-id to sample {field}.",
    "missing_service_scope": "Configure prometheus.service to select the service in {field}.",
    "log_not_found": "Check the path to the JSONL export in {field}.",
    "log_unreadable": "Check filesystem read access for {field}.",
    "log_too_large": "Use a smaller JSONL export for {field}.",
    "entry_limit": "Choose a window with fewer records for {field}.",
    "partial_response": "Check the query and backend warnings for {field}.",
    "unverified_log_fields": "Check {field} or choose a sample window containing those fields.",
}
_OBSERVATION_FIELDS = (
    "health", "http_status", "sample_count", "latest_sample_at", "matched_entries", "unscoped_entries", "invalid_entries",
    "received_entries", "out_of_scope_entries", "error_count", "status_match_count",
    "json_field_counts",
    "expected_sample_count", "metric_coverage_complete", "peak_value", "latest_value",
)


def _source_origin(url: str) -> str:
    parts = urlsplit(url)
    return f"{parts.scheme}://{parts.netloc}"


def _observe(result: CheckResult, evidence: Mapping[str, object]) -> None:
    observations = {key: evidence[key] for key in _OBSERVATION_FIELDS if key in evidence}
    spans = evidence.get("spans")
    if isinstance(spans, list):
        observations["span_count"] = len(spans)
    gaps = evidence.get("log_gaps") or evidence.get("gaps")
    if gaps:
        observations["gaps"] = gaps
    result["observations"] = observations
    if isinstance(observed_at := evidence.get("observed_at"), str):
        result["observed_at"] = observed_at

    reason = evidence.get("reason")
    counts = cast(dict[str, LogFieldCount], evidence.get("json_field_counts", {}))
    unverified = [
        field for field, count in counts.items()
        if count["invalid"] or (count["missing"] and (
            not count["valid"] or (field == "status_code" and evidence.get("anomaly_status_codes"))
        ))
    ]
    observed = evidence["outcome"] == "observed"
    if reason in ("no_data", "trace_not_found"):
        result["status"] = "empty"
    elif reason in ("stale_samples", "partial_response", "incomplete_metric_coverage") or spans and (gaps or not observed):
        result["status"] = "partial"
        reason = reason or "trace_coverage_gap"
    elif not observed:
        result["status"] = "unavailable"
    elif evidence.get("scope_complete") is False or evidence.get("unscoped_entries", 0):
        result["status"] = "partial"
        reason = "unscoped_log_records"
        if isinstance(gaps, list) and gaps:
            reason = "invalid_log_record" if "invalid_log_record" in gaps else gaps[0]
    elif evidence.get("matched_entries") == 0:
        result["status"] = "empty"
        reason = "no_matching_logs"
    elif unverified:
        result["status"] = "partial"
        reason = "unverified_log_fields"
    else:
        result["status"] = "readable"

    if isinstance(reason, str):
        result["reason"] = reason
        field = result["config_field"]
        scope = result.get("scope", {})
        if reason == "invalid_log_record" and isinstance(scope.get("json_fields"), dict):
            field = "loki.json_fields.level"
        elif reason == "unverified_log_fields":
            field = ", ".join(f"loki.json_fields.{name}" for name in unverified)
        result["next_step"] = _HINTS.get(reason, "Review the source and limits for {field}.").format(field=field)


def _check(
    name: str, field: str, preview: bool, *, source: str | None = None, scope: dict[str, object] | None = None,
    read: Callable[[], Mapping[str, object]] | None = None, skip: str = "not_configured",
) -> CheckResult:
    result: CheckResult = {"check": name, "config_field": field, "status": "planned"}
    if source is not None:
        result["source"] = source
    if scope is not None:
        result["scope"] = scope
    if read is None:
        result.update(status="skipped", reason=skip, next_step=_HINTS[skip].format(field=field))
    elif not preview:
        _observe(result, read())
    return result


def _check_logs(target: TargetConfig, window: IncidentWindow | None, preview: bool) -> CheckResult:
    loki = target.loki
    path = target.health.service_log_path if target.health is not None else None
    service = target.prometheus.service if target.prometheus is not None else None
    scope: dict[str, object] = {}
    if window is not None:
        scope.update(window_start=window.start.isoformat(), window_end=window.end.isoformat())
    if service is not None:
        scope["service"] = service
    skip = "missing_service_scope" if service is None else "missing_window"
    if loki is not None:
        scope.update(method="GET", service_label=loki.service_label, tenant=loki.tenant, max_entries=loki.max_entries,
                     request_entry_limit=loki.max_entries + 1, max_response_bytes=LOKI_MAX_RESPONSE_BYTES,
                     timeout_seconds=loki.timeout_seconds)
        if loki.json_fields is not None:
            scope["json_fields"] = loki.json_fields
        connector = LokiConnector(loki, os.getenv("OPSPILOT_LOKI_TOKEN"))
        read = partial(connector.inspect_window, window, service, inspect_json_fields=True) if window is not None and service else None
        return _check("loki", "loki.base_url", preview, source=_source_origin(loki.endpoint), scope=scope, read=read, skip=skip)
    if path is not None:
        scope["method"] = "read_file"
        connector = JsonlServiceLogConnector(path)
        read = partial(connector.inspect_window, window, service) if window is not None and service else None
        return _check("jsonl", "health.service_log_path", preview, source=path.absolute().as_uri(), scope=scope, read=read, skip=skip)
    return _check("logs", "loki or health.service_log_path", preview)


def check_target(
    target: TargetConfig, start: str | None, end: str | None, known_trace_id: str | None, *, preview: bool,
) -> PreflightReport:
    health = target.health
    if health is None:
        raise ValueError("check-target requires health.service_url in the target configuration.")
    if target.loki is not None and health.service_log_path is not None:
        raise ValueError("Choose one log source: health.service_log_path or loki.")
    window = None if start is None and end is None else parse_incident_window(start, end)
    trace_id = None if known_trace_id is None else normalize_trace_id(known_trace_id)
    try:
        probe = HttpHealthConnector(health.service_url, health.timeout_seconds)
    except ValueError as error:
        raise ValueError("health.service_url requires an HTTP(S) URL with a valid port and no credentials, query or fragment.") from error

    checks = [_check("http", "health.service_url", preview, source=_source_origin(probe.endpoint),
                     scope={"method": "GET", "timeout_seconds": probe.timeout_seconds}, read=probe.inspect_health)]
    metrics = target.prometheus
    if metrics is not None:
        connector = PrometheusConnector(metrics, os.getenv("OPSPILOT_PROMETHEUS_TOKEN"))
        for query in metrics.queries:
            scope: dict[str, object] = {"method": "GET", "service": metrics.service, "metric": query.metric,
                                        "timeout_seconds": metrics.timeout_seconds}
            read = None
            if window is not None:
                scope.update(window_start=window.start.isoformat(), window_end=window.end.isoformat(),
                             evaluation_start=window.evaluation_start.isoformat(), step_seconds=window.metric_step(metrics.step_seconds))
                read = partial(connector.inspect, query, datetime.now(timezone.utc).isoformat(), window=window)
            checks.append(_check(f"prometheus.{query.name}", f"prometheus.queries.{query.name}", preview,
                                 source=_source_origin(metrics.endpoint), scope=scope, read=read, skip="missing_window"))
    else:
        checks.append(_check("prometheus", "prometheus", preview))

    checks.append(_check_logs(target, window, preview))
    jaeger = target.jaeger
    if jaeger is not None:
        connector = JaegerConnector(jaeger, os.getenv("OPSPILOT_JAEGER_TOKEN"))
        scope = {"method": "GET", "timeout_seconds": jaeger.timeout_seconds, "max_spans": MAX_SPANS,
                 "max_response_bytes": MAX_RESPONSE_BYTES}
        read = None
        if trace_id is not None:
            scope["trace_id"] = trace_id
            read = partial(connector.inspect_trace, trace_id)
        checks.append(_check("jaeger", "jaeger.base_url", preview, source=_source_origin(jaeger.base_url),
                             scope=scope, read=read, skip="missing_trace_id"))
    else:
        checks.append(_check("jaeger", "jaeger", preview))
    return {"mode": "preview" if preview else "check", "checks": checks}
