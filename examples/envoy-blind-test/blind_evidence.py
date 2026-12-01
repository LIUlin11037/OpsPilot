"""Map native Envoy logs and score stored reports against frozen observations."""

import json
import re
from math import isclose
from time import monotonic, sleep


SERVICE = "envoy-front-proxy"
NEIGHBOR = "envoy-neighbor"
TRACE_TOOL = "inspect_request_trace"
SPAN_FIELDS = ("trace_id", "span_id", "parent_span_id", "service", "operation", "status")


def map_access_logs(content):
    entries = []
    for line in content.splitlines():
        if not line.startswith("{"):
            continue
        row = json.loads(line)
        if row.get("service") not in {SERVICE, NEIGHBOR} or row.get("request_id") in (None, "-", ""):
            continue
        if not re.fullmatch(r"\d+\.\d{9}", row["timestamp"]):
            raise ValueError("Envoy access log lacks a nanosecond timestamp.")
        trace_id = row["trace_id"].lower()
        if not re.fullmatch(r"[a-f0-9]{32}", trace_id) or int(trace_id, 16) == 0:
            raise ValueError(f"Envoy did not log a trace ID for {row['request_id']}.")
        seconds, fraction = row["timestamp"].split(".")
        status = int(row["status"])
        entries.append({
            "timestamp_unix_nano": int(seconds) * 10**9 + int(fraction), "service": row["service"],
            "request_id": row["request_id"], "trace_id": trace_id, "status": status,
            "flags": row["flags"], "level": "ERROR" if status >= 500 else "INFO",
        })
    return entries


def wait_for_access_snapshot(fetch, request_ids):
    deadline = monotonic() + 18
    while True:
        raw = fetch()
        rows = [row for row in map_access_logs(raw) if row["request_id"] in request_ids]
        if len(rows) == len(request_ids) and {row["request_id"] for row in rows} == set(request_ids):
            return raw, sorted(rows, key=lambda row: row["timestamp_unix_nano"])
        if monotonic() >= deadline:
            raise RuntimeError(f"Native logs did not account for every workload request ({len(rows)}/{len(request_ids)}).")
        sleep(0.5)


def spans_from_jaeger(content, trace_id):
    spans = []
    for line in content.splitlines():
        for resource in json.loads(line)["result"]["resourceSpans"]:
            service, = [
                attribute["value"]["stringValue"] for attribute in resource["resource"]["attributes"]
                if attribute["key"] == "service.name"
            ]
            for scope in resource["scopeSpans"]:
                for span in scope["spans"]:
                    if span["traceId"] != trace_id:
                        raise ValueError("Jaeger returned a different trace.")
                    spans.append({
                        "trace_id": trace_id, "span_id": span["spanId"], "parent_span_id": span.get("parentSpanId") or None,
                        "service": service, "operation": span["name"],
                        "status": {0: "unset", 1: "ok", 2: "error"}[span.get("status", {}).get("code", 0)],
                    })
    return sorted(spans, key=lambda span: span["span_id"])


def verify_rates(values, total_requests, error_requests):
    if not values or not 0 <= error_requests <= total_requests or not total_requests:
        raise ValueError("A request ratio requires observed traffic and metric samples.")
    ratio = error_requests / total_requests
    if any(not isclose(value, ratio, abs_tol=1e-9) for value in values):
        raise ValueError(f"The observed metric samples {values} do not match the target request ratio {ratio}.")


def _at(evidence, index):
    if type(index) is not int or not 0 <= index < len(evidence):
        raise ValueError(f"Invalid evidence index {index!r}.")
    return evidence[index]


def score_report(expected, report):
    failures = {}

    def compare(field, want, got):
        if want != got:
            failures[field] = {"expected": want, "actual": got}

    rows = report["evidence"]
    incident = report["incident"]
    start, end = expected["window"]
    scope = (SERVICE, start, end)
    current = _at(rows, incident["current_evidence_index"])
    compare("current_tool", "inspect_service_health", current["tool"])
    compare("current_http", expected["current_http"], current.get("http_status"))
    health = "healthy" if expected["current_http"] == 200 else "unhealthy"
    compare("current_health_evidence", health, current.get("health"))
    compare("current_health_summary", health, incident.get("current_health"))
    compare("scope", scope, tuple(incident.get(key) for key in ("service", "window_start", "window_end")))
    compare("window_status", expected["historical_status"], incident["window_status"])
    compare("status", expected["status"], report["status"])

    historical_indexes = incident["window_evidence_indexes"]
    historical = [_at(rows, index) for index in historical_indexes]
    compare("historical_sources", ["inspect_service_log", "inspect_service_metrics"],
            sorted(row["tool"] for row in historical))
    compare("historical_indexes", sorted(historical_indexes), [
        index for index, row in enumerate(rows) if row["tool"] in {"inspect_service_log", "inspect_service_metrics"}
    ])
    by_tool = {row["tool"]: index for index, row in zip(historical_indexes, historical)}
    for field, key in (("anomalies", "anomaly_evidence_indexes"), ("unavailable", "unavailable_evidence_indexes")):
        compare(f"{field}_references", sorted(by_tool.get(tool, -1) for tool in expected[field]), sorted(incident[key]))
    for tool, name in (("inspect_service_log", "log"), ("inspect_service_metrics", "metric")):
        source = next((row for row in historical if row["tool"] == tool), {})
        compare(f"{name}_scope", scope, tuple(source.get(key) for key in ("service", "window_start", "window_end")))
        for field, value in expected[name].items():
            compare(f"{name}.{field}", value, source.get(field))

    selection = next((row.get("trace_candidates", {}) for row in historical if row["tool"] == "inspect_service_log"), {})
    candidates = selection.get("candidates", [])
    compare("trace_candidates", expected["trace_candidates"], [
        {"trace_id": row["trace_id"], "timestamp_unix_nano": row["timestamp_unix_nano"]} for row in candidates
    ])
    followup = report.get("incident_traces", {})
    links = followup.get("followups", [])
    if expected["spans"]:
        compare("trace.log_reference", by_tool.get("inspect_service_log"), followup.get("log_evidence_index"))
    compare("trace.candidate_order", [item["trace_id"] for item in expected["trace_candidates"]], [
        _at(candidates, link["candidate_index"])["trace_id"] for link in links
    ])
    referenced = set()
    for link in links:
        candidate_id = _at(candidates, link["candidate_index"])["trace_id"]
        if "skipped_reason" in link:
            compare(f"trace.{candidate_id}.lookup_incomplete", None, link["skipped_reason"])
            continue
        trace = link["trace"]
        lookup_index = link["lookup_evidence_index"]
        trace_id = _at(rows, lookup_index)["trace_id"]
        compare(f"trace.{trace_id}.summary_id", trace_id, trace["trace_id"])
        compare(f"trace.{trace_id}.candidate", trace_id, candidate_id)
        indexes = trace["span_evidence_indexes"]
        native_spans = expected["spans"].get(trace_id, [])
        compare(f"trace.{trace_id}.spans", native_spans, sorted(
            ({field: _at(rows, index).get(field) for field in SPAN_FIELDS} for index in indexes),
            key=lambda span: span["span_id"] or "",
        ))
        errors = {span["span_id"] for span in native_spans if span["status"] == "error"}
        upstream = {span["parent_span_id"] for span in native_spans
                    if span["span_id"] in errors and span["parent_span_id"] in errors}
        compare(f"trace.{trace_id}.leaf_errors", sorted(errors - upstream), sorted(
            _at(rows, index).get("span_id", "") for index in trace["leaf_error_evidence_indexes"]
        ))
        compare(f"trace.{trace_id}.upstream_errors", sorted(upstream), sorted(
            _at(rows, index).get("span_id", "") for index in trace["upstream_error_evidence_indexes"]
        ))
        referenced.update([lookup_index, *indexes])
    compare("trace.references", sorted(referenced), [
        index for index, row in enumerate(rows) if row["tool"] == TRACE_TOOL
    ])
    deviations = []
    actual = incident["window_status"]
    wanted = expected["historical_status"]
    if actual == "anomaly_observed" and wanted != actual:
        deviations.append("false_positive")
    if wanted == "anomaly_observed" and wanted != actual:
        deviations.append("false_negative")
    if wanted == "undetermined" and (actual == "no_anomaly_observed" or report["status"] == "no_failure_observed"):
        deviations.append("unsupported_clean")
    if any(
        not key.endswith("lookup_incomplete")
        and (key.endswith(("_scope", "_references")) or key.startswith(("trace", "scope", "log.", "historical_"))
             or key == "current_tool")
        for key in failures
    ):
        deviations.append("incorrect_attribution")
    return {"passed": not failures, "deviations": deviations, "failures": failures}
