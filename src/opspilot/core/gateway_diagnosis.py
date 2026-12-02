"""Classify gateway observations within a historical incident report."""

from __future__ import annotations

from collections import defaultdict
from datetime import datetime, timedelta, timezone
from typing import TYPE_CHECKING, cast

from opspilot.core.gateway_evidence import (
    GATEWAY_FAILURE_CATEGORIES, GatewayFailureCategory, GatewayFailureEvidence, GatewayFailureSample,
    GatewayLogEvent, GatewayMarkerRule,
)
from opspilot.core.incident_report import mark_historical_anomaly

if TYPE_CHECKING:
    from opspilot.core.diagnosis import DiagnosisReport, ServiceLogEvidence


_MAX_SAMPLES_PER_CATEGORY = 3
_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


def _category(event: GatewayLogEvent, rules: dict[str, GatewayMarkerRule]) -> GatewayFailureCategory | None:
    if not event["markers_known"] or not event["markers"]:
        return None
    matching = [rules.get(marker) for marker in event["markers"]]
    if any(rule is None or rule["status"] != event["status"] for rule in matching):
        return None
    categories = {rule["category"] for rule in matching if rule is not None}
    return categories.pop() if len(categories) == 1 else None


def _sample(event: GatewayLogEvent) -> GatewayFailureSample:
    seconds, nanos = divmod(int(event["timestamp_unix_nano"]), 1_000_000_000)
    utc = _EPOCH + timedelta(seconds=seconds)
    sample: GatewayFailureSample = {
        "status": cast(int, event["status"]), "markers": event["markers"],
        "timestamp": f"{utc:%Y-%m-%dT%H:%M:%S}.{nanos:09d}+00:00",
        "timestamp_unix_nano": event["timestamp_unix_nano"], "loki_row": event["loki_row"],
    }
    if "trace_id" in event:
        sample["trace_id"] = event["trace_id"]
    return sample


def add_gateway_failure_evidence(report: DiagnosisReport, rules: dict[str, GatewayMarkerRule]) -> None:
    incident = report["incident"]
    for index in incident["window_evidence_indexes"]:
        row = report["evidence"][index]
        if (
            row["tool"] == "inspect_service_log" and row.get("log_backend") == "loki"
            and row.get("service") == incident["service"] and row.get("window_start") == incident["window_start"]
            and row.get("window_end") == incident["window_end"]
        ):
            log = cast("ServiceLogEvidence", row.copy())
            events = log.pop("gateway_log_events", [])
            report["evidence"][index] = log
            break
    else:
        return

    evidence: GatewayFailureEvidence = {
        "evidence_index": index, "coverage": "unavailable", "unknown_count": 0, "classifications": [],
    }
    report["gateway_failure_evidence"] = evidence
    if log["outcome"] != "observed":
        return
    evidence["coverage"] = "complete" if log["scope_complete"] else "partial"
    classified = [(event, _category(event, rules)) for event in events]
    by_request: dict[str, set[GatewayFailureCategory | None]] = defaultdict(set)
    for event, category in classified:
        if "trace_id" in event:
            by_request[event["trace_id"]].add(category)

    groups: dict[GatewayFailureCategory, list[GatewayLogEvent]] = defaultdict(list)
    for event, category in classified:
        trace_id = event.get("trace_id")
        if category is None or (trace_id is not None and len(by_request[trace_id]) > 1):
            evidence["unknown_count"] += 1
        else:
            groups[category].append(event)
    for category in GATEWAY_FAILURE_CATEGORIES:
        matched = groups.get(category)
        if matched:
            evidence["classifications"].append({
                "category": category, "count": len(matched),
                "samples": [_sample(event) for event in matched[:_MAX_SAMPLES_PER_CATEGORY]],
            })
    if evidence["classifications"]:
        mark_historical_anomaly(report, index)
