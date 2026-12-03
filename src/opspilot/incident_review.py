"""Combine a saved investigation with verified, independently numbered log checks."""

import re
from pathlib import Path
from typing import TypedDict, cast

from opspilot.core.diagnosis import (
    SERVICE_LOG_ERROR_LEVELS, TRACE_LOG_ERROR_CODE_PATTERN, TRACE_LOG_LEVELS,
    DownstreamLogDetails, ServiceLogEvidence, TraceLogRecord,
)
from opspilot.core.incident_window import IncidentWindow, timestamp_parts
from opspilot.downstream_log_check import downstream_log_result, resolve_downstream_log_scope
from opspilot.loki_config import LOKI_RANGE_PATH, parse_loki_config
from opspilot.task_store import StoredReport, load_linked_downstream_reports


class _ReviewedDownstreamLogFields(DownstreamLogDetails):
    task_id: str
    source: str
    service_label: str
    tenant: str | None
    observed_at: str
    scope_complete: bool
    reason: str | None
    log_gaps: list[str]
    trace_log_records: list[TraceLogRecord]


class ReviewedDownstreamLog(_ReviewedDownstreamLogFields, total=False):
    json_fields: dict[str, list[str]]


class InvalidDownstreamLog(TypedDict):
    task_id: str
    reason: str


class IncidentReview(TypedDict):
    original: StoredReport
    downstream_log_checks: list[ReviewedDownstreamLog]
    invalid_downstream_log_checks: list[InvalidDownstreamLog]


def _review_records(log: ServiceLogEvidence, window: IncidentWindow) -> list[TraceLogRecord]:
    if log["outcome"] != "observed":
        if log["scope_complete"] or "trace_log_records" in log:
            raise ValueError("Unavailable reads cannot contain observed records.")
        return []
    rows = log["trace_log_records"]
    if not isinstance(rows, list) or type(log["matched_entries"]) is not int or len(rows) != log["matched_entries"]:
        raise ValueError("Saved record count does not match the evidence.")
    received = log["received_entries"]
    if type(received) is not int or received < len(rows):
        raise ValueError("Invalid received entry count.")
    records: list[TraceLogRecord] = []
    seen = set()
    for row in rows:
        index, stamp, level = row["loki_row"], row["timestamp"], row["level"]
        if (
            type(index) is not int or not 1 <= index <= received or index in seen
            or level not in TRACE_LOG_LEVELS or not (window.start, "") <= timestamp_parts(stamp) <= (window.end, "")
        ):
            raise ValueError("Invalid record in the saved log scope.")
        record: TraceLogRecord = {"loki_row": index, "timestamp": stamp, "level": level}
        if "error_code" in row:
            if not re.fullmatch(TRACE_LOG_ERROR_CODE_PATTERN, row["error_code"]):
                raise ValueError("Invalid saved error code.")
            record["error_code"] = row["error_code"]
        seen.add(index)
        records.append(record)
    return records


def _review_coverage(log: ServiceLogEvidence, records: list[TraceLogRecord]) -> tuple[list[str], str | None]:
    gaps = log.get("log_gaps", [])
    reason = log.get("reason")
    truncated = log.get("truncated", False)
    status = log.get("http_status")
    count_fields = ("matched_entries", "received_entries", "error_count", "invalid_entries", "out_of_scope_entries", "malformed_streams")
    counts = {field: log.get(field, 0) for field in count_fields}
    if (
        not isinstance(gaps, list) or any(not re.fullmatch(TRACE_LOG_ERROR_CODE_PATTERN, gap) for gap in gaps)
        or type(truncated) is not bool or any(type(count) is not int or count < 0 for count in counts.values())
        or ("http_status" in log and (type(status) is not int or not 100 <= status <= 999))
    ):
        raise ValueError("Invalid saved log coverage details.")
    if log["outcome"] == "observed":
        expected = {
            "entry_limit": truncated, "invalid_log_record": bool(counts["invalid_entries"]),
            "out_of_scope_log_record": bool(counts["out_of_scope_entries"]),
            "invalid_log_stream": bool(counts["malformed_streams"]),
        }
        accounted = len(records) + counts["invalid_entries"] + counts["out_of_scope_entries"]
        errors = sum(row["level"] in SERVICE_LOG_ERROR_LEVELS for row in records)
        if (
            log["scope_complete"] == bool(gaps) or reason is not None or status not in (None, 200)
            or any((gap in gaps) != present for gap, present in expected.items())
            or accounted > counts["received_entries"] or (not truncated and accounted != counts["received_entries"])
            or log.get("error_count", errors) != errors
        ):
            raise ValueError("Saved coverage disagrees with the observed records.")
    elif (
        gaps or truncated or any(counts.values()) or reason is None or not re.fullmatch(TRACE_LOG_ERROR_CODE_PATTERN, reason)
        or (log["outcome"] == "timeout") != (reason == "request_timeout")
    ):
        raise ValueError("Unavailable reads cannot contain observed coverage and must have a consistent reason.")
    return gaps, reason


def _review_downstream(original: StoredReport, report: StoredReport) -> ReviewedDownstreamLog:
    fields = report["downstream_log_check"]
    if report["task_id"] == original["task_id"] or report["status"] != "undetermined" or len(report["evidence"]) != 1:
        raise ValueError("Expected a separate supplemental observation.")
    if any(type(fields[key]) is not int or fields[key] < 0 for key in (
        "downstream_evidence_index", "caller_evidence_index", "evidence_index",
    )) or fields["evidence_index"] != 0:
        raise ValueError("Invalid saved evidence indexes.")
    scope, window = resolve_downstream_log_scope(original, fields["downstream_evidence_index"])
    if any(fields.get(key) != value for key, value in scope.items()):
        raise ValueError("The saved log check does not match the original investigation.")

    log = cast(ServiceLogEvidence, report["evidence"][0])
    (call,) = report["tool_calls"]
    if (
        log["tool"] != "inspect_service_log" or log["log_backend"] != "loki"
        or log["outcome"] not in ("observed", "missing", "timeout") or type(log["scope_complete"]) is not bool
        or any(log.get(key) != scope[key] for key in ("service", "window_start", "window_end"))
        or any(call.get(key) != log[key] for key in ("tool", "source", "outcome"))
    ):
        raise ValueError("The saved evidence does not match the log read.")
    source = log["source"]
    config = {"base_url": source.removesuffix(LOKI_RANGE_PATH), "service_label": log["service_label"]}
    if log["tenant"] is not None:
        config["tenant"] = log["tenant"]
    if "json_fields" in log:
        config["json_fields"] = log["json_fields"]
    saved_config = parse_loki_config(config)
    if saved_config.endpoint != source:
        raise ValueError("Invalid saved Loki source.")
    records = _review_records(log, window)
    gaps, reason = _review_coverage(log, records)
    result = downstream_log_result(log)
    if fields["result"] != result:
        raise ValueError("Saved result disagrees with the log evidence.")
    checked: ReviewedDownstreamLog = {
        **scope, "task_id": report["task_id"], "evidence_index": 0, "result": result,
        "source": source, "service_label": log["service_label"], "tenant": log["tenant"],
        "observed_at": log["observed_at"], "scope_complete": log["scope_complete"], "reason": reason,
        "log_gaps": gaps, "trace_log_records": records,
    }
    if saved_config.json_fields is not None:
        checked["json_fields"] = saved_config.json_fields
    return checked


def build_incident_review(database: Path, original: StoredReport) -> IncidentReview:
    if original.get("incident") is None:
        raise ValueError(f"Task {original['task_id']} is not a historical incident investigation.")
    accepted = []
    invalid: list[InvalidDownstreamLog] = []
    for report in load_linked_downstream_reports(database, original["task_id"]):
        try:
            check = _review_downstream(original, report)
            accepted.append((timestamp_parts(check["observed_at"]), check))
        except (AttributeError, IndexError, KeyError, OverflowError, TypeError, ValueError):
            invalid.append({"task_id": report["task_id"], "reason": "invalid_saved_evidence"})
    # The store supplies task IDs in ascending order, including ties in the observation time.
    accepted.sort(key=lambda entry: entry[0], reverse=True)
    return {
        "original": original, "downstream_log_checks": [check for _, check in accepted],
        "invalid_downstream_log_checks": invalid,
    }
