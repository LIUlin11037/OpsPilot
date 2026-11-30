"""Score historical diagnoses using the saved report and pre-labeled evidence."""

import argparse
import json
import re
import subprocess
import sys
from collections import Counter
from datetime import timezone
from pathlib import Path
from typing import Any

from run import LOKI_PATH, QUERY_PATH, TRACE_PATH, check, collect_report, compare, fixture_timestamp, load_cases


CASES = Path(__file__).with_name("incident-accuracy-cases.json")
ERROR_TYPES = ("false_positive", "false_negative", "incorrect_attribution", "unsupported_clean")
SOURCE_KEYS = {"inspect_service_health": "http", "inspect_service_log": "logs"}
TRACE_TOOL = "inspect_request_trace"
SPAN_FIELDS = (
    "trace_id", "span_id", "parent_span_id", "service", "status", "operation", "kind",
    "start_time_unix_nano", "end_time_unix_nano",
)
WINDOW_STATUSES = {"no_anomaly_observed", "anomaly_observed", "undetermined"}
REPORT_STATUSES = {"no_failure_observed", "undetermined"}
SOURCE_LISTS = ("anomaly_sources", "unavailable_sources")


def _object(value: object, field: str, keys: tuple[str, ...] = ()) -> dict[str, Any]:
    if not isinstance(value, dict) or any(key not in value for key in keys):
        raise ValueError(f"{field} must be an object containing the required fields.")
    return value


def _list(value: object, field: str, item_type: type) -> list:
    if not isinstance(value, list) or any(type(item) is not item_type for item in value):
        raise ValueError(f"{field} must be a list of {item_type.__name__} values.")
    return value


def _validate_labels(case: dict[str, Any]) -> None:
    expected = _object(case.get("expected"), "expected", ("status", "incident", "observations", "trace", *SOURCE_LISTS))
    incident = _object(expected["incident"], "expected.incident", ("current_health", "window_status", "stop_reason"))
    if incident["window_status"] not in WINDOW_STATUSES or expected["status"] not in REPORT_STATUSES:
        raise ValueError("Expected diagnosis and window statuses must be valid status values.")
    observation_keys = ("http", "logs", *(f"metric:{label}" for label in case["inputs"]["metrics"]))
    observations = _object(expected["observations"], "expected.observations", observation_keys)
    _object(observations["http"], "expected.observations.http", ("health", "http_status", "outcome"))
    log = _object(observations["logs"], "expected.observations.logs", ("outcome", "scope_complete"))
    if log["outcome"] == "observed":
        _object(log, "expected.observations.logs", ("matched_entries", "error_count"))
    for metric in observation_keys[2:]:
        label = _object(observations[metric], f"expected.observations.{metric}", ("outcome",))
        if label["outcome"] == "observed":
            _object(label, f"expected.observations.{metric}", ("peak_value", "threshold_exceeded"))
    for field in SOURCE_LISTS:
        _list(expected[field], f"expected.{field}", str)
    if expected["trace"] is not None:
        _object(expected["trace"], "expected.trace", (
            "candidate", "trace_id", "coverage", "spans", "leaf_errors", "upstream_errors", "references_valid",
        ))


def _source(evidence: dict[str, Any]) -> str:
    if evidence.get("tool") == "inspect_service_metrics":
        return f"metric:{evidence.get('query_name')}"
    return SOURCE_KEYS.get(evidence.get("tool"), "unexpected_source")


def _reference(items: list, index: object) -> dict[str, Any]:
    if type(index) is int and 0 <= index < len(items) and isinstance(items[index], dict):
        return items[index]
    return {}


def _sources(evidence: list, indexes: object, field: str) -> list[str]:
    return sorted(_source(_reference(evidence, index)) for index in _list(indexes, field, int))


def _trace_observation(report: dict[str, Any], evidence: list[dict[str, Any]]) -> dict[str, Any] | None:
    published = [row for row in evidence if row.get("tool") == TRACE_TOOL]
    if "incident_traces" not in report:
        return {"unreferenced_trace_rows": len(published)} if published else None
    details = _object(report["incident_traces"], "report.incident_traces", ("followups", "log_evidence_index"))
    log = _reference(evidence, details.get("log_evidence_index"))
    selection = _object(log.get("trace_candidates", {}), "report evidence trace_candidates")
    candidates = _list(selection.get("candidates", []), "report evidence trace_candidates.candidates", dict)
    followups = _list(details["followups"], "report.incident_traces.followups", dict)
    if len(followups) != 1 or len(candidates) != 1:
        return {"candidate_count": len(candidates), "followup_count": len(followups), "published_rows": len(published)}
    followup = followups[0]
    trace = _object(followup.get("trace", {}), "report trace follow-up")
    lookup = _reference(evidence, followup.get("lookup_evidence_index"))
    span_indexes = _list(trace.get("span_evidence_indexes", []), "report trace span_evidence_indexes", int)
    leaf_indexes = _list(trace.get("leaf_error_evidence_indexes", []), "report trace leaf_error_evidence_indexes", int)
    upstream_indexes = _list(trace.get("upstream_error_evidence_indexes", []), "report trace upstream_error_evidence_indexes", int)
    spans = [_reference(evidence, index) for index in span_indexes]
    referenced_trace_rows = [lookup, *spans]

    return {
        "log_source": _source(log),
        "candidate": _reference(candidates, followup.get("candidate_index")),
        "trace_id": trace.get("trace_id"),
        "coverage": trace.get("coverage"),
        "gaps": trace.get("gaps"),
        "lookup_trace_id": lookup.get("trace_id"),
        "lookup_span_count": lookup.get("span_count"),
        "endpoints": sorted({str(row.get("source")) for row in referenced_trace_rows}),
        "spans": sorted(
            ({field: row.get(field) for field in SPAN_FIELDS} for row in spans),
            key=lambda row: row["span_id"] or "",
        ),
        "leaf_errors": sorted(_reference(evidence, index).get("span_id", "") for index in leaf_indexes),
        "upstream_errors": sorted(_reference(evidence, index).get("span_id", "") for index in upstream_indexes),
        "references_valid": (
            all(row.get("tool") == TRACE_TOOL for row in referenced_trace_rows)
            and "span_id" not in lookup
            and len(set(span_indexes)) == len(span_indexes)
            and all(index in span_indexes for index in (*leaf_indexes, *upstream_indexes))
            and Counter(map(id, referenced_trace_rows)) == Counter(map(id, published))
        ),
    }


def _window_bound(value: str) -> str:
    return fixture_timestamp(value).astimezone(timezone.utc).isoformat()


def assess_case(case: dict[str, Any], report: dict[str, Any], fixture_url: str) -> dict[str, Any]:
    given, labels = case["inputs"], case["expected"]
    start, end = map(_window_bound, given["window"])
    scope = {"service": given["service"], "window_start": start, "window_end": end}
    historical = sorted(key for key in labels["observations"] if key != "http")
    endpoint_paths = {"http": f"/{given['service']}/", "logs": LOKI_PATH}
    expected_trace = labels["trace"]
    if expected_trace is not None:
        expected_trace = {
            **expected_trace, "endpoints": [fixture_url + TRACE_PATH + expected_trace["trace_id"]],
        }
    expected = {
        **labels, "incident": {**scope, **labels["incident"]}, "current_source": "http",
        "window_sources": historical,
        "evidence_sources": sorted(labels["observations"]),
        "source_scopes": {key: scope for key in historical},
        "source_endpoints": {key: fixture_url + endpoint_paths.get(key, QUERY_PATH) for key in labels["observations"]},
        "trace": expected_trace,
    }
    incident = _object(report.get("incident"), "report.incident", ("window_status",))
    evidence = _list(report.get("evidence"), "report.evidence", dict)
    if incident["window_status"] not in WINDOW_STATUSES or report.get("status") not in REPORT_STATUSES:
        raise ValueError("The report contains a malformed diagnosis or window status.")
    observations = {_source(row): row for row in evidence if row.get("tool") != TRACE_TOOL}
    actual = {
        "status": report.get("status"), "incident": incident, "observations": observations,
        "current_source": _source(_reference(evidence, incident.get("current_evidence_index"))),
        "window_sources": _sources(evidence, incident.get("window_evidence_indexes"), "report window_evidence_indexes"),
        "anomaly_sources": _sources(evidence, incident.get("anomaly_evidence_indexes"), "report anomaly_evidence_indexes"),
        "unavailable_sources": _sources(evidence, incident.get("unavailable_evidence_indexes"), "report unavailable_evidence_indexes"),
        "evidence_sources": sorted(_source(row) for row in evidence if row.get("tool") != TRACE_TOOL),
        "source_endpoints": {key: row.get("source") for key, row in observations.items()},
        "source_scopes": {
            key: {field: row.get(field) for field in scope} for key, row in observations.items() if key != "http"
        },
        "trace": _trace_observation(report, evidence),
    }
    checks = list(compare("", expected, actual))
    failed = [check["field"] for check in checks if not check["passed"]]
    expected_status, actual_status = expected["incident"]["window_status"], incident.get("window_status")
    deviations = []
    if actual_status == "anomaly_observed" and expected_status != actual_status:
        deviations.append("false_positive")
    if expected_status == "anomaly_observed" and expected_status != actual_status:
        deviations.append("false_negative")
    scope_fields = (
        "incident.service", "incident.window_start", "incident.window_end",
        "current_source", "window_sources", "evidence_sources", *SOURCE_LISTS, "source_scopes", "source_endpoints", "trace",
        "observations.logs.matched_entries", "observations.logs.out_of_scope_entries",
    )
    if any(field == key or field.startswith(key + ".") for field in failed for key in scope_fields):
        deviations.append("incorrect_attribution")
    if expected_status == "undetermined" and (
        actual_status == "no_anomaly_observed" or report.get("status") == "no_failure_observed"
    ):
        deviations.append("unsupported_clean")
    return {
        "passed": not failed, "deviations": deviations,
        "checks": [check("report_round_trip", True, True), *checks],
    }


def _run_case(case: dict[str, Any], destination: Path | None) -> dict[str, Any]:
    result = {"id": case["id"], "origin": case.get("origin")}
    try:
        _validate_labels(case)
        diagnosed, saved, base = collect_report(case)
        if saved != diagnosed:
            raise ValueError("The saved report differs from the CLI diagnosis.")
        assessed = assess_case(case, saved, base)
        if destination is not None:
            (destination / f"{case['id']}.json").write_text(json.dumps(saved, indent=2) + "\n", encoding="utf-8")
    except (KeyError, OSError, TypeError, ValueError, subprocess.TimeoutExpired) as error:
        return {**result, "passed": False, "execution_error": str(error)}
    return {**result, "task_id": saved["task_id"], **assessed}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cases", type=Path, default=CASES, help="Use an alternate labeled case file.")
    parser.add_argument("--reports", type=Path, help="Save the reports returned by the CLI in a new directory.")
    args = parser.parse_args()
    try:
        cases = load_cases(args.cases)
        if args.reports is not None:
            if any(not re.fullmatch(r"[a-z][a-z0-9-]{0,63}", case["id"]) for case in cases):
                raise ValueError("Report file names require case IDs with lowercase letters, digits or dashes.")
            args.reports.mkdir(parents=True)
    except (OSError, ValueError) as error:
        parser.error(str(error))

    outcomes = [_run_case(case, args.reports) for case in cases]
    errors = sum("execution_error" in case for case in outcomes)
    evaluated = [case for case in outcomes if "execution_error" not in case]
    mismatches = Counter(code for case in evaluated for code in case["deviations"])
    summary = {
        "evaluated": len(evaluated), "execution_errors": errors,
        "diagnostic_errors": {code: mismatches[code] for code in ERROR_TYPES},
    }
    passed = all(case["passed"] for case in outcomes)
    print(json.dumps({"passed": passed, "summary": summary, "cases": outcomes}, indent=2))
    return 0 if passed else 1


if __name__ == "__main__":
    sys.exit(main())
