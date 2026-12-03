"""Check saved reports against the experiment's original read-only responses."""

import argparse
import json
from collections import Counter
from datetime import datetime
from pathlib import Path
from urllib.parse import urlencode
from urllib.request import urlopen

from ingest_logs import nanos
from workload import loopback_url


def load(path: Path) -> dict | list:
    return json.loads(path.read_text(encoding="utf-8-sig"))


def read_source(args, path: str, filename: str, **query) -> dict:
    if args.recorded is not None:
        body = (args.recorded / filename).read_bytes()
    else:
        url = f"{args.origin}{path}"
        if query:
            url += "?" + urlencode(query)
        with urlopen(url, timeout=10) as response:
            body = response.read()
    payload = json.loads(body)
    (args.output / filename).write_bytes(body)
    return payload


def rows(payload: dict, service: str):
    assert payload["status"] == "success"
    for stream in payload["data"]["result"]:
        assert stream["stream"]["service_name"] == service
        for stamp, row, *_ in stream["values"]:
            yield stamp, json.loads(row)


def report_timestamp(value: str) -> str:
    if not value.endswith("+00:00"):
        raise ValueError("Expected a UTC timestamp in the saved Loki report.")
    whole, _, fraction = value.removesuffix("+00:00").partition(".")
    return str(nanos(whole + "+00:00") + int(fraction.ljust(9, "0")))


def check_spans(raw: dict, caller: dict, receiver: dict) -> None:
    spans = {}
    for group in raw["result"]["resourceSpans"]:
        service = next(item["value"]["stringValue"] for item in group["resource"]["attributes"] if item["key"] == "service.name")
        for scope in group["scopeSpans"]:
            for span in scope["spans"]:
                spans[span["spanId"]] = service, span
    for expected, kind in ((caller, 3), (receiver, 2)):
        service, actual = spans[expected["span_id"]]
        assert service == expected["service"] and actual["traceId"] == expected["trace_id"]
        assert actual["name"] == expected["operation"] and actual["kind"] == kind
        assert actual["status"]["code"] == 2 and expected["status"] == "error"
        assert actual.get("parentSpanId") == expected["parent_span_id"]
    assert receiver["parent_span_id"] == caller["span_id"]


def read_metric(args, report: dict, capture: dict, filename: str) -> int:
    metric = next(row for row in report["evidence"] if row["tool"] == "inspect_service_metrics")
    window = {
        "start": int(datetime.fromisoformat(metric["evaluation_start"]).timestamp()),
        "end": int(datetime.fromisoformat(capture["end"]).timestamp()), "step": metric["step_seconds"],
    }
    raw = read_source(args, "/prometheus/api/v1/query_range", filename, query=metric["expression"], **window)
    series, = raw["data"]["result"]
    values = [float(sample[1]) for sample in series["values"]]
    assert metric["outcome"] == "observed" and values
    assert metric["sample_count"] == len(values) and metric["peak_value"] == max(values) == 0
    return len(values)


def verify_windows(args, reports: list[dict]) -> dict:
    verified = {}
    for phase, report, status in zip(("healthy", "fault", "recovered"), reports, (200, 422, 200)):
        capture = load(args.experiment / f"{phase}.json")
        requests = capture["requests"]
        assert len(requests) == 6 and {item["status"] for item in requests} == {status}
        incident = report["incident"]
        assert [incident["window_start"], incident["window_end"]] == [capture["start"], capture["end"]]
        assert incident["current_health"] == "healthy"
        expected_window_state = "anomaly_observed" if status == 422 else "no_anomaly_observed"
        assert incident["window_status"] == expected_window_state
        start, end = nanos(capture["start"]), nanos(capture["end"])
        raw = read_source(args, "/logs/loki/api/v1/query_range", f"{phase}-frontend.raw.json",
                          query='{service_name="frontend"}', start=start, end=end + 1, limit=100, direction="backward")
        data = list(rows(raw, "frontend"))
        anomalies = [(stamp, item) for stamp, item in data if item.get("status_code") == 422]
        assert {item["trace_id"] for _, item in anomalies} == ({r["trace_id"] for r in requests} if status == 422 else set())
        if status == 422:
            assert len(anomalies) == len(requests) and all(item["level"] == "INFO" for _, item in anomalies)
            assert {request["body"]["code"] for request in requests} == {"PAYMENT_FAILED"}
        assert {r["cart_trace_id"] for r in requests} <= {row["trace_id"] for _, row in data if row.get("status_code") == 200}
        log = next(row for row in report["evidence"] if row["tool"] == "inspect_service_log")
        assert log["scope_complete"] and log["status_match_count"] == len(anomalies) and log["error_count"] == 0
        candidates = log["trace_candidates"]["candidates"]
        assert [candidate["trace_id"] for candidate in candidates] == [row["trace_id"] for _, row in anomalies[:3]]
        for candidate in candidates:
            stamp, row = data[candidate["loki_row"] - 1]
            assert (candidate["timestamp_unix_nano"], candidate["level"], candidate["http_status"]) == (
                stamp, row["level"], row["status_code"],
            )
        verified[phase] = {
            "task_id": report["task_id"], "http": status, "status_matches": len(anomalies),
            "window_status": expected_window_state, "candidate_count": len(candidates),
            "metric_samples": read_metric(args, report, capture, f"{phase}-prometheus.raw.json"),
        }
    return verified


def verify_supplement(args, fault: dict, supplement: dict) -> dict:
    check = supplement["downstream_log_check"]
    trace_id = check["trace_id"]
    assert check["original_task_id"] == fault["task_id"] and check["service"] == "payment" and check["result"] == "matched"
    caller = fault["evidence"][check["caller_evidence_index"]]
    receiver = fault["evidence"][check["downstream_evidence_index"]]
    assert caller["service"] == "checkout" and caller["trace_id"] == receiver["trace_id"] == trace_id
    raw = read_source(args, f"/traces/api/v3/traces/{trace_id}", "payment-trace.raw.json")
    check_spans(raw, caller, receiver)

    start, end = map(nanos, (check["window_start"], check["window_end"]))
    raw = read_source(args, "/logs/loki/api/v1/query_range", "payment-loki.raw.json",
                      query='{service_name="payment"}', start=start, end=end + 1, limit=100, direction="backward")
    data = list(rows(raw, "payment"))
    matching = Counter((stamp, row["level"]) for stamp, row in data if row.get("trace_id") == trace_id)
    excluded = {row["trace_id"] for _, row in data if row.get("trace_id") != trace_id}
    requests = load(args.experiment / "fault.json")["requests"]
    fault_ids = {request["trace_id"] for request in requests}
    assert trace_id in fault_ids and excluded == fault_ids - {trace_id}
    assert {level for _, level in matching} == {"INFO", "WARN"}
    provenance = load(args.experiment / "loki-projection.json")
    native = Counter((item["time_unix_nano"], item["native_severity"].upper()) for item in provenance
                     if item["service"] == "payment" and item.get("trace_id") == trace_id)
    assert native == matching
    evidence = supplement["evidence"][check["evidence_index"]]
    assert evidence["scope_complete"] and evidence["matched_entries"] == sum(matching.values())
    reported = Counter((report_timestamp(row["timestamp"]), row["level"])
                       for row in evidence["trace_log_records"])
    assert matching == reported
    return {
        "task_id": supplement["task_id"], "trace_id": trace_id, "downstream_evidence_index": check["downstream_evidence_index"],
        "levels": sorted(level for _, level in matching), "excluded_payment_trace_ids": len(excluded),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument("--origin", type=loopback_url, help="Read from the running experiment.")
    source.add_argument("--recorded", type=Path, help="Read from a prior verification's raw responses.")
    parser.add_argument("--experiment", type=Path, required=True)
    parser.add_argument("--reports", nargs=3, metavar=("HEALTHY", "FAULT", "RECOVERED"), type=Path, required=True)
    parser.add_argument("--supplement", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    args.output.mkdir(exist_ok=False, parents=True)
    reports = [load(path) for path in args.reports]
    result = {"windows": verify_windows(args, reports),
              "supplement": verify_supplement(args, reports[1], load(args.supplement))}
    (args.output / "verification.json").write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(result))


if __name__ == "__main__":
    main()
