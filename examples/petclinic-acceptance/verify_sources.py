"""Check the original PetClinic responses before handing off the read-only environment."""

import argparse
import json
from pathlib import Path
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from capture import customer_timestamp, local_origin, save


def load(path):
    return json.loads(path.read_text(encoding="utf-8-sig"))


def read(origin, path, **params):
    with urlopen(origin + path + ("?" + urlencode(params) if params else ""), timeout=10) as response:
        return response.read()


def fault_spans(raw, trace_id):
    spans = {}
    for line in raw.splitlines():
        for resource in json.loads(line)["result"]["resourceSpans"]:
            service = next(item["value"]["stringValue"] for item in resource["resource"]["attributes"]
                           if item["key"] == "service.name")
            for scope in resource["scopeSpans"]:
                for span in scope["spans"]:
                    assert span["traceId"] == trace_id
                    spans[span["spanId"]] = (service, span)
    for service, span in spans.values():
        if service == "customers-service" and span["kind"] == 2 and span["status"].get("code") == 2:
            caller_service, caller = spans[span["parentSpanId"]]
            assert caller_service == "api-gateway" and caller["kind"] == 3
            return {"trace_id": trace_id, "client_span_id": caller["spanId"], "server_span_id": span["spanId"]}
    raise ValueError(f"Trace {trace_id} has no confirmed customers-service server error.")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--read-origin", type=local_origin, required=True)
    parser.add_argument("--captures", type=Path, required=True)
    args = parser.parse_args()
    directory = args.captures
    windows = {label: load(directory / f"{label}.json") for label in "ABC"}
    statuses = {label: [row["http_status"] for row in window["requests"]] for label, window in windows.items()}
    assert statuses["A"] == statuses["C"] == [200] * 6 and statuses["B"] == [500] * 6
    fault = windows["B"]
    traces = []
    for request in fault["requests"][-3:]:
        trace_id = request["trace_id"]
        raw = read(args.read_origin, f"/traces/api/v3/traces/{trace_id}")
        (directory / f"trace-{trace_id}.jsonl").write_bytes(raw)
        traces.append(fault_spans(raw, trace_id))

    query = '{service_name="customers-service"}'
    customer = json.loads(read(
        args.read_origin, "/logs/loki/api/v1/query_range", query=query, limit=100,
        start=customer_timestamp(fault["start"]), end=customer_timestamp(fault["end"]) + 1,
    ))
    windows_with_logs = {json.loads(line)["trace_id"] for resource in customer["data"]["result"]
                         for _, line in resource["values"]}
    assert all(trace["trace_id"] in windows_with_logs for trace in traces)
    save(directory / "raw-fault-customer-logs.json", customer)

    start = customer_timestamp(fault["start"]) // 1_000_000_000
    end = customer_timestamp(fault["end"]) // 1_000_000_000
    query = 'sum by (status) (rate(http_server_requests_seconds_count{job="api-gateway"}[20s]))'
    metrics = json.loads(read(args.read_origin, "/prometheus/api/v1/query_range", query=query, start=start, end=end, step=5))
    assertions = [value for series in metrics["data"]["result"] if series["metric"].get("status") == "500"
                  for _, value in series["values"]]
    assert any(float(value) > 0 for value in assertions)
    save(directory / "raw-fault-metrics.json", metrics)
    assert json.loads(read(args.read_origin, "/health"))
    for path in ("/logs/loki/api/v1/push", "/traces/v1/traces", "/actuator/prometheus"):
        try:
            urlopen(Request(args.read_origin + path, data=b"{}", method="POST"), timeout=5).close()
        except HTTPError as error:
            if error.code == 404:
                continue
            raise
        raise AssertionError(f"Unexpected acceptance of POST {path}.")
    save(directory / "source-verification.json", {
        "live_statuses": statuses, "confirmed_downstream_traces": traces, "metrics_have_500_samples": True,
        "write_routes_rejected": True,
    })
    print(f"Verified {len(traces)} raw fault traces, matching customer logs and HTTP 500 metric samples.")


if __name__ == "__main__":
    main()
