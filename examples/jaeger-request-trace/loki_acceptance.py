"""Verify scoped historical diagnostics against isolated Loki and Jaeger servers."""

import argparse
import json
import os
from datetime import datetime, timezone
from http.client import HTTPException
from pathlib import Path
from time import monotonic, sleep, time
from urllib.parse import parse_qs, urlencode, urlsplit
from urllib.request import Request, urlopen
from uuid import uuid4

from acceptance import SampleHandler, cli, exchange, make_span, record, serve, wait_for_trace


NANO = 1_000_000_000
LOG_API = "/loki/api/v1"


def save(directory, name, value):
    (directory / name).write_text(json.dumps(value, indent=2) + "\n", encoding="utf-8")


def push(loki, tenant, rows):
    streams = {}
    for service, stamp, level, trace in rows:
        streams.setdefault(service, []).append([str(stamp), json.dumps({"level": level, "trace_id": trace})])
    payload = {"streams": [
        {"stream": {"service_name": service, "job": "loki-acceptance"}, "values": sorted(values)}
        for service, values in streams.items()
    ]}
    code, _ = exchange(loki + LOG_API + "/push", "POST", json.dumps(payload).encode(), {
        "Content-Type": "application/json", "X-Scope-OrgID": tenant,
    })
    assert code == 204, f"Loki fixture ingestion returned HTTP {code}"


def query(loki, tenant, selector, start, end, limit=500):
    url = loki + LOG_API + "/query_range?" + urlencode({
        "query": selector, "start": start, "end": end, "limit": limit, "direction": "backward",
    })
    with urlopen(Request(url, headers={"X-Scope-OrgID": tenant}), timeout=5) as reply:
        return json.load(reply)


def observation_service(state):
    class Observations(SampleHandler):
        def do_GET(self):
            path = urlsplit(self.path)
            if path.path == "/ready":
                self.reply(state["status"], {"status": "ready" if state["status"] == 200 else "failed"})
            elif path.path == "/api/v1/query_range":
                end = int(parse_qs(path.query)["end"][0])
                self.reply(200, {"status": "success", "data": {
                    "resultType": "matrix", "result": [{"values": [[end, "0"]]}],
                }})
            else:
                self.reply(404, {"error": "unexpected sample endpoint"})

    return Observations


def seed_trace(directory, query_url, otlp_url, trace_id, start):
    gateway, downstream = uuid4().hex[:16], uuid4().hex[:16]
    top = make_span(trace_id, gateway, "GET /checkout", start, 2, 502)
    top["endTimeUnixNano"] = str(start + 100_000_000)
    leaf = make_span(trace_id, downstream, "GET /orders", start + 1_000_000, 2, 503, gateway)
    leaf["endTimeUnixNano"] = str(start + 10_000_000)
    record(otlp_url, "gateway", top)
    record(otlp_url, "orders", leaf)
    raw, _ = wait_for_trace(query_url, trace_id, {gateway, downstream})
    (directory / "jaeger-raw.jsonl").write_bytes(raw)
    return downstream


def iso(seconds):
    return datetime.fromtimestamp(seconds, timezone.utc).isoformat()


def diagnose(directory, name, window, config="target.json", *, follow=False, plan=False):
    options = []
    if follow:
        options.append("--follow-traces")
    if plan:
        options.append("--plan")
    result = cli(directory, "diagnose-auto", "--config", config, "--incident-start", iso(window[0]),
                 "--incident-end", iso(window[1]), *options, f"Inspect {name}")
    return json.loads(result)


def check_report(directory, name, report, window_status, outcome, count, errors, *, complete=True):
    log = report["evidence"][1]
    assert (
        report["incident"]["window_status"], log["outcome"], log.get("matched_entries"),
        log.get("error_count"), log["scope_complete"],
    ) == (window_status, outcome, count, errors, complete), report
    save(directory, name + "-report.json", report)
    return report["task_id"]


def wait_for_loki(loki):
    deadline = monotonic() + 40
    while monotonic() < deadline:
        try:
            if exchange(loki + "/ready")[0] == 200:
                return
        except (OSError, HTTPException):
            pass
        sleep(0.5)
    raise RuntimeError("Loki did not become ready.")


def verify(directory, loki, jaeger, otlp):
    tenant = "fixture-" + uuid4().hex
    trace_id = uuid4().hex
    start = int(time()) - 600
    windows = {name: (start + offset, start + offset + 90) for name, offset in (
        ("baseline", 0), ("fault", 120), ("recovery", 240),
    )}
    fault_start, fault_end = (part * NANO for part in windows["fault"])
    downstream = seed_trace(directory, jaeger, otlp, trace_id, fault_end - 2 * NANO)
    push(loki, tenant, [
        ("gateway", fault_start - 1, "ERROR", uuid4().hex),
        ("gateway", fault_start, "INFO", None),
        ("gateway", fault_end, "ERROR", trace_id),
        ("gateway", fault_end + 1, "ERROR", uuid4().hex),
        ("neighbor", fault_end - 1, "ERROR", uuid4().hex),
        ("gateway", windows["recovery"][0] * NANO, "INFO", None),
    ])
    push(loki, tenant + "-other", [("gateway", fault_end - 2, "ERROR", uuid4().hex)])

    selector = '{service_name="gateway"}'
    expected = [str(fault_end), str(fault_start)]
    deadline = monotonic() + 25
    while True:
        raw = query(loki, tenant, selector, fault_start, fault_end + 1)
        stamps = [stamp for stream in raw["data"]["result"] for stamp, _ in stream["values"]]
        if stamps == expected:
            break
        if monotonic() >= deadline:
            raise RuntimeError(f"Loki scope check expected {expected}, received {stamps}")
        sleep(0.25)
    save(directory, "loki-fault-raw.json", raw)
    controls = {
        "adjacent_rows": query(loki, tenant, '{job="loki-acceptance"}', fault_start - 1, fault_end + 2),
        "other_tenant": query(loki, tenant + "-other", selector, fault_start, fault_end + 1),
    }
    assert sum(len(s["values"]) for s in controls["adjacent_rows"]["data"]["result"]) == 5
    assert sum(len(s["values"]) for s in controls["other_tenant"]["data"]["result"]) == 1
    save(directory, "loki-isolation-controls.json", controls)

    tasks = {}
    state = {"status": 200}
    with serve(observation_service(state)) as observations:
        target = {
            "health": {"service_url": observations + "/ready"},
            "prometheus": {"base_url": observations, "service": "gateway", "queries": {
                "error_rate": {"metric": "http_requests_total", "unit": "ratio", "threshold": 0.1},
            }},
            "loki": {"base_url": loki, "tenant": tenant},
            "jaeger": {"base_url": jaeger},
        }
        save(directory, "target.json", target)
        plan = diagnose(directory, "fault", windows["fault"], follow=True, plan=True)
        assert not (directory / "reports.sqlite3").exists()
        assert (plan["checks"][1]["selector"], plan["checks"][1]["tenant"]) == (selector, tenant)
        save(directory, "preview.json", plan)

        base = diagnose(directory, "baseline", windows["baseline"])
        tasks["baseline"] = check_report(directory, "baseline", base, "no_anomaly_observed", "observed", 0, 0)
        state["status"] = 503
        fault = diagnose(directory, "fault", windows["fault"], follow=True)
        tasks["fault"] = check_report(directory, "fault", fault, "anomaly_observed", "observed", 2, 1)
        assert fault["evidence"][0]["http_status"] == 503
        selected = fault["evidence"][1]["trace_candidates"]["candidates"]
        assert [(row["trace_id"], row["timestamp_unix_nano"]) for row in selected] == [(trace_id, str(fault_end))]
        traces = fault["incident_traces"]["followups"]
        assert len(traces) == 1 and traces[0]["trace"]["coverage"] == "linked"
        assert [fault["evidence"][i]["span_id"] for i in traces[0]["trace"]["leaf_error_evidence_indexes"]] == [downstream]

        state["status"] = 200
        recovery = diagnose(directory, "recovery", windows["recovery"])
        tasks["recovery"] = check_report(directory, "recovery", recovery, "no_anomaly_observed", "observed", 1, 0)
        assert recovery["evidence"][0]["http_status"] == 200

        save(directory, "limited.json", {**target, "loki": {**target["loki"], "max_entries": 1}})
        limited = diagnose(directory, "truncated", windows["fault"], "limited.json")
        tasks["truncated"] = check_report(directory, "truncated", limited, "anomaly_observed", "observed", 1, 1, complete=False)
        assert limited["evidence"][1]["truncated"]

        save(directory, "denied.json", {**target, "loki": {"base_url": loki}})
        denied = diagnose(directory, "denied", windows["fault"], "denied.json")
        tasks["denied"] = check_report(
            directory, "denied", denied, "undetermined", "missing", None, None, complete=False,
        )
        assert (denied["evidence"][1]["reason"], denied["evidence"][1]["http_status"]) == ("authentication_failed", 401)

        with serve(SampleHandler) as stopped:
            pass
        save(directory, "unavailable.json", {**target, "loki": {**target["loki"], "base_url": stopped}})
        unavailable = diagnose(directory, "unavailable", windows["fault"], "unavailable.json")
        tasks["unavailable"] = check_report(
            directory, "unavailable", unavailable, "undetermined", "missing", None, None, complete=False,
        )
        assert unavailable["evidence"][1]["reason"] == "transport_error"

    return {"tasks": tasks, "windows": windows, "trace_id": trace_id, "downstream_span_id": downstream}


def read_back(directory, receipt):
    tasks = receipt["tasks"]
    for scenario, identifier in tasks.items():
        report = json.loads(cli(directory, "report", identifier))
        assert report == json.loads((directory / f"{scenario}-report.json").read_text(encoding="utf-8"))
        (directory / f"{scenario}-report.md").write_text(
            cli(directory, "report", identifier, "--format", "markdown"), encoding="utf-8",
        )
    for before, after in (("baseline", "fault"), ("fault", "recovery"), ("fault", "truncated")):
        args = ("compare-incident", tasks[before], tasks[after])
        result = json.loads(cli(directory, *args))
        limitations = result["observations"][0]["limitations"]
        assert limitations == (["after_scope_incomplete"] if after == "truncated" else [])
        save(directory, f"{before}-to-{after}.json", result)
        (directory / f"{before}-to-{after}.md").write_text(
            cli(directory, *args, "--format", "markdown"), encoding="utf-8",
        )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--loki-url")
    parser.add_argument("--query-url")
    parser.add_argument("--otlp-url")
    parser.add_argument("--offline", action="store_true")
    args = parser.parse_args()
    directory = args.output.resolve()
    receipt_path = directory / "acceptance.json"
    if args.offline:
        receipt = json.loads(receipt_path.read_text(encoding="utf-8"))
        read_back(directory, receipt)
        print(json.dumps(receipt, indent=2))
        return
    endpoints = (args.loki_url, args.query_url, args.otlp_url)
    if not all(url and url.startswith("http://127.0.0.1:") for url in endpoints):
        parser.error("Supply --loki-url, --query-url and --otlp-url on the local loopback.")
    wait_for_loki(args.loki_url.rstrip("/"))
    directory.mkdir(parents=True, exist_ok=False)
    for name in ("OPSPILOT_LOKI_TOKEN", "OPSPILOT_PROMETHEUS_TOKEN", "OPSPILOT_JAEGER_TOKEN"):
        os.environ.pop(name, None)
    receipt = verify(directory, *(item.rstrip("/") for item in endpoints))
    save(directory, "acceptance.json", receipt)
    print(json.dumps(receipt, indent=2))


if __name__ == "__main__":
    main()
