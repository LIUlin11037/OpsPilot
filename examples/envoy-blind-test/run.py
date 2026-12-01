"""Capture a real Envoy experiment and score read-only OpsPilot reports."""

import argparse
import json
import os
import subprocess
import sys
from collections import Counter, defaultdict
from datetime import datetime, timezone
from pathlib import Path
from time import monotonic, sleep, time
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode, urlsplit
from urllib.request import Request, urlopen
from uuid import uuid4

from blind_evidence import NEIGHBOR, SERVICE, score_report, spans_from_jaeger, verify_rates, wait_for_access_snapshot


HERE = Path(__file__).resolve().parent
UPSTREAM_SHA = "113d63ca8c87a978865d12370b99ace90e55dcea"
TENANT = "envoy-blind-test"
METRIC = "envoy_http_downstream_rq_xx"
WINDOW_SECONDS = 70
NANOSECONDS = 10**9
OBSERVATION_STEP = 5
RATE_LIMIT = 0.1
QUESTION = "Investigate the configured route in the selected window."
LOKI_RANGE = "/loki/api/v1/query_range"
TRACE = "/api/v3/traces/"

READ_CLI = r"""
import json
import re
import runpy
import sys
from urllib.parse import urlsplit

paths = {int(port): value for port, value in json.loads(sys.argv.pop(1)).items()}

def scope(event, args):
    if event == "socket.getaddrinfo" and (args[0] != "127.0.0.1" or args[1] not in paths):
        raise RuntimeError("The investigation resolved an address outside the read scope.")
    if event in ("socket.connect", "socket.sendto"):
        address = args[1]
        if not isinstance(address, tuple) or address[0] != "127.0.0.1" or address[1] not in paths:
            raise RuntimeError("The investigation contacted an address outside the read scope.")
    if event == "http.client.send":
        connection, data = args
        first_line = bytes(data).split(b"\r\n", 1)[0].split()
        if len(first_line) != 3 or first_line[0] != b"GET":
            raise RuntimeError("The investigation can send only HTTP GET requests.")
        request = urlsplit(first_line[1].decode("ascii"))
        path = paths.get(connection.port)
        if path == "/api/v3/traces/":
            allowed = not request.query and re.fullmatch(r"/api/v3/traces/[a-f0-9]{32}", request.path)
        else:
            allowed = request.path == path and (not request.query or path.endswith("/query_range"))
        if request.scheme or request.netloc or request.fragment or not allowed:
            raise RuntimeError("The investigation requested a path outside the read scope.")

sys.addaudithook(scope)
runpy.run_module("opspilot", run_name="__main__", alter_sys=True)
"""


def write_json(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def check(condition, message):
    if not condition:
        raise RuntimeError(message)


def request(url, *, body=None, headers=None):
    parsed = urlsplit(url)
    check(parsed.scheme == "http" and parsed.hostname == "127.0.0.1" and parsed.username is None,
          "The experiment only accepts local HTTP endpoints.")
    try:
        with urlopen(Request(url, data=body, headers=headers or {}), timeout=5) as response:
            return response.status, response.read()
    except HTTPError as error:
        with error:
            return error.code, error.read()


def timestamp(seconds):
    return datetime.fromtimestamp(seconds, timezone.utc).isoformat()


def cli(directory, *args, urls=()):
    allowed = {parsed.port: parsed.path for parsed in map(urlsplit, urls)}
    environment = {key: value for key, value in os.environ.items()
                   if not key.startswith(("OPSPILOT_", "LANGCHAIN_", "LANGSMITH_"))}
    environment["PYTHONIOENCODING"] = "utf-8"
    result = subprocess.run(
        [sys.executable, "-c", READ_CLI, json.dumps(allowed), "--db", "reports.sqlite3", *args],
        cwd=directory, env=environment, capture_output=True, encoding="utf-8", timeout=40,
    )
    check(result.returncode == 0, result.stderr)
    return result.stdout


class Experiment:
    def __init__(self, directory, context, upstream):
        self.control = directory / "control"
        self.diagnosis = directory / "diagnosis"
        self.control.mkdir(parents=True)
        self.diagnosis.mkdir()
        revision = subprocess.check_output(["git", "-C", str(upstream), "rev-parse", "HEAD"], encoding="utf-8").strip()
        check(revision == UPSTREAM_SHA, "Use the fixed Envoy examples revision from the guide.")
        self.compose = ["docker", "--context", context, "compose", "-p", "opspilot-v23-envoy", "-f", str(HERE / "compose.yaml")]
        self.environment = {**os.environ, "OPSPILOT_ENVOY_EXAMPLES": str(upstream)}
        self.target = self.endpoint("gateway", 10000) + "/trace/1"
        self.neighbor = self.endpoint("gateway", 10001) + "/trace/2"
        self.loki = self.endpoint("loki", 3100)
        self.prometheus = self.endpoint("prometheus", 9090)
        self.jaeger = self.endpoint("jaeger", 16686)
        self.tasks = {}

    def docker(self, *args):
        result = subprocess.run([*self.compose, *args], env=self.environment,
                                capture_output=True, encoding="utf-8", timeout=30)
        check(result.returncode == 0, result.stderr)
        return result.stdout.strip()

    def endpoint(self, service, port):
        return "http://" + self.docker("port", service, str(port))

    def wait_status(self, url, expected=200):
        deadline = monotonic() + 40
        while monotonic() < deadline:
            try:
                if request(url)[0] == expected:
                    return
            except (OSError, URLError):
                pass
            sleep(0.5)
        raise RuntimeError(f"{url} did not reach HTTP {expected}.")

    def native_metrics(self):
        return self.docker("exec", "-T", "prometheus", "wget", "-qO-", "http://gateway:9901/stats/prometheus")

    def push_logs(self, rows):
        streams = defaultdict(list)
        for row in rows:
            streams[row["service"]].append([str(row["timestamp_unix_nano"]), json.dumps(row)])
        payload = {"streams": [
            {"stream": {"service_name": service}, "values": values} for service, values in streams.items()
        ]}
        status, body = request(
            self.loki + "/loki/api/v1/push", body=json.dumps(payload).encode(),
            headers={"Content-Type": "application/json", "X-Scope-OrgID": TENANT},
        )
        check(status == 204, f"Loki rejected native logs with HTTP {status}: {body!r}")

    def log_query(self, service, window):
        start, end = window
        url = self.loki + LOKI_RANGE + "?" + urlencode({
            "query": f'{{service_name="{service}"}}', "start": start * NANOSECONDS,
            "end": end * NANOSECONDS + 1, "limit": 500, "direction": "backward",
        })
        status, body = request(url, headers={"X-Scope-OrgID": TENANT})
        check(status == 200, f"Control Loki query returned HTTP {status}.")
        return json.loads(body)

    def traffic(self, name, status, flags):
        phase = self.control / name
        phase.mkdir()
        before = self.native_metrics()
        start = int(time()) + 1
        end = start + WINDOW_SECONDS
        sleep(max(0, start - time()))
        sent = {}
        while time() < end - 2:
            for service, url, expected in ((SERVICE, self.target, status), (NEIGHBOR, self.neighbor, 200)):
                identifier = uuid4().hex
                returned, _ = request(url, headers={"X-Blind-Request": identifier})
                check(returned == expected, f"{service} returned HTTP {returned}; expected {expected}.")
                sent[identifier] = {"service": service, "status": returned}
            sleep(0.45)
        sleep(max(0, end - time()))
        after = self.native_metrics()
        (phase / "envoy-metrics-before.prom").write_text(before + "\n", encoding="utf-8")
        (phase / "envoy-metrics-after.prom").write_text(after + "\n", encoding="utf-8")
        write_json(phase / "requests.json", sent)
        raw, observed = wait_for_access_snapshot(
            lambda: self.docker("logs", "--no-log-prefix", "--no-color", "gateway"), sent.keys(),
        )
        (phase / "envoy-access.log").write_text(raw + "\n", encoding="utf-8")
        for row in observed:
            check(sent[row["request_id"]] == {"service": row["service"], "status": row["status"]},
                  "Native log service or status differs from the HTTP workload.")
            check(start * NANOSECONDS <= row["timestamp_unix_nano"] <= end * NANOSECONDS,
                  "A controlled request fell outside its recorded window.")
            if row["service"] == SERVICE and flags:
                check(flags.intersection(row["flags"].split(",")), f"Unexpected control response flags {row['flags']}.")
        check_native_counter_delta(before, after, Counter((row["service"], row["status"] // 100) for row in observed))
        self.push_logs(observed)
        for service in (SERVICE, NEIGHBOR):
            expected = {row["request_id"] for row in observed if row["service"] == service}
            deadline = monotonic() + 12
            while True:
                payload = self.log_query(service, (start, end))
                actual = [
                    json.loads(line)["request_id"] for stream in payload["data"]["result"] for _, line in stream["values"]
                ]
                if len(actual) == len(expected) and set(actual) == expected:
                    break
                check(set(actual) <= expected and len(actual) == len(set(actual)) and monotonic() < deadline,
                      f"Loki scope mismatch for {service} ({len(actual)}/{len(expected)}).")
                sleep(0.3)
            write_json(phase / f"loki-{service}.json", payload)
        return (start, end), [row for row in observed if row["service"] == SERVICE]

    def metric_sample(self, window, path, total_requests, error_requests, *, missing):
        start, end = window
        scope = f'job="{SERVICE}"'
        total = f'sum(rate({METRIC}{{{scope}}}[1m]))'
        errors = f'sum(rate({METRIC}{{{scope},status=~"5.."}}[1m]))'
        expression = f"(({errors} or (0 * {total})) / {total}) and on() ({total} > 0)"
        params = urlencode({"query": expression, "start": start + 60, "end": end, "step": OBSERVATION_STEP})
        try:
            status, body = request(self.prometheus + "/api/v1/query_range?" + params)
        except (URLError, OSError) as error:
            check(missing, str(error))
            write_json(path, {"error": str(error), "query": expression})
            return {"outcome": "missing"}
        check(not missing and status == 200, f"Unexpected Prometheus control HTTP status {status}.")
        path.write_bytes(body)
        series, = json.loads(body)["data"]["result"]
        values = [float(value) for _, value in series["values"]]
        check(len(values) == (end - start - 60) // OBSERVATION_STEP + 1,
              "Prometheus did not cover all evaluation points.")
        verify_rates(values, total_requests, error_requests)
        return {"outcome": "observed", "peak_value": max(values), "sample_count": len(values),
                "threshold_exceeded": max(values) > RATE_LIMIT}

    def expected(self, case, window, rows, status, *, missing=False):
        phase = self.control / case
        phase.mkdir(exist_ok=True)
        errors = sorted((row for row in rows if row["status"] >= 500),
                        key=lambda row: row["timestamp_unix_nano"], reverse=True)
        metric = self.metric_sample(window, phase / "prometheus.json", len(rows), len(errors), missing=missing)
        candidates = [{"trace_id": row["trace_id"], "timestamp_unix_nano": str(row["timestamp_unix_nano"])}
                      for row in errors[:3]]
        spans = {}
        for entry in candidates:
            trace_id = entry["trace_id"]
            url = self.jaeger + TRACE + trace_id
            self.wait_status(url)
            _, raw = request(url)
            (phase / f"jaeger-{trace_id}.jsonl").write_bytes(raw)
            spans[trace_id] = spans_from_jaeger(raw, trace_id)
            check(spans[trace_id], "The exact native trace contains no span.")
        findings = ["inspect_service_log"] if errors else []
        if metric.get("threshold_exceeded"):
            findings.append("inspect_service_metrics")
        actual, _ = request(self.target)
        check(actual == status, f"Current HTTP probe changed before diagnosis: {actual}.")
        expected = {
            "window": [timestamp(seconds) for seconds in window], "current_http": status,
            "historical_status": "anomaly_observed" if findings else "undetermined" if missing else "no_anomaly_observed",
            "status": "undetermined" if findings or missing or status != 200 else "no_failure_observed",
            "log": {"outcome": "observed", "scope_complete": True, "error_count": len(errors), "matched_entries": len(rows)},
            "metric": metric, "trace_candidates": candidates, "spans": spans, "anomalies": findings,
            "unavailable": ["inspect_service_metrics"] if missing else [],
        }
        with (phase / "frozen-expected.json").open("x", encoding="utf-8") as file:
            json.dump(expected, file, ensure_ascii=False, indent=2)
        return expected

    def diagnose(self, case, window, expected):
        start, end = [timestamp(seconds) for seconds in window]
        target = {
            "health": {"service_url": self.target},
            "loki": {"base_url": self.loki, "tenant": TENANT},
            "prometheus": {"base_url": self.prometheus, "service": SERVICE, "step_seconds": OBSERVATION_STEP,
                           "queries": {"error_rate": {"metric": METRIC, "unit": "ratio", "threshold": RATE_LIMIT}}},
            "jaeger": {"base_url": self.jaeger},
        }
        write_json(self.diagnosis / "target.json", target)
        args = ("diagnose-auto", "--config", "target.json", "--incident-start", start,
                "--incident-end", end, "--follow-traces", QUESTION)
        plan = json.loads(cli(self.diagnosis, *args, "--plan"))
        write_json(self.diagnosis / f"{case}-plan.json", plan)
        began = monotonic()
        report = json.loads(cli(self.diagnosis, *args, urls=(
            self.target, self.loki + LOKI_RANGE, self.prometheus + "/api/v1/query_range", self.jaeger + TRACE,
        )))
        task = report["task_id"]
        saved = json.loads(cli(self.diagnosis, "report", task))
        elapsed = round(monotonic() - began, 3)
        check(saved == report, "The stored report differs from the diagnosis.")
        write_json(self.diagnosis / f"{case}-report.json", report)
        try:
            verdict = score_report(expected, saved)
        except (KeyError, TypeError, ValueError) as error:
            verdict = {"passed": False, "deviations": [], "scoring_error": str(error)}
        self.tasks[case] = {"task_id": task, "readback_seconds": elapsed, **verdict}
        write_json(self.control / "tasks.json", self.tasks)
        print(f"{case} {task} {elapsed}s {'passed' if verdict['passed'] else 'score mismatch'}", flush=True)

    def run_case(self, case, capture, status, *, missing=False):
        window, rows = capture
        expected = self.expected(case, window, rows, status, missing=missing)
        self.diagnose(case, window, expected)

    def capture(self):
        self.wait_status(self.target)
        self.wait_status(self.neighbor)
        self.wait_status(self.loki + "/ready")
        self.wait_status(self.prometheus + "/-/ready")
        self.wait_status(self.jaeger + "/")
        baseline = self.traffic("A", 200, set())
        self.run_case("A", baseline, 200)
        self.docker("stop", "service-1")
        try:
            self.wait_status(self.target, 503)
            unavailable = self.traffic("B", 503, {"UF", "UH", "UC"})
            self.run_case("B", unavailable, 503)
        finally:
            self.docker("start", "service-1")
            self.wait_status(self.target)
        self.docker("pause", "service-1")
        try:
            self.wait_status(self.target, 504)
            timed_out = self.traffic("C", 504, {"UT"})
            self.run_case("C", timed_out, 504)
        finally:
            self.docker("unpause", "service-1")
            self.wait_status(self.target)
        self.run_case("D", unavailable, 200)
        self.run_case("E", timed_out, 200)
        recovered = self.traffic("F", 200, set())
        self.run_case("F", recovered, 200)
        self.docker("stop", "prometheus")
        try:
            self.run_case("G", recovered, 200, missing=True)
        finally:
            self.docker("start", "prometheus")
        check(all(item["passed"] for item in self.tasks.values()), "A blind diagnosis deviated from its frozen evidence.")


def check_native_counter_delta(before, after, counts):
    def values(text):
        counters = {}
        for line in text.splitlines():
            if not line.startswith(METRIC + "{"):
                continue
            tags, _, value = line.partition("} ")
            labels = dict(part.split("=", 1) for part in tags.split("{", 1)[1].split(","))
            prefix = labels.get("envoy_http_conn_manager_prefix")
            code = labels.get("envoy_response_code_class")
            if prefix in ('"target"', '"neighbor"') and code is not None:
                service = SERVICE if prefix == '"target"' else NEIGHBOR
                counters[service, int(code.strip('"'))] = int(float(value))
        return counters

    first, second = values(before), values(after)
    for key in first.keys() | second.keys() | counts.keys():
        delta = second.get(key, 0) - first.get(key, 0)
        expected = counts.get(key, 0)
        check(delta == expected, f"Native counter for {key} changed by {delta}; workload counted {expected}.")


def offline(directory):
    tasks = json.loads((directory / "control" / "tasks.json").read_text(encoding="utf-8"))
    diagnosis = directory / "diagnosis"
    check(set(tasks) == set("ABCDEFG"), "The experiment did not complete seven diagnoses.")
    expected = {}
    reports = {}
    for case, record in tasks.items():
        task = record["task_id"]
        report = json.loads(cli(diagnosis, "report", task))
        reports[case] = report
        check(report == json.loads((diagnosis / f"{case}-report.json").read_text(encoding="utf-8")),
              f"Stored report for {case} changed.")
        label = directory / "control" / case / "frozen-expected.json"
        expected[case] = json.loads(label.read_text(encoding="utf-8"))
        record.update(score_report(expected[case], report))
        (diagnosis / f"{case}-report.md").write_text(
            cli(diagnosis, "report", task, "--format", "markdown"), encoding="utf-8",
        )
    for earlier, later in ("AB", "AC", "BD", "CE", "BF", "CF", "FG"):
        identifiers = [tasks[case]["task_id"] for case in (earlier, later)]
        args = ("compare-incident", *identifiers)
        result = json.loads(cli(diagnosis, *args))
        relation = "same_window" if expected[earlier]["window"] == expected[later]["window"] else "after_window_later"
        check(result["window_relation"] == relation, f"Incorrect window relation for {earlier}-{later}.")
        for side, case in (("before", earlier), ("after", later)):
            observed = result[side]
            check_comparison_side(result, side, observed, reports[case])
        if later == "G":
            metric, = [row for row in result["observations"] if row["kind"] == "metric"]
            check("after_unavailable" in metric["limitations"], "The missing source was lost in comparison.")
        write_json(diagnosis / f"{earlier}-{later}.json", result)
        (diagnosis / f"{earlier}-{later}.md").write_text(
            cli(diagnosis, *args, "--format", "markdown"), encoding="utf-8",
        )
    write_json(directory / "offline-verification.json", tasks)
    print(json.dumps(tasks, indent=2))
    check(all(item["passed"] for item in tasks.values()), "A blind diagnosis deviated from its frozen evidence.")


def check_comparison_side(comparison, side, observed, report):
    summary = report["incident"]
    evidence = report["evidence"]
    task = report["task_id"]
    current = summary["current_evidence_index"]
    check(observed["task_id"] == task and observed["window"] == summary and observed["status"] == report["status"]
          and observed["current_http"] == {"evidence_index": current, "evidence": evidence[current]},
          f"Comparison lost summary evidence for {task}.")
    expected_rows = {index: evidence[index] for index in summary["window_evidence_indexes"]}
    rows = [pair[side] for pair in comparison["observations"]]
    check(len(rows) == len(expected_rows) and {
        row["evidence_index"]: row["evidence"] for row in rows if row is not None
    } == expected_rows, f"Comparison lost historical observations for {task}.")
    details = report["incident_traces"]
    traces = observed["trace_followups"]
    log_index = details["log_evidence_index"]
    candidates = evidence[log_index].get("trace_candidates", {}).get("candidates", [])
    expected_traces = []
    for followup in details["followups"]:
        lookup = followup.get("lookup_evidence_index")
        expected_traces.append({
            "candidate": candidates[followup["candidate_index"]], "followup": followup,
            "lookup_reason": evidence[lookup].get("reason") if lookup is not None else None,
        })
    check(traces == {"log_evidence_index": log_index, "stop_reason": details["stop_reason"], "entries": expected_traces},
          f"Comparison lost trace follow-up evidence for {task}.")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("capture", "offline"))
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--envoy-examples", type=Path)
    parser.add_argument("--docker-context", default="default")
    args = parser.parse_args()
    output = args.output.resolve()
    if args.mode == "offline":
        offline(output)
    else:
        if args.envoy_examples is None:
            parser.error("capture requires --envoy-examples")
        output.mkdir(parents=True)
        Experiment(output, args.docker_context, args.envoy_examples.resolve()).capture()


if __name__ == "__main__":
    main()
