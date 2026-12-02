"""Capture and score a real, isolated HAProxy onboarding exercise."""

import argparse
import json
import re
import subprocess
import sys
from pathlib import Path
from time import monotonic, sleep, time
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen
from uuid import uuid4

from native_evidence import access_records, loki_payload


HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "envoy-blind-test"))
from run import LOKI_RANGE, check, cli, request, timestamp, write_json


TENANT = "haproxy-onboarding"
METRIC = "haproxy_backend_http_responses_total"
METRIC_RANGE = "/api/v1/query_range"
QUESTION = "Investigate the configured route in the selected window."
ROWS = 6
WINDOW_SECONDS = 65
TRAFFIC_OFFSET_SECONDS = 12
NANOSECONDS = 1_000_000_000
CASES = {
    "A": ("healthy", 200, "--", None),
    "B": ("refused", 503, "SC", "upstream_connect_failure"),
    "C": ("slow", 504, "sH", "upstream_timeout"),
    "D": ("upstream_503", 503, "--", None),
    "E": ("healthy", 200, "--", None),
}
SIGNALS = {
    "status_field": "status_code", "marker_field": "termination_state",
    "markers": {
        "SC": {"category": "upstream_connect_failure", "status": 503},
        "sH": {"category": "upstream_timeout", "status": 504},
    },
}


def http_probe(url, sample):
    req = Request(url, headers={"X-OpsPilot-Sample": sample})
    try:
        response = urlopen(req, timeout=5)
    except HTTPError as error:
        response = error
    with response:
        return {"status": response.code, "upstream": response.headers.get("X-OpsPilot-Upstream")}


def until_ready(observe, expect, label, timeout=45):
    deadline = monotonic() + timeout
    while monotonic() < deadline:
        try:
            value = observe()
            if expect(value):
                return value
        except (OSError, URLError):
            pass
        sleep(0.3)
    raise RuntimeError(f"{label} did not become ready.")


def verify_report(report, truth, current_http):
    incident = report["incident"]
    rows = report["evidence"]
    check(incident["service"] == "target", "Diagnosis picked the wrong service.")
    check([incident["window_start"], incident["window_end"]] == truth["window"], "Diagnosis changed the window.")
    check(rows[incident["current_evidence_index"]]["http_status"] == current_http, "Current probe differs.")
    summary = report["gateway_failure_evidence"]
    index = summary["evidence_index"]
    native = truth["loki_target"]
    log = rows[index]
    check(index in incident["window_evidence_indexes"] and log["tool"] == "inspect_service_log"
          and log["service"] == "target" and log["matched_entries"] == ROWS
          and summary["coverage"] == "complete", "Unexpected log scope, record count, or coverage.")
    (metric,) = (rows[i] for i in incident["window_evidence_indexes"] if rows[i]["tool"] == "inspect_service_metrics")
    check(metric["outcome"] == "observed" and metric["sample_count"] == 2
          and metric["peak_value"] == (0.0 if truth["status"] == 200 else 1.0),
          f"Prometheus did not capture the target response-rate change: {metric!r}.")
    source = [row for stream in native["data"]["result"] for row in stream["values"]]
    check(len(source) == ROWS, "The target Loki result does not contain exactly the tagged target requests.")
    expected_unknown = ROWS if truth["status"] >= 500 and truth["category"] is None else 0
    check(summary["unknown_count"] == expected_unknown, "Incorrect unknown count.")
    if truth["category"] is None:
        check(summary["classifications"] == [], "A bare status was elevated to a gateway classification.")
        return
    (classified,) = summary["classifications"]
    check(classified["category"] == truth["category"] and classified["count"] == ROWS
          and incident["window_status"] == "anomaly_observed", "Expected native gateway fault was not preserved.")
    samples = classified["samples"]
    check(len(samples) == 3 and len({sample["loki_row"] for sample in samples}) == 3, "Incorrect sample limit.")
    for sample in samples:
        stamp, entry = source[sample["loki_row"] - 1]
        parsed = json.loads(entry)
        check(
            "trace_id" not in sample and sample["timestamp_unix_nano"] == stamp
            and sample["status"] == int(parsed["status_code"]) == truth["status"]
            and sample["markers"] == [parsed["termination_state"]] == [truth["marker"]],
            "Report sample does not identify the matching native access log row.",
        )


class Experiment:
    def __init__(self, context, project, output):
        self.compose = ["docker", "--context", context, "compose", "-p", project, "-f", str(HERE / "compose.yaml")]
        self.output = output
        self.control = output / "control"
        self.handoff = output / "handoff"
        self.selftest = output / "selftest"

    def docker(self, *args):
        result = subprocess.run([*self.compose, *args], capture_output=True, encoding="utf-8", timeout=30)
        check(result.returncode == 0, result.stderr.strip())
        return result.stdout.strip()

    def endpoint(self, service, port):
        value = self.docker("port", service, str(port))
        check(re.fullmatch(r"127\.0\.0\.1:[0-9]+", value), f"Expected a loopback-only port for {service}.")
        return f"http://{value}"

    def set_mode(self, mode):
        script = ("from pathlib import Path; p = Path('/tmp/opspilot-v26-mode.new'); "
                  f"p.write_text({mode!r}, encoding='ascii'); p.replace('/tmp/opspilot-v26-mode')")
        self.docker("exec", "-T", "backend", "python", "-c", script)
        until_ready(
            lambda: self.docker("exec", "-T", "backend", "cat", "/tmp/opspilot-v26-observed"),
            lambda value: value == mode, "Backend control",
        )

    def loki_read(self, service, start, end):
        query = urlencode({
            "query": f'{{service_name="{service}"}}', "start": start * NANOSECONDS,
            "end": end * NANOSECONDS + 1, "limit": 501, "direction": "backward",
        })
        status, body = request(self.loki + LOKI_RANGE + "?" + query, headers={"X-Scope-OrgID": TENANT})
        check(status == 200, f"Loki read returned HTTP {status}.")
        return json.loads(body)

    def capture(self, case, truth):
        mode, expected, marker, category = truth
        self.set_mode(mode)
        start = int(time()) + 1
        end = start + WINDOW_SECONDS
        # Leave time for baseline scrapes and keep the traffic inside both rate evaluations.
        sleep(max(0, start + TRAFFIC_OFFSET_SECONDS - time()))
        traffic = {}
        for _ in range(ROWS):
            for route, endpoint in (("target", self.target), ("neighbor", self.neighbor)):
                sample = uuid4().hex[:16]
                traffic[sample] = {"service": route, **http_probe(endpoint, sample)}
        native = ""

        def read_access():
            nonlocal native
            native = self.docker("logs", "--no-color", "--no-log-prefix", "gateway")
            return access_records(native, traffic.keys())

        rows = until_ready(read_access, lambda result: len(result) == ROWS * 2, f"Native log records for {case}")
        for sample, response in traffic.items():
            service, stamp, status, observed_marker = rows[sample]
            target = response["service"] == "target"
            expected_header = mode if target and mode not in ("refused", "slow") else None if target else "healthy"
            check(service == response["service"] and int(status) == response["status"] == (expected if target else 200)
                  and observed_marker == (marker if target else "--") and response["upstream"] == expected_header,
                  f"Native response disagreed with the controlled condition: {case}, {sample}, {response}, {rows[sample]}.")
            check(start * NANOSECONDS <= int(stamp) <= end * NANOSECONDS, f"Native timestamp outside {case}.")
        status, _ = request(self.loki + "/loki/api/v1/push", body=json.dumps(loki_payload(rows)).encode(), headers={
            "Content-Type": "application/json", "X-Scope-OrgID": TENANT,
        })
        check(status == 204, f"Loki rejected captured logs with HTTP {status}.")
        sleep(max(0, end + 0.2 - time()))
        window = [timestamp(start), timestamp(end)]
        phase = self.control / case
        phase.mkdir()
        (phase / "haproxy.log").write_text(native, encoding="utf-8")
        write_json(phase / "responses.json", traffic)
        target_log = self.loki_read("target", start, end)
        neighbor_log = self.loki_read("neighbor", start, end)
        for service, result in (("target", target_log), ("neighbor", neighbor_log)):
            log_rows = [value for stream in result["data"]["result"] for value in stream["values"]]
            expected_rows = {sample for sample, row in rows.items() if row[0] == service}
            observed_rows = []
            for stamp, entry in log_rows:
                parsed = json.loads(entry)
                sample = parsed["sample"]
                check(rows.get(sample) == (service, stamp, parsed["status_code"], parsed["termination_state"]),
                      f"Loki changed the native value or scope for {case}, {sample}.")
                observed_rows.append(sample)
            check(len(observed_rows) == ROWS and set(observed_rows) == expected_rows,
                  f"Loki did not return the complete {service} capture.")
        truth = {
            "window": window, "mode": mode, "status": expected, "marker": marker, "category": category,
            "loki_target": target_log,
        }
        write_json(phase / "expected.json", truth)
        write_json(phase / "loki-neighbor.json", neighbor_log)
        return truth

    def run(self):
        self.control.mkdir(parents=True)
        self.handoff.mkdir()
        self.selftest.mkdir()
        origin = self.endpoint("gateway", 8080)
        self.target, self.neighbor = origin + "/target", origin + "/neighbor"
        self.loki = self.endpoint("loki", 3100)
        self.metrics = self.endpoint("prometheus", 9090)
        for url in (self.target, self.loki + "/ready", self.metrics + "/-/ready"):
            until_ready(lambda: request(url)[0], lambda status: status == 200, url)
        write_json(self.control / "images.json", {
            "gateway": self.docker("exec", "-T", "gateway", "haproxy", "-v"),
            "compose": json.loads(self.docker("images", "--format", "json")),
        })
        config = {
            "health": {"service_url": self.target},
            "loki": {"base_url": self.loki, "tenant": TENANT, "gateway_signals": SIGNALS},
            "prometheus": {"base_url": self.metrics, "service": "target", "step_seconds": 5, "queries": {
                "error_rate": {"metric": METRIC, "unit": "ratio", "threshold": 0.1},
            }},
        }
        write_json(self.selftest / "target.json", config)
        urls = (self.target, self.loki + LOKI_RANGE, self.metrics + METRIC_RANGE)
        tasks, windows, expected_cases = {}, {}, {}
        for case, condition in CASES.items():
            truth = self.capture(case, condition)
            windows[case], expected_cases[case] = truth["window"], truth
            tasks[case] = self.diagnose(case, truth, urls, truth["status"])
            print(f"{case} verified, task {tasks[case]}", flush=True)
        for case in ("B", "C"):
            recovery = f"{case}-recovered"
            tasks[recovery] = self.diagnose(recovery, expected_cases[case], urls, 200)
            self.compare(tasks, case, recovery)
        self.compare(tasks, "B", "D")
        self.compare(tasks, "A", "E")
        write_json(self.control / "selftest-tasks.json", tasks)
        write_json(self.handoff / "target.example.json", config)
        write_json(self.handoff / "windows.json", windows)
        guide = HERE.parents[1] / "docs/first-haproxy-onboarding.md"
        (self.handoff / "guide.md").write_bytes(guide.read_bytes())
        print(f"Independent handoff ready: {self.handoff}", flush=True)

    def diagnose(self, case, truth, urls, current):
        start, end = truth["window"]
        args = ("diagnose-auto", "--config", "target.json", "--incident-start", start, "--incident-end", end)
        preview = json.loads(cli(self.selftest, *args, "--plan", QUESTION))
        check(preview["checks"][1]["gateway_signals"] == SIGNALS, "Preview lost the gateway field mapping.")
        report = json.loads(cli(self.selftest, *args, QUESTION, urls=urls))
        verify_report(report, truth, current)
        task = report["task_id"]
        check(json.loads(cli(self.selftest, "report", task)) == report, "Saved report changed on readback.")
        write_json(self.selftest / f"{case}.json", report)
        (self.selftest / f"{case}.md").write_text(
            cli(self.selftest, "report", task, "--format", "markdown"), encoding="utf-8",
        )
        return task

    def compare(self, tasks, before, after):
        comparison = json.loads(cli(self.selftest, "compare-incident", tasks[before], tasks[after]))
        relation = "same_window" if after.endswith("-recovered") else "after_window_later"
        check(comparison["window_relation"] == relation, "Saved reports changed their historical scopes.")
        write_json(self.selftest / f"{before}-{after}.json", comparison)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--context", required=True)
    parser.add_argument("--project", required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if not re.fullmatch(r"opspilot-v26-haproxy(?:-[a-z0-9-]+)?", args.project):
        parser.error("--project must use the isolated opspilot-v26-haproxy prefix.")
    Experiment(args.context, args.project, args.output.resolve()).run()


if __name__ == "__main__":
    main()
