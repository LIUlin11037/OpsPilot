"""Interrupt a saved incident during a trace query and continue on loopback."""

import argparse
import json
import os
import subprocess
import sys
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from queue import Empty, SimpleQueue
from threading import Event, Thread
from urllib.parse import parse_qs, urlsplit

from investigation_recovery_demo import _running


A, B, C = (char * 32 for char in "abc")
TRACE = "/api/v3/traces/"
METRICS = "/api/v1/query_range"


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        route = urlsplit(self.path)
        self.server.requests.append(route.path)
        if route.path == "/ready":
            self.reply(200 if self.server.recovered else 503, {})
        elif route.path == METRICS:
            end = int(parse_qs(route.query)["end"][0])
            self.reply(200, {"status": "success", "data": {"resultType": "matrix", "result": [{"values": [[end, "0.5"]]}]}})
        elif route.path in (TRACE + A, TRACE + B, TRACE + C):
            trace_id = route.path.removeprefix(TRACE)
            if trace_id == B:
                try:
                    entered, release = self.server.gates.get_nowait()
                except Empty:
                    pass
                else:
                    entered.set()
                    release.wait(12)
            self.reply(200, {"result": {"resourceSpans": trace_resources(trace_id, self.server.trace_times[trace_id])}})
        else:
            self.reply(404, {})

    def reply(self, status, data):
        payload = json.dumps(data).encode()
        try:
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)
        except (BrokenPipeError, ConnectionResetError):
            pass

    def log_message(self, format, *args):
        pass


def trace_resources(trace_id, start_ns):
    resources = []
    for service, span, parent in (("orders", "1" * 16, ""), ("inventory", "2" * 16, "1" * 16)):
        resources.append({
            "resource": {"attributes": [{"key": "service.name", "value": {"stringValue": service}}]},
            "scopeSpans": [{"spans": [{
                "traceId": trace_id, "spanId": span, "parentSpanId": parent, "name": "GET /order", "kind": 2,
                "startTimeUnixNano": str(start_ns), "endTimeUnixNano": str(start_ns + 200_000_000),
                "status": {"code": 2},
            }]}],
        })
    return resources


def save(directory, name, value):
    (directory / name).write_text(json.dumps(value, indent=2) + "\n", encoding="utf-8")


def run_demo(directory):
    environment = {key: value for key, value in os.environ.items() if key not in {
        "OPSPILOT_PROMETHEUS_TOKEN", "OPSPILOT_JAEGER_TOKEN",
    }}
    command = [sys.executable, "-m", "opspilot", "--db", str(directory / "reports.sqlite3")]

    def cli(*args, code=0):
        result = subprocess.run([*command, *args], env=environment, capture_output=True, encoding="utf-8", timeout=25)
        if result.returncode != code:
            raise RuntimeError(f"{args[0]} returned {result.returncode}: {result.stderr.strip()}")
        return json.loads(result.stdout) if code == 0 else result.stderr.strip()

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        server.requests = []
        server.gates = SimpleQueue()
        server.recovered = False
        base = f"http://127.0.0.1:{server.server_port}"
        target = directory / "target.json"
        save(directory, target.name, {
            "health": {"service_url": base + "/ready", "service_log_path": "service.jsonl"},
            "prometheus": {"base_url": base, "service": "orders", "queries": {
                "error_rate": {"metric": "http_requests_total", "unit": "ratio", "threshold": 0.1},
            }},
            "jaeger": {"base_url": base, "timeout_seconds": 4},
        })
        finish = datetime.now(timezone.utc).replace(microsecond=0) - timedelta(seconds=5)
        start = finish - timedelta(seconds=90)
        server.trace_times = {trace_id: (int(finish.timestamp()) - index) * 1_000_000_000
                              for index, trace_id in enumerate((A, B, C), 1)}
        rows = [json.dumps({
            "service": "orders", "level": "ERROR", "trace_id": trace_id,
            "timestamp": (finish - timedelta(seconds=index)).isoformat(),
        }) + "\n" for index, trace_id in enumerate((A, B, C), 1)]
        log = directory / "service.jsonl"
        log.write_text("".join(rows), encoding="utf-8")
        (directory / "original-log.jsonl").write_bytes(log.read_bytes())
        options = ["diagnose-auto", "--config", str(target), "--incident-start", start.isoformat(),
                   "--incident-end", finish.isoformat(), "--follow-traces", "Investigate the stored window"]
        runner = Thread(target=server.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True)
        runner.start()
        try:
            plan = cli(*options, "--plan")
            assert not server.requests and not (directory / "reports.sqlite3").exists()
            entered, release = Event(), Event()
            server.gates.put((entered, release))
            try:
                with _running([*command, *options], environment) as original:
                    assert entered.wait(15), "Task did not reach its second trace lookup."
                    assert original.stderr is not None
                    line = original.stderr.readline()
                    assert line.startswith("OpsPilot investigation task: "), line
                    task_id = line.split()[-1]
                    interrupted = cli("task", task_id)
                    assert interrupted["status"] == "unfinished"
                    assert [item["outcome"] for item in interrupted["attempts"]] == ["observed"] * 4 + ["started"]
                    assert interrupted["checkpoint"]["incident_traces"]["followups"][0]["trace"]["trace_id"] == A
                    original.kill()
                    original.wait(10)
            finally:
                release.set()

            target.rename(directory / "original-target.json")
            log.write_text(rows[2], encoding="utf-8")
            server.recovered = True
            entered, release = Event(), Event()
            server.gates.put((entered, release))
            with _running([*command, "resume", task_id], environment) as resumed:
                try:
                    assert entered.wait(15), "The resume runner did not retry the unfinished lookup."
                    competing = cli("resume", task_id, code=1)
                    assert "already has an active runner" in competing
                finally:
                    release.set()
                stdout, stderr = resumed.communicate(timeout=15)
                assert resumed.returncode == 0, stderr
            report = json.loads(stdout)
            assert report["task_id"] == task_id
            original_evidence = interrupted["checkpoint"]["evidence"]
            assert report["evidence"][:len(original_evidence)] == original_evidence
            assert report["evidence"][0]["http_status"] == 503
            traces = report["incident_traces"]["followups"]
            assert [item["trace"]["trace_id"] for item in traces[:2]] == [A, B]
            assert traces[2]["skipped_reason"] == "lookup_limit_exhausted"
            for item in traces[:2]:
                assert all(report["evidence"][i]["trace_id"] == item["trace"]["trace_id"]
                           for i in item["trace"]["span_evidence_indexes"])
            completed = cli("task", task_id)
            assert completed["status"] == "completed" and completed["checkpoint"]["evidence"] == report["evidence"]
            assert [a["outcome"] for a in completed["attempts"]] == ["observed"] * 4 + ["interrupted", "observed"]
            assert cli("resume", task_id) == cli("report", task_id) == report
            resumed_requests = list(server.requests)
            assert resumed_requests == ["/ready", METRICS, TRACE + A, TRACE + B, TRACE + B]

            fresh = cli("recheck", task_id)
            assert fresh["previous_task_id"] == task_id and fresh["task_id"] != task_id
            assert fresh["evidence"][0]["http_status"] == 200
            assert fresh["evidence"][0]["observed_at"] > report["evidence"][0]["observed_at"]
            assert server.requests[len(resumed_requests):] == ["/ready", METRICS, TRACE + C]
        finally:
            server.shutdown()
            runner.join()
    comparison = cli("compare-incident", task_id, fresh["task_id"])
    assert comparison["window_relation"] == "same_window"
    receipt = {"task_id": task_id, "recheck_task_id": fresh["task_id"], "requests": resumed_requests,
               "competing_resume": competing, "attempts": completed["attempts"]}
    for name, value in (("acceptance.json", receipt), ("preview.json", plan), ("before-interruption.json", interrupted),
                        ("resumed-report.json", report), ("recheck-report.json", fresh), ("comparison.json", comparison)):
        save(directory, name, value)
    return receipt


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", required=True, type=Path)
    directory = parser.parse_args().output.resolve()
    directory.mkdir(parents=True, exist_ok=False)
    print(json.dumps(run_demo(directory), indent=2))


if __name__ == "__main__":
    main()
