"""Replay native acceptance responses through the historical diagnosis CLI."""

import argparse
import json
from contextlib import ExitStack, contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import Thread
from urllib.parse import urlsplit

from blind_evidence import SERVICE, score_report
from run import LOKI_RANGE, METRIC, QUESTION, RATE_LIMIT, TENANT, TRACE, cli, write_json


EXPECTED_ACTIONS = {
    "A": [],
    "B": ["verify_upstream_availability", "review_trace_gap"],
    "C": ["verify_upstream_timeout", "review_trace_gap"],
    "D": ["review_trace_gap"],
    "E": ["review_trace_gap"],
    "F": [],
    "G": ["verify_source"],
}
PROBE_ACTIONS = {"verify_upstream_availability": 503, "verify_upstream_timeout": 504}


@contextmanager
def source(reply):
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            result = reply(urlsplit(self.path).path)
            if result is None:
                self.close_connection = True
                return
            status, body = result
            self.send_response(status)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, format, *args):
            pass

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        thread = Thread(target=server.serve_forever, kwargs={"poll_interval": 0.05})
        thread.start()
        try:
            yield f"http://127.0.0.1:{server.server_port}"
        finally:
            server.shutdown()
            thread.join()


def read_json(path):
    return json.loads(path.read_text(encoding="utf-8"))


def verify_checks(case, report, original):
    checks = report["next_checks"]
    if [check["action"] for check in checks] != EXPECTED_ACTIONS[case]:
        raise ValueError(f"Unexpected suggestions in {case}: {checks!r}")
    incident = report["incident"]
    evidence = report["evidence"]
    for check in checks:
        indexes = check["evidence_indexes"]
        if (
            not indexes or check["evidence_index"] != indexes[0] or len(set(indexes)) != len(indexes)
            or any(type(index) is not int or not 0 <= index < len(evidence) for index in indexes)
        ):
            raise ValueError("A recommendation points outside its own report.")
        action = check["action"]
        scope = check["scope"]
        if scope["service"] != SERVICE:
            raise ValueError("A recommendation named an unexpected service.")
        if action in PROBE_ACTIONS:
            probe = evidence[incident["current_evidence_index"]]
            if (
                indexes != [incident["current_evidence_index"]] or probe["tool"] != "inspect_service_health"
                or probe["http_status"] != PROBE_ACTIONS[action]
                or scope != {"service": SERVICE, "observed_at": probe["observed_at"]}
            ):
                raise ValueError("A current check borrowed historical evidence.")
            continue
        if [scope.get("window_start"), scope.get("window_end")] != original["window"] or "observed_at" in scope:
            raise ValueError("A historical check changed its window.")
        if action == "verify_source":
            index = indexes[0]
            if (
                len(indexes) != 1 or index not in incident["unavailable_evidence_indexes"] or "trace_id" in scope
                or evidence[index]["tool"] != "inspect_service_metrics" or evidence[index]["outcome"] == "observed"
            ):
                raise ValueError("A source check omitted the failed metrics read.")
            continue

        trace_id = scope.get("trace_id")
        details = report["incident_traces"]
        log_index = details["log_evidence_index"]
        log = evidence[log_index]
        candidates = log["trace_candidates"]["candidates"]
        if (
            trace_id not in original["spans"] or log_index not in incident["window_evidence_indexes"]
            or log["service"] != SERVICE or [log["window_start"], log["window_end"]] != original["window"]
            or log["tool"] != "inspect_service_log"
        ):
            raise ValueError("A trace check lacks native log and trace evidence for the request.")
        followup = next(
            (row for row in details["followups"] if candidates[row["candidate_index"]]["trace_id"] == trace_id),
            None,
        )
        if not followup or "trace" not in followup:
            raise ValueError("A trace check lacks its matching request lookup.")
        if len(indexes) < 3:
            raise ValueError("A trace check omitted its lookup, log, or unconfirmed span.")
        lookup, cited_log, *spans = indexes
        available_spans = followup["trace"]["span_evidence_indexes"]
        if (
            lookup != followup["lookup_evidence_index"] or cited_log != log_index
            or evidence[lookup]["tool"] != "inspect_request_trace" or evidence[lookup]["trace_id"] != trace_id
            or any(index not in available_spans or evidence[index]["trace_id"] != trace_id
                   or evidence[index]["status"] not in ("unknown", "unset") for index in spans)
        ):
            raise ValueError("A trace check cites evidence from a different request or source.")


def replay(archive, directory):
    control = archive / "control"
    old_diagnosis = archive / "diagnosis"
    original_tasks = read_json(control / "tasks.json")
    old_case = original_tasks["B"]["task_id"]
    old = json.loads(cli(old_diagnosis, "report", old_case))
    if old != read_json(old_diagnosis / "B-report.json"):
        raise ValueError("The archived v2.3 JSON report changed.")
    if cli(old_diagnosis, "report", old_case, "--format", "markdown") != (
        old_diagnosis / "B-report.md"
    ).read_text(encoding="utf-8"):
        raise ValueError("The archived v2.3 Markdown report changed.")
    earlier, later = (original_tasks[case]["task_id"] for case in ("B", "D"))
    if json.loads(cli(old_diagnosis, "compare-incident", earlier, later)) != read_json(old_diagnosis / "B-D.json"):
        raise ValueError("The archived v2.3 comparison changed.")
    if cli(old_diagnosis, "compare-incident", earlier, later, "--format", "markdown") != (
        old_diagnosis / "B-D.md"
    ).read_text(encoding="utf-8"):
        raise ValueError("The archived v2.3 Markdown comparison changed.")

    state = {}

    def traced(path):
        if path not in state["traces"]:
            return 404, b'{"error":{"httpCode":404,"message":"No traces found"}}'
        return 200, state["traces"][path]

    results = {}
    with ExitStack() as endpoints:
        probe = endpoints.enter_context(source(lambda _: (state["http"], b""))) + "/trace/1"
        loki = endpoints.enter_context(source(lambda _: (200, state["logs"])))
        metrics = endpoints.enter_context(source(lambda _: None if state["metrics"] is None else (200, state["metrics"])))
        jaeger = endpoints.enter_context(source(traced))
        write_json(directory / "target.json", {
            "health": {"service_url": probe},
            "loki": {"base_url": loki, "tenant": TENANT},
            "prometheus": {"base_url": metrics, "service": SERVICE, "step_seconds": 5,
                           "queries": {"error_rate": {"metric": METRIC, "unit": "ratio", "threshold": RATE_LIMIT}}},
            "jaeger": {"base_url": jaeger},
        })
        for case in EXPECTED_ACTIONS:
            phase = control / case
            original = read_json(phase / "frozen-expected.json")
            log_phase = control / {"D": "B", "E": "C", "G": "F"}.get(case, case)
            state.update(
                http=original["current_http"],
                logs=(log_phase / f"loki-{SERVICE}.json").read_bytes(),
                metrics=(phase / "prometheus.json").read_bytes() if original["metric"]["outcome"] == "observed" else None,
                traces={TRACE + key: (phase / f"jaeger-{key}.jsonl").read_bytes() for key in original["spans"]},
            )
            start, end = original["window"]
            report = json.loads(cli(
                directory, "diagnose-auto", "--config", "target.json", "--incident-start", start,
                "--incident-end", end, "--follow-traces", QUESTION,
                urls=(probe, loki + LOKI_RANGE, metrics + "/api/v1/query_range", jaeger + TRACE),
            ))
            if not score_report(original, report)["passed"]:
                raise ValueError(f"Replay changed the v2.3 observations for case {case}.")
            verify_checks(case, report, original)
            task_id = report["task_id"]
            if json.loads(cli(directory, "report", task_id)) != report:
                raise ValueError("The new stored report differs from the diagnosis.")
            write_json(directory / f"{case}-report.json", report)
            (directory / f"{case}-report.md").write_text(
                cli(directory, "report", task_id, "--format", "markdown"), encoding="utf-8",
            )
            results[case] = {"task_id": task_id, "actions": EXPECTED_ACTIONS[case]}

    for earlier, later in ("BD", "CE", "FG"):
        args = ("compare-incident", results[earlier]["task_id"], results[later]["task_id"])
        comparison = json.loads(cli(directory, *args))
        if comparison["window_relation"] != "same_window":
            raise ValueError("The new reports cannot be compared by their original window.")
        write_json(directory / f"{earlier}-{later}.json", comparison)
    write_json(directory / "verification.json", results)
    return results


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--archive", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    output = args.output.resolve()
    output.mkdir(parents=True)
    print(json.dumps(replay(args.archive.resolve(), output), indent=2))


if __name__ == "__main__":
    main()
