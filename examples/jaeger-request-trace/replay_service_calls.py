"""Replay saved Jaeger and Envoy response bodies through the v2.8 CLI."""

import argparse
import json
import sys
from pathlib import Path


sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "envoy-blind-test"))
from replay_next_checks import read_json, replay, source
from run import TRACE, cli, timestamp, write_json


SPAN_FIELDS = (
    "trace_id", "span_id", "parent_span_id", "service", "operation", "kind", "status",
    "start_time_unix_nano", "end_time_unix_nano",
)
FAULT = "downstream-fault"
TITLE = "Service call evidence for"


def save(directory, label, report):
    task_id = report["task_id"]
    assert json.loads(cli(directory, "report", task_id)) == report, label
    markdown = cli(directory, "report", task_id, "--format", "markdown")
    write_json(directory / f"{label}.json", report)
    (directory / f"{label}.md").write_text(markdown, encoding="utf-8")
    return markdown


def verify_downstream(report, trace):
    (call,) = trace["service_calls"]["calls"]
    assert call["outcome"] == "downstream_error_recorded"
    assert call["suggested_check"] == "inspect_downstream_logs"
    assert trace["service_calls"]["omitted_count"] == 0
    caller = report["evidence"][call["caller_evidence_index"]]
    receiver = report["evidence"][call["downstream_evidence_index"]]
    assert (caller["service"], caller["kind"], caller["status"]) == ("gateway", "client", "error")
    assert (receiver["service"], receiver["kind"], receiver["status"]) == ("orders", "server", "error")
    assert receiver["parent_span_id"] == caller["span_id"]
    assert receiver["trace_id"] == caller["trace_id"] == trace["trace_id"]
    return call


def verify_jaeger(archive, directory):
    cases = read_json(archive / "verification.json")
    originals = {case["scenario"]: read_json(archive / f"{case['scenario']}-report.json") for case in cases}
    raw = {TRACE + case["trace_id"]: (archive / f"{case['scenario']}-raw.jsonl").read_bytes() for case in cases}
    for case in cases:
        label, old_id = case["scenario"], case["task_id"]
        assert json.loads(cli(archive, "report", old_id)) == originals[label]
        assert cli(archive, "report", old_id, "--format", "markdown") == (
            archive / f"{label}-report.md"
        ).read_text(encoding="utf-8")
    directory.mkdir()
    verified = {}
    with source(lambda path: (200, raw[path]) if path in raw else (404, b"")) as jaeger:
        write_json(directory / "target.json", {"jaeger": {"base_url": jaeger}})
        for case in cases:
            label, trace_id = case["scenario"], case["trace_id"]
            report = json.loads(cli(
                directory, "diagnose-auto", "--config", "target.json", "--trace-id", trace_id,
                f"Inspect {label}", urls=(jaeger + TRACE,),
            ))
            trace = report["request_trace"]
            old = originals[label]
            assert {key: value for key, value in trace.items() if key != "service_calls"} == old["request_trace"]
            assert report["status"] == old["status"]
            for index in trace["span_evidence_indexes"]:
                assert all(report["evidence"][index][field] == old["evidence"][index][field] for field in SPAN_FIELDS)
            markdown = save(directory, label, report)
            call = None
            if label == FAULT:
                call = verify_downstream(report, trace)
                assert TITLE in markdown and "Downstream error recorded" in markdown
            else:
                assert "service_calls" not in trace and TITLE not in markdown
            verified[label] = {"task_id": report["task_id"], "coverage": trace["coverage"], "call": call}

        fault = originals[FAULT]
        trace_id = fault["request_trace"]["trace_id"]
        ingress = next(row for row in fault["evidence"] if row.get("service") == "gateway" and row.get("kind") == "server")
        event_seconds = ingress["start_time_unix_nano"] // 1_000_000_000
        (directory / "historical.jsonl").write_text(json.dumps({
            "timestamp": timestamp(event_seconds), "service": "gateway", "level": "ERROR", "trace_id": trace_id,
        }) + "\n", encoding="utf-8")
        empty_metrics = b'{"status":"success","data":{"resultType":"matrix","result":[]}}'
        with source(lambda _: (200, b"")) as health, source(lambda _: (200, empty_metrics)) as metrics:
            write_json(directory / "incident.json", {
                "health": {"service_url": health + "/ready", "service_log_path": "historical.jsonl"},
                "prometheus": {"base_url": metrics, "service": "gateway", "queries": {
                    "error_rate": {"metric": "http_requests_total", "unit": "ratio", "threshold": 0.1},
                }},
                "jaeger": {"base_url": jaeger},
            })
            window = (timestamp(event_seconds - 70), timestamp(event_seconds + 10))
            urls = (jaeger + TRACE, health + "/ready", metrics + "/api/v1/query_range")
            report = json.loads(cli(
                directory, "diagnose-auto", "--config", "incident.json", "--incident-start", window[0],
                "--incident-end", window[1], "--follow-traces", "Investigate the gateway", urls=urls,
            ))
            again = json.loads(cli(directory, "recheck", report["task_id"], urls=urls))
    for label, row in (("historical", report), ("historical-recheck", again)):
        (followup,) = row["incident_traces"]["followups"]
        call = verify_downstream(row, followup["trace"])
        assert call["caller_evidence_index"] > followup["lookup_evidence_index"]
        assert TITLE in save(directory, label, row)
        verified[label] = {"task_id": row["task_id"], "coverage": followup["trace"]["coverage"], "call": call}
    comparison = json.loads(cli(directory, "compare-incident", report["task_id"], again["task_id"]))
    assert comparison["window_relation"] == "same_window"
    assert comparison["before"]["trace_followups"]["entries"][0]["followup"] == report["incident_traces"]["followups"][0]
    write_json(directory / "historical-comparison.json", comparison)
    return verified


def verify_envoy(archive, directory):
    directory.mkdir()
    verified = replay(archive, directory)
    for label in ("B", "C", "D", "E"):
        report = read_json(directory / f"{label}-report.json")
        followups = report["incident_traces"]["followups"]
        assert len(followups) == 3
        for followup in followups:
            (call,) = followup["trace"]["service_calls"]["calls"]
            assert call["outcome"] == "downstream_unconfirmed" and call["reason"] == "downstream_span_missing"
            assert call["downstream_service"] is None and call["downstream_evidence_index"] is None
            caller = report["evidence"][call["caller_evidence_index"]]
            context = report["evidence"][call["caller_context_evidence_index"]]
            assert (caller["kind"], caller["status"], context["kind"], context["status"]) == (
                "client", "unset", "server", "error",
            )
            assert caller["service"] == context["service"] == "envoy-front-proxy"
            assert caller["parent_span_id"] == context["span_id"]
        assert TITLE in (directory / f"{label}-report.md").read_text(encoding="utf-8")
        verified[label]["unconfirmed_calls"] = len(followups)
    return verified


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--jaeger-archive", type=Path, required=True)
    parser.add_argument("--envoy-archive", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    output = args.output.resolve()
    output.mkdir(parents=True)
    results = {
        "jaeger": verify_jaeger(args.jaeger_archive.resolve(), output / "jaeger"),
        "envoy": verify_envoy(args.envoy_archive.resolve(), output / "envoy"),
    }
    write_json(output / "verification.json", results)
    print(json.dumps(results, indent=2))


if __name__ == "__main__":
    main()
