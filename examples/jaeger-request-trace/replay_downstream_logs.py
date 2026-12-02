"""Check v2.9 against the saved v2.8 reports and controlled Loki responses."""

import argparse
import json
import shutil
from datetime import datetime
from pathlib import Path
from time import sleep

from replay_service_calls import cli, read_json, save, source, write_json


QUERY_PATH = "/loki/api/v1/query_range"


def prepare(archive, directory, filename):
    directory.mkdir()
    original = read_json(archive / filename)
    shutil.copyfile(archive / "reports.sqlite3", directory / "reports.sqlite3")
    assert json.loads(cli(directory, "report", original["task_id"])) == original
    return original


def loki_payload(case, service, trace_id, end):
    adjacent_trace = "f" * 32 if trace_id != "f" * 32 else "e" * 32

    def entry(when, trace, code):
        return [str(when), json.dumps({
            "trace_id": trace, "level": "ERROR", "error_code": code,
            "http_status": 503, "message": "private example log message",
        })]

    rows = [] if case == "empty" else [entry(end, trace_id, "EXAMPLE_ERROR")]
    streams = [{"stream": {"service_name": service}, "values": rows}]
    if case == "partial":
        rows.extend([entry(end, adjacent_trace, "OTHER_TRACE"), entry(end + 1, trace_id, "LATER")])
        streams.append({"stream": {"service_name": "neighbor"}, "values": [entry(end, trace_id, "OTHER_SERVICE")]})
    return json.dumps({"status": "success", "data": {"resultType": "streams", "result": streams}}).encode()


def replay(archive, directory):
    investigation = prepare(archive / "jaeger", directory / "jaeger", "historical.json")
    gateway_only = prepare(archive / "envoy", directory / "envoy", "B-report.json")
    (followup,) = investigation["incident_traces"]["followups"]
    trace = followup["trace"]
    (call,) = trace["service_calls"]["calls"]
    incident = investigation["incident"]
    end = int(datetime.fromisoformat(incident["window_end"]).timestamp()) * 1_000_000_000
    db = directory / "jaeger"
    expected = {
        "matched": ("matched", 1, None), "partial": ("partial", 1, None), "empty": ("no_matches", 0, None),
        "denied": ("unavailable", 0, "access_denied"), "timeout": ("unavailable", 0, "request_timeout"),
    }
    results = {}
    for case, (result, count, reason) in expected.items():
        requests = []

        def respond(path):
            requests.append(path)
            if case == "timeout":
                sleep(1)
                return None
            if case == "denied":
                return 403, b"private Loki response"
            return 200, loki_payload(case, call["downstream_service"], trace["trace_id"], end)

        with source(respond) as base_url:
            config = db / f"{case}-loki.json"
            write_json(config, {"base_url": base_url, "timeout_seconds": 0.35})
            selection = ("--loki-config", str(config), "--evidence-index", str(call["downstream_evidence_index"]))
            command = ("check-downstream-logs", investigation["task_id"], *selection)
            preview = json.loads(cli(db, *command, "--plan"))
            assert (preview["trace_id"], preview["service"]) == (trace["trace_id"], call["downstream_service"])
            assert (preview["window_start"], preview["window_end"]) == (incident["window_start"], incident["window_end"])
            assert not requests
            if case == "matched":
                try:
                    cli(directory / "envoy", "check-downstream-logs", gateway_only["task_id"], *selection)
                except RuntimeError as error:
                    assert gateway_only["task_id"] in str(error) and "unique downstream" in str(error)
                else:
                    raise AssertionError("The gateway-only report started a downstream log check.")
                assert not requests
            report = json.loads(cli(db, *command, urls=(base_url + QUERY_PATH,)))
        assert requests == [QUERY_PATH]
        check = report["downstream_log_check"]
        assert check["original_task_id"] == investigation["task_id"] and check["result"] == result, (case, report)
        assert report["task_id"] != investigation["task_id"] and report["status"] == "undetermined"
        (evidence,) = report["evidence"]
        records = evidence.get("trace_log_records", [])
        assert len(records) == count and all(record["error_code"] == "EXAMPLE_ERROR" for record in records)
        assert evidence.get("reason") == reason and "private" not in json.dumps(report)
        assert "Downstream log check" in save(db, case, report)
        assert json.loads(cli(db, "report", investigation["task_id"])) == investigation
        results[case] = {"task_id": report["task_id"], "result": result, "records": count, "reason": reason}
    return {"original_task_id": investigation["task_id"], "gateway_only_rejected": gateway_only["task_id"], "runs": results}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--archive", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    directory = args.output.resolve()
    directory.mkdir(parents=True)
    results = replay(args.archive.resolve(), directory)
    write_json(directory / "verification.json", results)
    print(json.dumps(results, indent=2))


if __name__ == "__main__":
    main()
