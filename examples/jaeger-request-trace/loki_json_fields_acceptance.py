"""Verify native JSON field layouts with an isolated Loki instance."""

import argparse
import json
import os
from pathlib import Path
from time import monotonic, sleep, time
from urllib.parse import parse_qs, urlsplit
from uuid import uuid4

from acceptance import SampleHandler, cli, exchange, make_span, serve
from loki_acceptance import LOG_API, NANO, diagnose, query, save, wait_for_loki


LAYOUTS = {
    "literal": {
        "level": ["severityText"], "trace_id": ["traceId"],
        "status_code": ["http.response.status_code"], "error_code": ["failureCode"],
    },
    "nested": {
        "level": ["record", "severity"], "trace_id": ["context", "trace.id"],
        "status_code": ["http", "status"], "error_code": ["failure", "code"],
    },
}
EXPECTED_CODE = "PAYMENT_DECLINED"
PRIVATE_TEXT = "fixture_private_message"


def document(fields, **observations):
    result = {"message": PRIVATE_TEXT}
    for name, value in observations.items():
        path = fields[name]
        node = result
        for part in path[:-1]:
            node = node.setdefault(part, {})
        node[path[-1]] = value
    return result


def fixture_streams(front, downstream, trace_id, adjacent_id, start, end):
    def row(stamp, value):
        return [str(stamp), json.dumps(value)]

    def log(stamp, trace, code):
        return row(stamp, document(downstream, level="warn", trace_id=trace, error_code=code))

    return {"streams": [
        {"stream": {"service_name": "frontend"}, "values": [
            row(start, document(front, level="info", status_code=200)),
            row(end - 2, document(front, level="info", status_code=422)),
            row(end - 1, document(front, level="info", status_code="422", trace_id=trace_id)),
        ]},
        {"stream": {"service_name": "payment"}, "values": [
            log(start - 1, trace_id, "BEFORE_WINDOW"),
            log(start, trace_id, EXPECTED_CODE),
            log(end - 1, adjacent_id, "OTHER_REQUEST"),
            log(end + 1, trace_id, "AFTER_WINDOW"),
        ]},
        {"stream": {"service_name": "payment", "traceId": trace_id, "trace_id": trace_id}, "values": [
            row(end - 3, document(downstream, level="warn", error_code="FLOW_LABEL_ONLY")),
            row(end - 2, {**document(downstream, level="warn", error_code="CANONICAL_BODY_ONLY"), "trace_id": trace_id}),
            row(end - 1, document(downstream, level="warn", trace_id={}, error_code="WRONG_PATH_TYPE")),
        ]},
        {"stream": {"service_name": "neighbor"}, "values": [log(end, trace_id, "OTHER_SERVICE")]},
    ]}


def ingest(loki, tenant, streams):
    status, response = exchange(loki + LOG_API + "/push", "POST", json.dumps(streams).encode(), {
        "Content-Type": "application/json", "X-Scope-OrgID": tenant,
    })
    if status != 204:
        raise RuntimeError(f"Loki rejected acceptance records: HTTP {status}, {response!r}.")


def control_rows(loki, tenant, start, end, expected):
    deadline = monotonic() + 25
    while monotonic() < deadline:
        raw = query(loki, tenant, '{service_name=~"frontend|payment|neighbor"}', start - 1, end + 2)
        if sum(len(stream["values"]) for stream in raw["data"]["result"]) == expected:
            return raw
        sleep(0.25)
    raise RuntimeError("Loki did not return all control rows in the acceptance window.")


def observation_source(trace_id, stamp):
    client, payment = uuid4().hex[:16], uuid4().hex[:16]
    groups = []
    for service, span_id, kind, operation, parent in (
        ("frontend", client, 3, "Call payment", None),
        ("payment", payment, 2, "Charge", client),
    ):
        span = make_span(trace_id, span_id, operation, stamp, kind, 503, parent)
        span["endTimeUnixNano"] = str(stamp + NANO)
        groups.append({
            "resource": {"attributes": [{"key": "service.name", "value": {"stringValue": service}}]},
            "scopeSpans": [{"spans": [span]}],
        })
    response = {"result": {"resourceSpans": groups}}

    class Observations(SampleHandler):
        def do_GET(self):
            url = urlsplit(self.path)
            if url.path == "/ready":
                self.reply(200, {"status": "ready"})
            elif url.path == "/api/v1/query_range":
                end = int(parse_qs(url.query)["end"][0])
                self.reply(200, {"status": "success", "data": {"resultType": "matrix", "result": [{"values": [[end, "0"]]}]}})
            elif url.path == f"/api/v3/traces/{trace_id}":
                self.reply(200, response)
            else:
                self.reply(404, {"error": "unexpected fixture request"})

    return Observations, response


def verify_history(directory, window, target, trace_id):
    save(directory, "target.json", target)
    fields = target["loki"]["json_fields"]
    preview = diagnose(directory, "incident", window, follow=True, plan=True)
    assert preview["checks"][1]["json_fields"] == fields and not (directory / "reports.sqlite3").exists()
    save(directory, "incident-plan.json", preview)
    report = diagnose(directory, "incident", window, follow=True)
    log = report["evidence"][1]
    assert report["incident"]["window_status"] == "anomaly_observed" and log["scope_complete"]
    assert (log["error_count"], log["status_match_count"], log["trace_candidates"]["missing_ids"]) == (0, 2, 1)
    candidate, = log["trace_candidates"]["candidates"]
    assert (candidate["level"], candidate["http_status"], candidate["trace_id"]) == ("INFO", 422, trace_id)
    followup, = report["incident_traces"]["followups"]
    call, = followup["trace"]["service_calls"]["calls"]
    assert call["outcome"] == "downstream_error_recorded" and call["downstream_service"] == "payment"
    save(directory, "incident.json", report)

    bad_fields = {**fields, "level": ["message"]}
    save(directory, "wrong-path.json", {**target, "loki": {**target["loki"], "json_fields": bad_fields}})
    wrong = diagnose(directory, "wrong path", window, "wrong-path.json", follow=True)
    invalid = wrong["evidence"][1]
    assert wrong["incident"]["window_status"] == "undetermined" and invalid["invalid_entries"] == 3
    assert invalid["log_gaps"] == ["invalid_log_record"] and not wrong["incident_traces"]["followups"]
    save(directory, "wrong-path-report.json", wrong)
    delta = json.loads(cli(directory, "compare-incident", report["task_id"], wrong["task_id"]))
    assert "different_configuration" in delta["observations"][0]["limitations"]
    return report["task_id"], call["downstream_evidence_index"], wrong["task_id"]


def verify_supplement(directory, loki, tenant, fields, original, index, trace_id, start, end):
    config = {"base_url": loki, "tenant": tenant, "json_fields": fields}
    save(directory, "payment.json", config)
    command = ("check-downstream-logs", original, "--evidence-index", str(index), "--loki-config", "payment.json")
    preview = json.loads(cli(directory, *command, "--plan"))
    assert preview["json_fields"] == fields and preview["trace_id"] == trace_id and preview["service"] == "payment"
    save(directory, "supplement-plan.json", preview)
    projected = query(loki, tenant, preview["query"], start, end + 1)
    stream, = projected["data"]["result"]
    (stamp, line), = stream["values"]
    assert stamp == str(start) and stream["stream"] == {"service_name": "payment"}
    assert json.loads(line) == {"trace_id": trace_id, "level": "WARN", "error_code": EXPECTED_CODE}
    save(directory, "supplement-projection-raw.json", projected)
    save(directory, "payment-wrong-level.json", {**config, "json_fields": {**fields, "level": ["message"]}})
    wrong_plan = json.loads(cli(directory, *command[:-1], "payment-wrong-level.json", "--plan"))
    wrong_raw = query(loki, tenant, wrong_plan["query"], start, end + 1)
    wrong_stream, = wrong_raw["data"]["result"]
    (wrong_stamp, wrong_line), = wrong_stream["values"]
    assert wrong_stamp == stamp and json.loads(wrong_line) == {**json.loads(line), "level": ""}
    assert PRIVATE_TEXT not in wrong_line
    save(directory, "supplement-wrong-level-raw.json", wrong_raw)
    report = json.loads(cli(directory, *command))
    log = report["evidence"][0]
    records = log["trace_log_records"]
    assert log["json_fields"] == fields and len(records) == 1 and records[0]["error_code"] == EXPECTED_CODE
    assert report["downstream_log_check"]["result"] == "matched" and PRIVATE_TEXT not in json.dumps(report)
    save(directory, "supplement.json", report)
    return report["task_id"]


def verify_layout(directory, loki, name, downstream_name):
    directory.mkdir()
    tenant, trace_id, adjacent = "layout-" + uuid4().hex, uuid4().hex, uuid4().hex
    window = (int(time()) - 180, int(time()) - 90)
    start, end = (bound * NANO for bound in window)
    front, downstream = LAYOUTS[name], LAYOUTS[downstream_name]
    streams = fixture_streams(front, downstream, trace_id, adjacent, start, end)
    save(directory, "ingestion.json", streams)
    ingest(loki, tenant, streams)
    save(directory, "loki-control-raw.json", control_rows(loki, tenant, start, end, 11))

    handler, response = observation_source(trace_id, start + NANO)
    save(directory, "jaeger-fixture.json", response)
    with serve(handler) as observations:
        target = {
            "health": {"service_url": observations + "/ready"},
            "prometheus": {"base_url": observations, "service": "frontend", "queries": {
                "error_rate": {"metric": "http_requests_total", "unit": "ratio", "threshold": 0.1},
            }},
            "loki": {"base_url": loki, "tenant": tenant, "json_fields": front, "anomaly_status_codes": [422]},
            "jaeger": {"base_url": observations},
        }
        original, index, wrong = verify_history(directory, window, target, trace_id)
        supplement = verify_supplement(directory, loki, tenant, downstream, original, index, trace_id, start, end)
    return {"downstream_layout": downstream_name, "incident": original, "supplement": supplement,
            "wrong_path": wrong, "trace_id": trace_id, "evidence_index": index}


def read_back(directory, receipt):
    for name, entry in receipt.items():
        location = directory / name
        for kind in ("incident", "supplement"):
            observed = json.loads(cli(location, "report", entry[kind]))
            assert observed == json.loads((location / f"{kind}.json").read_text(encoding="utf-8"))
        review = json.loads(cli(location, "report", entry["incident"], "--include-downstream-logs"))
        assert review["invalid_downstream_log_checks"] == []
        check, = review["downstream_log_checks"]
        assert (check["task_id"], check["trace_id"], check["result"]) == (entry["supplement"], entry["trace_id"], "matched")
        assert check["json_fields"] == LAYOUTS[entry["downstream_layout"]]
        save(location, "offline-review.json", review)
        markdown = cli(location, "report", entry["incident"], "--include-downstream-logs", "--format", "markdown")
        assert EXPECTED_CODE.replace("_", "\\_") in markdown and PRIVATE_TEXT not in markdown
        (location / "offline-review.md").write_text(markdown, encoding="utf-8")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", required=True, type=Path)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--loki-url")
    mode.add_argument("--offline", action="store_true")
    args = parser.parse_args()
    directory = args.output.resolve()
    if args.offline:
        result = json.loads((directory / "verification.json").read_text(encoding="utf-8"))
        read_back(directory, result)
    else:
        url = urlsplit(args.loki_url)
        if url.scheme != "http" or url.hostname != "127.0.0.1" or url.username is not None or url.path not in ("", "/"):
            parser.error("Use an isolated Loki instance on http://127.0.0.1:PORT.")
        for key in ("OPSPILOT_LOKI_TOKEN", "OPSPILOT_JAEGER_TOKEN", "OPSPILOT_PROMETHEUS_TOKEN"):
            os.environ.pop(key, None)
        loki = args.loki_url.rstrip("/")
        wait_for_loki(loki)
        directory.mkdir(parents=True, exist_ok=False)
        result = {a: verify_layout(directory / a, loki, a, b) for a, b in (("literal", "nested"), ("nested", "literal"))}
        save(directory, "verification.json", result)
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
