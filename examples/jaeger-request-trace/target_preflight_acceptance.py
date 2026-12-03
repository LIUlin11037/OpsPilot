"""Exercise check-target with real Loki and the local trace example."""

import argparse
import hashlib
import json
import os
import subprocess
import sys
from pathlib import Path
from time import time
from urllib.parse import urlsplit
from uuid import uuid4

from acceptance import SampleHandler, serve
from loki_acceptance import NANO, iso, save, wait_for_loki
from loki_json_fields_acceptance import LAYOUTS, fixture_streams, ingest, observation_source


TOKEN = "local-preflight-credential-sentinel"
PRIVATE = "private-preflight-response"


def cli(directory, *arguments, exit_code=0):
    environment = {**os.environ, "PYTHONIOENCODING": "utf-8", "OPSPILOT_LOKI_TOKEN": TOKEN,
                   "OPSPILOT_JAEGER_TOKEN": TOKEN, "OPSPILOT_PROMETHEUS_TOKEN": TOKEN}
    result = subprocess.run(
        [sys.executable, "-m", "opspilot", "--db", "reports.sqlite3", *arguments],
        cwd=directory, env=environment, capture_output=True, encoding="utf-8", timeout=25,
    )
    if result.returncode != exit_code:
        raise RuntimeError(f"Expected exit {exit_code}, got {result.returncode}.\n{result.stderr}\n{result.stdout}")
    assert not any(secret in result.stdout + result.stderr for secret in (TOKEN, PRIVATE))
    return result.stdout


def observation_server(trace_id, stamp, state, requests):
    handler, fixture = observation_source(trace_id, stamp)

    class Observations(handler):
        def do_GET(self):
            route = urlsplit(self.path).path
            requests.append(route)
            if state["denied"] and route == "/api/v1/query_range":
                self.reply(403, {"message": PRIVATE})
            elif state["empty"] and route == "/api/v1/query_range":
                self.reply(200, {"status": "success", "data": {"resultType": "matrix", "result": []}})
            elif state["empty"] and route.startswith("/api/v3/traces/"):
                self.reply(404, {"error": {"httpCode": 404, "message": "No traces found"}})
            else:
                super().do_GET()

    return Observations, fixture


def case(directory, name, window, trace_id, *, exit_code=0, plan=False):
    arguments = ["check-target", "--config", "target.json", "--incident-start", iso(window[0]), "--incident-end", iso(window[1])]
    if trace_id is not None:
        arguments.extend(("--trace-id", trace_id))
    if plan:
        arguments.append("--plan")
    result = json.loads(cli(directory, *arguments, exit_code=exit_code))
    save(directory, f"{name}.json", result)
    return {item["check"]: item for item in result["checks"]}


def verify(directory, loki):
    tenant, trace_id = "preflight-" + uuid4().hex, uuid4().hex
    now = int(time())
    window = (now - 300, now - 210)
    empty_window = (now - 185, now - 95)
    fields = {field: path for field, path in LAYOUTS["literal"].items() if field != "error_code"}
    log_config = {"base_url": loki, "tenant": tenant, "json_fields": fields, "anomaly_status_codes": [422]}
    streams = fixture_streams(LAYOUTS["literal"], LAYOUTS["nested"], trace_id, uuid4().hex,
                              window[0] * NANO, window[1] * NANO)
    save(directory, "loki-raw-input.json", streams)
    ingest(loki, tenant, streams)
    requests = []
    state = {"empty": False, "denied": False}
    handler, raw_trace = observation_server(trace_id, window[0] * NANO + NANO, state, requests)
    save(directory, "jaeger-fixture.json", raw_trace)
    database = directory / "reports.sqlite3"

    with serve(SampleHandler) as unused:
        closed = unused + "/ready"
    with serve(handler) as url:
        target = {
            "health": {"service_url": url + "/ready"},
            "prometheus": {"base_url": url, "service": "frontend", "queries": {
                "error_rate": {"metric": "http_requests_total", "unit": "ratio", "threshold": 0.1},
            }},
            "loki": log_config,
            "jaeger": {"base_url": url},
        }
        save(directory, "target.json", target)
        plan = case(directory, "preview", window, trace_id, plan=True)
        assert not requests and not database.exists() and all(item["status"] == "planned" for item in plan.values())
        assert plan["loki"]["scope"]["json_fields"] == log_config["json_fields"]

        bad = {**log_config, "json_fields": {**fields, "level": ["message"]}}
        save(directory, "target.json", {**target, "loki": bad})
        rejected = case(directory, "wrong-field", window, trace_id, exit_code=1)
        assert (rejected["loki"]["status"], rejected["loki"]["reason"]) == ("partial", "invalid_log_record")
        assert rejected["loki"]["observations"]["invalid_entries"] == 3
        assert "loki.json_fields.level" in rejected["loki"]["next_step"]
        assert rejected["jaeger"]["status"] == "readable" and not database.exists()

        bad = {**log_config, "json_fields": {**fields, "status_code": ["message"]}}
        save(directory, "target.json", {**target, "loki": bad})
        wrong_status = case(directory, "wrong-status-field", window, trace_id, exit_code=1)["loki"]
        assert (wrong_status["status"], wrong_status["reason"]) == ("partial", "unverified_log_fields")
        assert wrong_status["observations"]["matched_entries"] == 3
        assert wrong_status["observations"]["json_field_counts"]["status_code"]["invalid"] == 3
        assert "loki.json_fields.status_code" in wrong_status["next_step"]

        save(directory, "target.json", target)
        requests.clear()
        ready = case(directory, "corrected", window, trace_id)
        assert all(item["status"] == "readable" for item in ready.values())
        assert ready["loki"]["observations"]["matched_entries"] == 3
        assert ready["jaeger"]["observations"]["span_count"] == 2
        assert requests == ["/ready", "/api/v1/query_range", f"/api/v3/traces/{trace_id}"]
        assert not database.exists()

        state["empty"] = True
        empty = case(directory, "empty", empty_window, trace_id)
        assert [empty[key]["status"] for key in ("prometheus.error_rate", "loki", "jaeger")] == ["empty"] * 3
        state["empty"] = False

        state["denied"] = True
        missing_tenant = {key: value for key, value in log_config.items() if key != "tenant"}
        save(directory, "target.json", {**target, "loki": missing_tenant})
        denied = case(directory, "permissions", window, None, exit_code=1)
        assert denied["prometheus.error_rate"]["reason"] == "access_denied"
        assert denied["loki"]["reason"] == "authentication_failed"
        assert denied["http"]["status"] == "readable" and denied["jaeger"]["reason"] == "missing_trace_id"
        state["denied"] = False

        save(directory, "target.json", {**target, "health": {"service_url": closed}})
        disconnected = case(directory, "disconnected", window, trace_id, exit_code=1)
        assert disconnected["http"]["reason"] == "transport_error" and disconnected["loki"]["status"] == "readable"
        assert not database.exists()

        save(directory, "target.json", target)
        command = ("diagnose-auto", "--config", "target.json", "--incident-start", iso(window[0]),
                   "--incident-end", iso(window[1]), "--follow-traces", "Investigate the sample incident")
        diagnosed = json.loads(cli(directory, *command))
        assert diagnosed["incident"]["window_status"] == "anomaly_observed"
        assert diagnosed["evidence"][1]["status_match_count"] == 2
        task_id = diagnosed["task_id"]
        assert json.loads(cli(directory, "report", task_id)) == diagnosed
        markdown = cli(directory, "report", task_id, "--format", "markdown")
        (directory / "diagnosis.md").write_text(markdown, encoding="utf-8")
        save(directory, "diagnosis.json", diagnosed)
        before = hashlib.sha256(database.read_bytes()).hexdigest()
        case(directory, "after-diagnosis", window, trace_id)
        assert hashlib.sha256(database.read_bytes()).hexdigest() == before
    return {"task_id": task_id, "trace_id": trace_id, "source_db_sha256": before, "cases": [
        "preview", "wrong-field", "wrong-status-field", "corrected", "empty", "permissions", "disconnected", "after-diagnosis",
    ]}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--loki-url", required=True)
    args = parser.parse_args()
    address = urlsplit(args.loki_url)
    if address.scheme != "http" or address.hostname != "127.0.0.1" or not address.port or address.username is not None or address.path not in ("", "/") or address.query or address.fragment:
        parser.error("Provide a loopback URL for an isolated test Loki instance.")
    directory = args.output.resolve()
    directory.mkdir(parents=True, exist_ok=False)
    loki = args.loki_url.rstrip("/")
    wait_for_loki(loki)
    result = verify(directory, loki)
    save(directory, "verification.json", result)
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
