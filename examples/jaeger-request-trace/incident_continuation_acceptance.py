"""Replay saved Astronomy Shop logs into an isolated local Loki for continuation acceptance."""

import argparse
import json
import os
from contextlib import closing
from datetime import datetime, timezone
from http.client import HTTPConnection
from pathlib import Path
from time import monotonic, sleep
from urllib.parse import parse_qs, urlsplit
from uuid import uuid4

from acceptance import SampleHandler, cli, exchange, serve
from loki_acceptance import LOG_API, NANO, query, save, wait_for_loki
from loki_json_fields_acceptance import LAYOUTS, document, ingest
from opspilot.task_store import store_imported_reports


def observe_requests(port, tenant, requests):
    class ReadProxy(SampleHandler):
        def do_GET(self):
            route = urlsplit(self.path)
            if route.path != LOG_API + "/query_range" or self.headers.get("X-Scope-OrgID") != tenant:
                self.reply(403, {})
                return
            receipt = {"method": "GET", "path": route.path, **parse_qs(route.query)}
            requests.append(receipt)
            with closing(HTTPConnection("127.0.0.1", port, timeout=5)) as connection:
                connection.request("GET", self.path, headers={"X-Scope-OrgID": tenant})
                with connection.getresponse() as response:
                    payload = json.load(response)
                    receipt["http_status"] = response.status
                    if response.status == 200:
                        receipt["returned_trace_ids"] = [
                            json.loads(line)["trace_id"]
                            for stream in payload["data"]["result"] for _, line in stream["values"]
                        ]
                    self.reply(response.status, payload)

    return ReadProxy


def seed_payment(loki, tenant, payment_source, fields):
    source = json.loads(payment_source.read_text(encoding="utf-8"))
    streams = []
    expected = {}
    for raw in source["data"]["result"]:
        if raw["stream"]["service_name"] != "payment":
            raise ValueError("Expected the archived v3.1 payment-only Loki response.")
        rows = []
        for stamp, line in raw["values"]:
            log = json.loads(line)
            native = document(fields, trace_id=log["trace_id"], level=log["level"])
            rows.append([stamp, json.dumps(native)])
            seconds, nanos = divmod(int(stamp), NANO)
            iso_second = datetime.fromtimestamp(seconds, timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
            expected.setdefault(log["trace_id"], []).append((f"{iso_second}.{nanos:09d}+00:00", log["level"]))
        streams.append({"stream": raw["stream"], "values": sorted(rows)})
    ingest(loki, tenant, {"streams": streams})
    return expected


def wait_for_archived_rows(loki, tenant, window, expected):
    # Flush only the dedicated experiment container so its historical chunks are queryable.
    status, _ = exchange(loki + "/flush", "POST")
    if status != 204:
        raise RuntimeError(f"Isolated Loki flush returned HTTP {status}.")
    start, end = (int(datetime.fromisoformat(window[key]).timestamp()) * NANO for key in ("window_start", "window_end"))
    deadline = monotonic() + 20
    while monotonic() < deadline:
        result = query(loki, tenant, '{service_name="payment"}', start, end + 1)
        if sum(len(stream["values"]) for stream in result["data"]["result"]) == expected:
            return
        sleep(0.25)
    raise RuntimeError("The reloaded payment rows are not visible in the original window.")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--loki", required=True, help="Isolated Loki URL on 127.0.0.1.")
    parser.add_argument("--original", required=True, type=Path, help="Saved v3.1 B-report.json.")
    parser.add_argument("--payment-rows", required=True, type=Path, help="Archived payment-loki.raw.json.")
    parser.add_argument("--output", required=True, type=Path, help="New local experiment directory.")
    args = parser.parse_args()
    loki = urlsplit(args.loki)
    if (
        loki.scheme != "http" or loki.hostname != "127.0.0.1" or not loki.port
        or loki.path or loki.query or loki.username is not None or loki.fragment
    ):
        parser.error("Provide an isolated local URL in the form http://127.0.0.1:PORT.")
    if os.getenv("OPSPILOT_LOKI_TOKEN"):
        parser.error("Clear OPSPILOT_LOKI_TOKEN before running the local experiment.")
    original = json.loads(args.original.read_text(encoding="utf-8"))
    task_id = original["task_id"]
    directory = args.output.resolve()
    directory.mkdir(parents=True)
    database = directory / "reports.sqlite3"
    database.touch()
    store_imported_reports(database, [original])
    wait_for_loki(args.loki)
    tenant = f"continuation-{uuid4().hex[:12]}"
    fields = LAYOUTS["nested"]
    expected = seed_payment(args.loki, tenant, args.payment_rows, fields)
    wait_for_archived_rows(args.loki, tenant, original["incident"], sum(map(len, expected.values())))
    requests = []
    with serve(observe_requests(loki.port, tenant, requests)) as proxy:
        save(directory, "loki.json", {
            "base_url": proxy, "service_label": "service_name", "tenant": tenant,
            "timeout_seconds": 5, "json_fields": fields,
        })
        command = ("continue-incident", task_id, "--loki-config", "loki.json",
                   "--allow-service", "payment", "--max-reads", "2", "--max-seconds", "8")
        snapshot = database.read_bytes()
        plan = json.loads(cli(directory, *command, "--plan"))
        assert not requests and database.read_bytes() == snapshot
        saved = json.loads(cli(directory, *command))
    progress = saved["incident_continuation"]
    candidates = [item for item in plan["candidates"] if item["decision"] == "selected"]
    assert progress["stop_reason"] == "read_limit" and progress["reads_used"] == len(requests) == 2
    assert len(candidates) == 2 and len({item["trace_id"] for item in candidates}) == 2
    assert any(item.get("service") == "checkout" and item["decision"] == "service_not_allowed" for item in plan["candidates"])
    for request, candidate, attempt in zip(requests, candidates, progress["attempts"]):
        trace_id = candidate["trace_id"]
        scope = candidate["scope"]
        start, end = (int(datetime.fromisoformat(scope[key]).timestamp()) * NANO for key in ("window_start", "window_end"))
        assert request["query"] == [candidate["query"]] and trace_id in candidate["query"]
        assert candidate["query"].startswith('{service_name="payment"}')
        assert request["start"] == [str(start)] and request["end"] == [str(end + 1)]
        assert request["returned_trace_ids"] == [trace_id] * len(expected[trace_id])
        supplement = json.loads(cli(directory, "report", attempt["task_id"]))
        records = supplement["evidence"][attempt["evidence_index"]]["trace_log_records"]
        assert attempt["result"] == "matched", attempt
        assert sorted((record["timestamp"], record["level"]) for record in records) == sorted(expected[trace_id])
        save(directory, f"supplement-{trace_id}.json", supplement)
    assert json.loads(cli(directory, "report", task_id)) == original
    review = cli(directory, "report", task_id, "--include-downstream-logs", "--format", "markdown")
    assert all(attempt["task_id"] in review for attempt in progress["attempts"])
    (directory / "incident-review.md").write_text(review, encoding="utf-8")
    save(directory, "plan.json", plan)
    save(directory, "run.json", saved)
    save(directory, "requests.json", requests)
    print(json.dumps({
        "original_task_id": task_id, "continuation_task_id": saved["task_id"],
        "attempts": progress["attempts"], "elapsed_ms": progress["elapsed_ms"],
    }, indent=2))


if __name__ == "__main__":
    main()
