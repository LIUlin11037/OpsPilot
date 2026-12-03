import json
import sqlite3
import subprocess
import sys
from contextlib import closing
from threading import Event
from time import monotonic, sleep
from urllib.parse import parse_qs, urlsplit

import pytest

from opspilot.connectors.loki import LokiConnector
from opspilot.core.incident_traces import _shift_trace
from opspilot.core.request_trace import run_request_trace
from opspilot.incident_continuation import plan_continuation, run_continuation
from opspilot.loki_config import LokiConfig
from opspilot.task_store import load_report, save_report
from test_cross_service_failure import client
from test_downstream_logs_cli import historical
from test_incident_comparison import traced_report
from test_incident_comparison_cli import run
from test_loki import END, START, _body, _line, _stream
from test_request_trace import OBSERVED_AT, OTHER_TRACE_ID, TRACE_ID, span


def multi_trace_report():
    report = historical()
    for index, trace_id, services in (
        (0, TRACE_ID, ("inventory", "inventory", "checkout")),
        (1, OTHER_TRACE_ID, ("inventory",)),
    ):
        spans = []
        for number, service in enumerate(services):
            caller = 2 * number + 1
            spans.extend([
                client(caller, status="error", trace_id=trace_id),
                span(caller + 1, parent=caller, status="error", service=service, trace_id=trace_id),
            ])
        request = run_request_trace("Inspect this request", trace_id, lambda _: {
            "source": f"http://127.0.0.1:16686/api/v3/traces/{trace_id}", "observed_at": OBSERVED_AT,
            "outcome": "observed", "spans": spans, "gaps": [],
        })
        if index == 0:
            del report["evidence"][3:]
            report["incident_traces"]["followups"].clear()
        else:
            candidates = report["evidence"][1]["trace_candidates"]["candidates"]
            candidates.append({**candidates[0], "trace_id": trace_id})
        offset = len(report["evidence"])
        report["evidence"].extend(request["evidence"])
        report["incident_traces"]["followups"].append({
            "candidate_index": index, "lookup_evidence_index": offset,
            "trace": _shift_trace(request["request_trace"], offset),
        })
    report["incident_traces"]["followups"].reverse()
    return report


def options(folder, url, task_id, *, service="inventory", reads="2", seconds="5"):
    path = folder / "loki.json"
    path.write_text(json.dumps({"base_url": url, "service_label": "app", "timeout_seconds": 5}), encoding="utf-8")
    return (task_id, "--loki-config", str(path), "--allow-service", service,
            "--max-reads", reads, "--max-seconds", seconds)


def output(result):
    assert result.returncode == 0, result.stderr
    return json.loads(result.stdout)


def test_plan_orders_and_deduplicates_confirmed_calls_without_reads_or_writes(tmp_path, processing_service):
    database = tmp_path / "reports.sqlite3"
    original = save_report(database, multi_trace_report())
    snapshot = database.read_bytes()
    with processing_service(lambda _: (403, b"")) as (url, requests):
        args = options(tmp_path, url, original["task_id"], reads="1")
        plan = output(run(database, "continue-incident", *args, "--plan"))
    assert requests == [] and database.read_bytes() == snapshot
    assert [(entry["trace_id"], entry["decision"]) for entry in plan["candidates"]] == [
        (TRACE_ID, "selected"), (TRACE_ID, "duplicate"), (TRACE_ID, "service_not_allowed"),
        (OTHER_TRACE_ID, "read_limit"),
    ]


@pytest.mark.parametrize(("report", "service", "decision"), [
    (traced_report, "inventory", "unconfirmed"), (historical, "checkout", "service_not_allowed"),
])
def test_no_eligible_candidates_makes_no_requests(tmp_path, processing_service, report, service, decision):
    database = tmp_path / "reports.sqlite3"
    original = save_report(database, report())
    with processing_service(lambda _: (403, b"")) as (url, requests):
        args = options(tmp_path, url, original["task_id"], service=service)
        saved = output(run(database, "continue-incident", *args))["incident_continuation"]
    assert requests == []
    assert saved["stop_reason"] == "no_eligible_candidates" and saved["reads_used"] == 0
    assert [candidate["decision"] for candidate in saved["candidates"]] == [decision]
    if decision == "unconfirmed":
        assert saved["candidates"][0]["reason"] == "trace_not_found"


@pytest.mark.parametrize(("second_status", "result", "stop_reason"), [
    (200, "matched", "candidates_exhausted"), (403, "unavailable", "source_unavailable"),
])
def test_empty_result_allows_another_read_and_supplements_are_saved(
    tmp_path, processing_service, second_status, result, stop_reason,
):
    def respond(path):
        if OTHER_TRACE_ID in parse_qs(urlsplit(path).query)["query"][0]:
            return second_status, _body(_stream("inventory", _line(END, "ERROR", OTHER_TRACE_ID)))
        return 200, _body()

    database = tmp_path / "reports.sqlite3"
    original = save_report(database, multi_trace_report())
    with processing_service(respond) as (url, requests):
        args = options(tmp_path, url, original["task_id"])
        saved = output(run(database, "continue-incident", *args))
    summary = saved["incident_continuation"]
    assert summary["stop_reason"] == stop_reason
    assert len(requests) == summary["reads_used"] == 2
    for request, trace_id in zip(requests, (TRACE_ID, OTHER_TRACE_ID)):
        query = parse_qs(urlsplit(request).query)
        assert query["start"] == [str(START)] and query["end"] == [str(END + 1)]
        assert query["query"][0].startswith('{app="inventory"}')
        assert trace_id in query["query"][0]
    assert [item["result"] for item in summary["attempts"]] == ["no_matches", result]
    assert load_report(database, original["task_id"]) == original
    assert output(run(database, "report", saved["task_id"])) == saved
    markdown = run(database, "report", saved["task_id"], "--format", "markdown")
    assert markdown.returncode == 0 and stop_reason.replace("_", r"\_") in markdown.stdout
    assert all(item["task_id"] in markdown.stdout for item in summary["attempts"])
    review = output(run(database, "report", original["task_id"], "--include-downstream-logs"))
    assert {item["task_id"] for item in review["downstream_log_checks"]} == {
        item["task_id"] for item in summary["attempts"]
    }


@pytest.mark.parametrize(("seconds", "reads", "delay", "stop_reason"), [
    ("5", "1", 0, "read_limit"), ("1", "2", 2, "time_limit"),
])
def test_limits_stop_before_the_next_read(tmp_path, processing_service, seconds, reads, delay, stop_reason):
    def respond(_):
        sleep(delay)
        return 200, _body()

    database = tmp_path / "reports.sqlite3"
    original = save_report(database, multi_trace_report())
    with processing_service(respond) as (url, requests):
        saved = output(run(database, "continue-incident",
                           *options(tmp_path, url, original["task_id"], reads=reads, seconds=seconds)))
    summary = saved["incident_continuation"]
    assert summary["stop_reason"] == stop_reason
    assert len(requests) == summary["reads_used"] == 1
    if delay:
        assert summary["attempts"][0]["reason"] == "request_timeout"
        assert 800 <= summary["elapsed_ms"] < 1800


def test_killed_run_preserves_the_first_report_and_the_inflight_attempt(tmp_path, processing_service):
    pending = Event()
    release = Event()

    def respond(path):
        if OTHER_TRACE_ID in parse_qs(urlsplit(path).query)["query"][0]:
            pending.set()
            release.wait(20)
        return 200, _body()

    database = tmp_path / "reports.sqlite3"
    original = save_report(database, multi_trace_report())
    with processing_service(respond) as (url, _):
        args = options(tmp_path, url, original["task_id"], seconds="10")
        with subprocess.Popen(
            [sys.executable, "-m", "opspilot", "--db", str(database), "continue-incident", *args],
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, encoding="utf-8",
        ) as process:
            try:
                assert pending.wait(18)
                process.kill()
                _, errors = process.communicate(timeout=10)
            finally:
                if process.poll() is None:
                    process.kill()
                release.set()
    task_id = errors.strip().split()[-1]
    saved = output(run(database, "report", task_id))["incident_continuation"]
    assert saved["stop_reason"] == "execution_incomplete" and saved["reads_used"] == 2
    first, second = saved["attempts"]
    assert first["result"] == "no_matches" and load_report(database, first["task_id"])
    assert "result" not in second and "task_id" not in second


def test_database_write_contention_consumes_read_budget_without_a_get(tmp_path, processing_service):
    database = tmp_path / "reports.sqlite3"
    original = save_report(database, historical())
    announced = []
    with processing_service(lambda _: (200, _body())) as (url, requests), closing(sqlite3.connect(database)) as writer:
        connector = LokiConnector(LokiConfig(url, service_label="app"))
        plan = plan_continuation(original, connector, ["inventory"], max_reads=1, max_seconds=1)

        def hold_write_lock(task_id):
            announced.append(task_id)
            writer.execute("BEGIN IMMEDIATE")

        started = monotonic()
        with pytest.raises(sqlite3.OperationalError, match="locked"):
            run_continuation(database, connector, plan, hold_write_lock)
        assert monotonic() - started < 2
    assert requests == []
    (task_id,) = announced
    progress = load_report(database, task_id)["incident_continuation"]
    assert progress["stop_reason"] == "execution_incomplete" and progress["reads_used"] == 0
