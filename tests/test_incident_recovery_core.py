import pytest

from opspilot.core.incident_diagnosis import IncidentTraceTool, WindowRead, run_incident_diagnosis
from opspilot.core.incident_window import parse_incident_window
from opspilot.investigation_store import TaskJournal, create_task, load_task


A, B, C = (char * 32 for char in "abc")
START, END = "2026-01-01T00:00:00+00:00", "2026-01-01T00:01:30+00:00"
WINDOW = parse_incident_window(START, END)
BEFORE, AFTER = "2026-01-01T00:02:00+00:00", "2026-01-01T00:04:00+00:00"
TRACE_SOURCE = "http://localhost/api/v3/traces/"


class Interrupted(Exception):
    pass


def observation(tool, source, **fields):
    return {"tool": tool, "source": source, "observed_at": BEFORE, "outcome": "observed", **fields}


def create(database):
    return create_task(database, {
        "kind": "incident_window", "service_url": "http://localhost/ready", "health_timeout_seconds": 5.0,
        "log_path": "C:/incident/log.jsonl", "incident_start": START, "incident_end": END,
        "prometheus": {"service": "orders"}, "jaeger": {"timeout_seconds": 2},
    }, {"question": "Investigate orders", "routing": {"workflow": "http_health", "matched_terms": [],
                                                      "selected_by": "incident_window"}, "scope": {}, "checks": []})


def readers(calls, ids=(A, B, C), *, fault=False):
    health = observation("inspect_service_health", "http://localhost/ready", health="healthy", http_status=200)
    log = observation("inspect_service_log", "file:///logs/orders.jsonl", window_start=START, window_end=END,
                      service="orders", error_count=3, trace_candidates={
                          "candidates": [{"trace_id": tid, "line_number": i, "timestamp": END, "level": "ERROR"}
                                         for i, tid in enumerate(ids, start=1)],
                          "missing_ids": 0, "invalid_ids": 0, "duplicate_rows": 0, "over_limit": 0,
                      })
    metric = observation("inspect_service_metrics", "http://localhost/metrics", window_start=START, window_end=END,
                         service="orders", query_name="error_rate", expression="rate", threshold=0.1, unit="ratio",
                         step_seconds=5, evaluation_start=WINDOW.evaluation_start.isoformat(), peak_value=0.4,
                         threshold_exceeded=True, sample_count=7)

    def create_read(evidence):
        name = evidence["tool"]

        def read(timeout):
            calls.append((name, timeout))
            if fault and name == "inspect_service_metrics":
                raise Interrupted
            return evidence.copy()

        def unavailable(reason):
            return {**evidence, "outcome": "missing", "reason": reason}

        return WindowRead(name, evidence["source"], read, unavailable, 2.0)

    return tuple(create_read(item) for item in (health, log, metric))


def trace_tool(calls, *, interrupted=None, observed_at=BEFORE):
    def read(trace_id, timeout):
        calls.append((trace_id, timeout))
        if trace_id == interrupted:
            raise Interrupted
        return {"source": TRACE_SOURCE + trace_id, "observed_at": observed_at, "outcome": "observed", "gaps": [],
                "spans": [{"trace_id": trace_id, "span_id": "1" * 16, "parent_span_id": None, "service": "orders",
                           "operation": "GET /orders", "kind": "server", "status": "error",
                           "start_time_unix_nano": 1, "end_time_unix_nano": 2}]}

    return IncidentTraceTool(lambda trace_id: TRACE_SOURCE + trace_id, read, 2.0)


def run(journal, calls, *, traces=None, fault=False, budget=5.0, ids=(A, B, C)):
    return run_incident_diagnosis(
        "Investigate orders", WINDOW, "orders", readers(calls, ids, fault=fault), budget, traces, journal,
    )


def test_restart_preserves_original_trace_and_limits_actual_query_starts(tmp_path):
    database = tmp_path / "reports.sqlite3"
    task = create(database)
    task_id = task["task_id"]
    calls = []
    with pytest.raises(Interrupted):
        run(TaskJournal(database, task), calls, traces=trace_tool(calls, interrupted=B))
    stored = load_task(database, task_id)
    assert stored["attempts"][-1]["outcome"] == "started"
    assert [item["trace_id"] for item in stored["checkpoint"]["evidence"][3:]] == [A, A]
    report = run(TaskJournal(database, stored), calls, traces=trace_tool(calls, observed_at=AFTER), ids=(C,))
    assert [item[0] for item in calls] == ["inspect_service_health", "inspect_service_log", "inspect_service_metrics", A, B, B]
    assert report["evidence"][3]["observed_at"] == BEFORE
    assert report["evidence"][5]["observed_at"] == AFTER
    first, second, skipped = report["incident_traces"]["followups"]
    assert first["trace"]["leaf_error_evidence_indexes"] == [4]
    assert second["trace"]["leaf_error_evidence_indexes"] == [6]
    assert skipped == {"candidate_index": 2, "skipped_reason": "lookup_limit_exhausted"}
    assert load_task(database, task_id)["attempts"][4]["outcome"] == "interrupted"


def test_interrupted_metric_exhausts_reserved_time_and_preserves_history(tmp_path):
    database = tmp_path / "reports.sqlite3"
    task = create(database)
    calls = []
    with pytest.raises(Interrupted):
        run(TaskJournal(database, task), calls, fault=True, budget=1.0)
    report = run(TaskJournal(database, load_task(database, task["task_id"])), calls, budget=1.0)
    assert [step for step, timeout in calls] == ["inspect_service_health", "inspect_service_log", "inspect_service_metrics"]
    assert report["evidence"][2]["reason"] == "time_budget_exhausted"
    assert report["evidence"][0]["observed_at"] == BEFORE
    assert report["incident"]["stop_reason"] == "time_budget_exhausted"
    assert report["incident"]["unavailable_evidence_indexes"] == [2]


def test_expiry_while_saving_the_attempt_does_not_start_a_metric_read(tmp_path, monkeypatch):
    database = tmp_path / "reports.sqlite3"
    task = create(database)
    calls = []
    ticks = iter((0.0, 0.0, 2.0))
    monkeypatch.setattr("opspilot.core.incident_diagnosis.monotonic", lambda: next(ticks))
    report = run(TaskJournal(database, task), calls, budget=1.0)
    assert [step for step, _ in calls] == ["inspect_service_health", "inspect_service_log"]
    assert report["evidence"][2]["reason"] == "time_budget_exhausted"


def test_two_interruptions_are_shown_as_a_trace_stop_reason(tmp_path):
    database = tmp_path / "reports.sqlite3"
    task_id = create(database)["task_id"]
    calls = []
    for _ in range(2):
        with pytest.raises(Interrupted):
            run(TaskJournal(database, load_task(database, task_id)), calls,
                traces=trace_tool(calls, interrupted=A), ids=(A,))

    report = run(TaskJournal(database, load_task(database, task_id)), calls, traces=trace_tool(calls))
    assert [step for step, _ in calls if step == A] == [A, A]
    assert report["incident_traces"]["stop_reason"] == "interruption_retry_exhausted"
    assert report["incident_traces"]["followups"] == [
        {"candidate_index": 0, "skipped_reason": "interruption_retry_exhausted"},
    ]


def test_resume_cannot_reopen_an_exhausted_trace_stage(tmp_path, monkeypatch):
    database = tmp_path / "reports.sqlite3"
    task = create(database)
    calls = []

    class StopAfterSavedSkip(TaskJournal):
        def finish_incident_read(self, checkpoint, evidence, duration_ms):
            super().finish_incident_read(checkpoint, evidence, duration_ms)
            if evidence is None:
                raise Interrupted

    with monkeypatch.context() as patch:
        ticks = iter((0.0, 11.0))
        patch.setattr("opspilot.core.incident_traces.monotonic", lambda: next(ticks))
        with pytest.raises(Interrupted):
            run(StopAfterSavedSkip(database, task), calls, traces=trace_tool(calls))

    report = run(TaskJournal(database, load_task(database, task["task_id"])), calls, traces=trace_tool(calls))
    assert [step for step, _ in calls] == ["inspect_service_health", "inspect_service_log", "inspect_service_metrics"]
    assert [item["skipped_reason"] for item in report["incident_traces"]["followups"]] == ["budget_exhausted"] * 3


def test_resume_cannot_reopen_an_exhausted_metric_stage(tmp_path, monkeypatch):
    database = tmp_path / "reports.sqlite3"
    task = create(database)
    calls = []
    base = readers(calls)
    metric = base[-1]
    reads = (*base, WindowRead(metric.tool, metric.source, lambda timeout: {
        **metric.read(timeout), "query_name": "latency_p95",
    }, lambda reason: {**metric.unavailable(reason), "query_name": "latency_p95"}, 2.0))

    class StopAfterSavedCutoff(TaskJournal):
        def finish_incident_read(self, checkpoint, evidence, duration_ms):
            super().finish_incident_read(checkpoint, evidence, duration_ms)
            if evidence["tool"] == "inspect_service_metrics":
                raise Interrupted

    with monkeypatch.context() as patch:
        ticks = iter((0.0, 2.0))
        patch.setattr("opspilot.core.incident_diagnosis.monotonic", lambda: next(ticks))
        with pytest.raises(Interrupted):
            run_incident_diagnosis("Check window", WINDOW, "orders", reads, 1.0, None, StopAfterSavedCutoff(database, task))

    journal = TaskJournal(database, load_task(database, task["task_id"]))
    report = run_incident_diagnosis("Check window", WINDOW, "orders", reads, 1.0, None, journal)
    assert [step for step, _ in calls] == ["inspect_service_health", "inspect_service_log"]
    assert [item["reason"] for item in report["evidence"][2:]] == ["time_budget_exhausted"] * 2
