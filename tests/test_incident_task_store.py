from copy import deepcopy

import pytest

from opspilot.investigation_store import TaskJournal, create_task, load_task
from opspilot.task_store import load_report


REQUEST = {
    "kind": "incident_window", "service_url": "http://localhost/ready", "health_timeout_seconds": 5.0,
    "log_path": "C:/incident/log.jsonl", "incident_start": "2026-01-01T00:00:00+00:00",
    "incident_end": "2026-01-01T00:01:30+00:00", "prometheus": {"service": "orders"}, "jaeger": None,
}
PLAN = {"question": "Check orders", "scope": {}, "checks": [], "routing": {
    "workflow": "http_health", "matched_terms": [], "selected_by": "incident_window",
}}
SOURCE = "http://localhost/api/v3/traces/" + "a" * 32
OBSERVED = "2026-01-01T00:02:00+00:00"


def test_incident_journal_persists_attempt_reservations_and_grouped_trace_evidence(tmp_path):
    database = tmp_path / "reports.sqlite3"
    created = create_task(database, REQUEST, PLAN)
    task_id = created["task_id"]
    old = TaskJournal(database, created)
    assert old.begin_incident_read(4, "inspect_request_trace", SOURCE, 4000)
    pending = load_task(database, task_id)
    assert pending["request"] == REQUEST and pending["attempts"][0]["reserved_ms"] == 4000

    resumed = TaskJournal(database, pending)
    assert resumed.attempt_count("inspect_request_trace") == 1
    assert resumed.spent_ms("inspect_request_trace") == 4000
    assert resumed.begin_incident_read(4, "inspect_request_trace", SOURCE, 3000)
    lookup = {"tool": "inspect_request_trace", "source": SOURCE, "observed_at": OBSERVED, "outcome": "observed",
              "trace_id": "a" * 32, "span_count": 1}
    span = {**lookup, "span_id": "1" * 16}
    checkpoint = {**resumed.checkpoint, "evidence": [lookup, span]}
    resumed.finish_incident_read(checkpoint, lookup, 80)

    loaded = load_task(database, task_id)
    assert loaded["checkpoint"]["evidence"] == [lookup, span]
    assert [attempt["outcome"] for attempt in loaded["attempts"]] == ["interrupted", "observed"]
    assert [attempt["step_index"] for attempt in loaded["attempts"]] == [4, 4]
    assert resumed.spent_ms("inspect_request_trace") == 4080
    assert not resumed.begin_incident_read(4, "inspect_request_trace", SOURCE, 3000)


def test_incident_completion_and_status_commit_together(tmp_path, monkeypatch):
    database = tmp_path / "reports.sqlite3"
    task = create_task(database, REQUEST, PLAN)
    task_id = task["task_id"]
    report = {"question": "Check orders", "status": "undetermined", "conclusion": "Unavailable",
              "processing_correlation": None, "evidence": []}
    journal = TaskJournal(database, deepcopy(task))

    def fail(*_):
        raise RuntimeError("write failed")

    with monkeypatch.context() as patch:
        patch.setattr("opspilot.investigation_store._update_task", fail)
        with pytest.raises(RuntimeError, match="write failed"):
            journal.complete(report)
    assert load_task(database, task_id)["status"] == "unfinished"
    assert load_report(database, task_id) is None
    stored = TaskJournal(database, load_task(database, task_id)).complete(report)
    assert load_task(database, task_id)["status"] == "completed"
    assert load_report(database, task_id) == stored
