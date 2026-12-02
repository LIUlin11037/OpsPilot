import json

from opspilot.task_store import save_report
from test_downstream_logs_cli import historical
from test_incident_comparison_cli import run
from test_incident_review import supplement


FLAG = "--include-downstream-logs"


def test_report_includes_valid_saved_checks_only_when_requested(tmp_path):
    db = tmp_path / "reports.sqlite3"
    original = save_report(db, historical())
    task_id = original["task_id"]
    baseline_json = run(db, "report", task_id).stdout
    baseline_markdown = run(db, "report", task_id, "--format", "markdown").stdout
    valid = save_report(db, supplement(original))
    wrong = supplement(original)
    wrong["downstream_log_check"]["trace_id"] = "b" * 32
    invalid = save_report(db, wrong)
    disk = db.read_bytes()

    result = run(db, "report", task_id, FLAG)
    assert result.returncode == 0, result.stderr
    review = json.loads(result.stdout)
    assert review["original"] == original
    (check,) = review["downstream_log_checks"]
    assert check["task_id"] == valid["task_id"] and check["result"] == "matched"
    assert check["trace_log_records"][0]["error_code"] == "DB_TIMEOUT"
    assert review["invalid_downstream_log_checks"] == [
        {"task_id": invalid["task_id"], "reason": "invalid_saved_evidence"},
    ]
    markdown = run(db, "report", task_id, FLAG, "--format", "markdown")
    assert markdown.returncode == 0, markdown.stderr
    assert markdown.stdout.startswith(baseline_markdown)
    assert "## Downstream log checks" in markdown.stdout
    assert valid["task_id"] in markdown.stdout and invalid["task_id"] in markdown.stdout
    assert r"DB\_TIMEOUT" in markdown.stdout and "Original caller and downstream evidence" in markdown.stdout
    assert run(db, "report", task_id).stdout == baseline_json
    assert run(db, "report", task_id, "--format", "markdown").stdout == baseline_markdown
    assert db.read_bytes() == disk


def test_empty_and_invalid_only_reviews_describe_different_states(tmp_path):
    db = tmp_path / "reports.sqlite3"
    original = save_report(db, historical())
    args = ("report", original["task_id"], FLAG, "--format", "markdown")
    empty = run(db, *args)
    assert empty.returncode == 0 and "No downstream log checks saved." in empty.stdout
    wrong = supplement(original)
    wrong["downstream_log_check"]["downstream_evidence_index"] = 42
    excluded = save_report(db, wrong)
    invalid = run(db, *args)
    assert invalid.returncode == 0 and "No valid downstream log checks." in invalid.stdout
    assert excluded["task_id"] in invalid.stdout and "No downstream log checks saved." not in invalid.stdout


def test_explicit_review_requires_an_existing_historical_incident(tmp_path):
    db = tmp_path / "reports.sqlite3"
    original = save_report(db, historical())
    saved = save_report(db, supplement(original))
    task_id = saved["task_id"]
    error = run(db, "report", task_id, FLAG)
    assert error.returncode == 2 and "historical incident" in error.stderr and task_id in error.stderr
    missing = run(db, "report", "missing-task", FLAG)
    assert missing.returncode == 1 and "no report found for task missing-task" in missing.stderr
