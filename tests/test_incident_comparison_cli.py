import json
import subprocess
import sys

import pytest

from opspilot.incident_comparison import compare_incident_reports
from opspilot.report_markdown import render_incident_comparison_markdown
from opspilot.task_store import save_report
from test_incident_comparison import gateway_report, incident_report


def run(database, command, *args):
    return subprocess.run(
        [sys.executable, "-m", "opspilot", "--db", str(database), command, *args],
        cwd=database.parent, capture_output=True, encoding="utf-8", timeout=25,
    )


def test_saved_comparison_keeps_http_separate_from_history_and_database_unchanged(tmp_path):
    database = tmp_path / "reports.sqlite3"
    baseline = save_report(database, incident_report("before"))
    recovered = incident_report("after", healthy=True)
    recovered["evidence"][2].update(threshold=0.2, outcome="missing", reason="metric_missing")
    after = save_report(database, recovered)
    disk = database.read_bytes()
    ids = baseline["task_id"], after["task_id"]

    result = run(database, "compare-incident", *ids)
    assert result.returncode == 0, result.stderr
    data = json.loads(result.stdout)
    assert data["window_relation"] == "same_window"
    assert (data["before"]["task_id"], data["after"]["task_id"]) == ids
    assert data["before"]["current_http"]["evidence"]["http_status"] == 503
    assert data["after"]["current_http"]["evidence"]["http_status"] == 200
    assert data["after"]["window"]["window_status"] == "anomaly_observed"
    assert data["observations"][1]["limitations"] == ["after_unavailable", "different_configuration"]

    markdown = run(database, "compare-incident", *ids, "--format", "markdown")
    assert markdown.returncode == 0, markdown.stderr
    assert all(value in markdown.stdout for value in ids)
    assert "Same historical window" in markdown.stdout
    assert "503" in markdown.stdout and "200" in markdown.stdout
    assert "Historical status" in markdown.stdout and "anomaly\\_observed" in markdown.stdout
    assert "metric\\_missing" in markdown.stdout and "Different configurations" in markdown.stdout
    assert "Evidence 2" in markdown.stdout and "No trace follow-ups recorded" in markdown.stdout
    assert "Gateway failure evidence" not in markdown.stdout

    legacy = run(database, "compare-http", *ids)
    assert legacy.returncode == 0, legacy.stderr
    assert "metric_comparisons" in json.loads(legacy.stdout)
    assert database.read_bytes() == disk


def test_gateway_comparison_displays_owned_classifications_after_handoff(tmp_path):
    database = tmp_path / "reports.sqlite3"
    before = save_report(database, gateway_report("fault"))
    after = save_report(database, gateway_report("ambiguous", matched=False, unknown=6))
    ids = before["task_id"], after["task_id"]
    bundle = tmp_path / "handoff.zip"
    exported = run(database, "export-reports", "--output", str(bundle), *ids)
    assert exported.returncode == 0, exported.stderr
    review = tmp_path / "review.sqlite3"
    imported = run(review, "import-reports", str(bundle))
    assert imported.returncode == 0, imported.stderr
    original = review.read_bytes()

    compared = run(review, "compare-incident", *ids)
    assert compared.returncode == 0, compared.stderr
    result = json.loads(compared.stdout)
    assert result["before"]["gateway_failure_evidence"] == before["gateway_failure_evidence"]
    assert result["after"]["gateway_failure_evidence"] == after["gateway_failure_evidence"]
    markdown = run(review, "compare-incident", *ids, "--format", "markdown")
    assert markdown.returncode == 0, markdown.stderr
    assert "| Classifications | Upstream connection failure (1 record) | No matches in covered logs |" in markdown.stdout
    assert "| Logs with unknown classification | 0 | 6 |" in markdown.stdout
    assert f"{ids[0]} | Upstream connection failure | 1 | 7 | 2026-01-01T00:00:00.123456789+00:00 |" in markdown.stdout
    assert review.read_bytes() == original


@pytest.mark.parametrize(("coverage", "expected_row"), [
    ("legacy", "| Coverage | Complete log coverage | Not recorded |"),
    ("partial", "| Classifications | Upstream connection failure (1 record) | No matches in available logs |"),
    ("unavailable", "| Logs with unknown classification | 0 | Unavailable |"),
])
def test_gateway_markdown_distinguishes_missing_and_partial_observations(coverage, expected_row):
    current = gateway_report("before")
    past = incident_report("after") if coverage == "legacy" else gateway_report("after", coverage=coverage, matched=False)
    rendered = render_incident_comparison_markdown(compare_incident_reports(current, past))
    assert "## Gateway failure evidence" in rendered
    assert expected_row in rendered


def test_gateway_markdown_shows_sample_time_in_utc():
    before = gateway_report("before")
    sample = before["gateway_failure_evidence"]["classifications"][0]["samples"][0]
    sample["timestamp"] = "2026-01-01T08:00:00.123456789+08:00"
    rendered = render_incident_comparison_markdown(compare_incident_reports(before, incident_report("after")))
    assert "2026-01-01T00:00:00.123456789+00:00" in rendered
    assert sample["timestamp"] not in rendered


def test_command_identifies_missing_and_non_historical_inputs(tmp_path):
    database = tmp_path / "reports.sqlite3"
    report = incident_report("regular-http")
    del report["incident"]
    regular = save_report(database, report)["task_id"]
    historical = save_report(database, incident_report("history"))["task_id"]

    missing = run(database, "compare-incident", historical, "missing-id")
    assert missing.returncode == 1 and "missing-id" in missing.stderr
    invalid = run(database, "compare-incident", historical, regular)
    assert invalid.returncode == 2 and regular in invalid.stderr and "historical" in invalid.stderr
