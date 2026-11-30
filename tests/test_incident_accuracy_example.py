import json
import subprocess
import sys
from copy import deepcopy

import pytest

from test_diagnostic_regression import EXAMPLE


def _evaluate(directory, *args):
    return subprocess.run(
        [sys.executable, str(EXAMPLE / "incident_accuracy.py"), *map(str, args)],
        cwd=directory, capture_output=True, encoding="utf-8", timeout=90,
    )


def _case(identifier):
    cases = json.loads((EXAMPLE / "incident-accuracy-cases.json").read_text(encoding="utf-8"))
    return next(case for case in cases if case["id"] == identifier)


def test_cases_do_not_reveal_the_expected_diagnosis_in_the_prompt():
    cases = json.loads((EXAMPLE / "incident-accuracy-cases.json").read_text(encoding="utf-8"))
    assert {case["question"] for case in cases} == {"Investigate the checkout service during the selected window."}


def test_accuracy_runs_and_reads_back_eight_cases(tmp_path, monkeypatch):
    reports = tmp_path / "reports"
    result = _evaluate(tmp_path, "--reports", reports)
    assert result.returncode == 0, result.stdout or result.stderr
    verdict = json.loads(result.stdout)
    assert verdict["passed"] is True and verdict["summary"]["evaluated"] == 8
    assert verdict["summary"]["execution_errors"] == 0
    assert verdict["summary"]["diagnostic_errors"] == {
        "false_positive": 0, "false_negative": 0, "incorrect_attribution": 0, "unsupported_clean": 0,
    }
    cases = {item["id"]: item for item in verdict["cases"]}
    assert set(cases) == {
        "healthy", "active-fault", "recovered-history", "metric-timeout",
        "truncated-logs", "log-scope", "foreign-request", "source-disagreement",
    }
    assert all(case["task_id"] and case["passed"] for case in cases.values())
    for name, exceeded in (("recovered-history", True), ("source-disagreement", False)):
        checks = {item["field"]: item["actual"] for item in cases[name]["checks"]}
        assert checks["observations.metric:error_rate.threshold_exceeded"] is exceeded
    assert list(tmp_path.iterdir()) == [reports]
    assert {item.stem for item in reports.iterdir()} == set(cases)

    monkeypatch.syspath_prepend(str(EXAMPLE))
    from incident_accuracy import assess_case

    fault = json.loads((reports / "active-fault.json").read_text(encoding="utf-8"))
    assert fault["task_id"] == cases["active-fault"]["task_id"]
    fault_base = fault["planned_scope"]["service_url"].removesuffix("/gateway/")
    missed = deepcopy(fault)
    missed["incident"]["window_status"] = "undetermined"
    assert assess_case(_case("active-fault"), missed, fault_base)["deviations"] == ["false_negative"]
    foreign_source = deepcopy(fault)
    foreign_source["evidence"][1]["source"] = "http://127.0.0.1:1/foreign"
    assert assess_case(_case("active-fault"), foreign_source, fault_base)["deviations"] == ["incorrect_attribution"]
    misplaced = deepcopy(fault)
    trace = misplaced["incident_traces"]["followups"][0]["trace"]
    trace["leaf_error_evidence_indexes"] = [0]
    assert assess_case(_case("active-fault"), misplaced, fault_base)["deviations"] == ["incorrect_attribution"]
    wrong_step = deepcopy(fault)
    leaf = wrong_step["incident_traces"]["followups"][0]["trace"]["leaf_error_evidence_indexes"][0]
    wrong_step["evidence"][leaf]["operation"] = "DELETE /unrelated"
    assert assess_case(_case("active-fault"), wrong_step, fault_base)["deviations"] == ["incorrect_attribution"]

    truncated = json.loads((reports / "truncated-logs.json").read_text(encoding="utf-8"))
    truncated_base = truncated["planned_scope"]["service_url"].removesuffix("/gateway/")
    truncated["incident"]["window_status"] = "no_anomaly_observed"
    assert assess_case(_case("truncated-logs"), truncated, truncated_base)["deviations"] == ["unsupported_clean"]

    timed_out = json.loads((reports / "metric-timeout.json").read_text(encoding="utf-8"))
    timeout_base = timed_out["planned_scope"]["service_url"].removesuffix("/gateway/")
    wrong_gap = deepcopy(timed_out)
    wrong_gap["incident"]["unavailable_evidence_indexes"] = [
        index for index, row in enumerate(wrong_gap["evidence"]) if row["tool"] == "inspect_service_log"
    ]
    assert assess_case(_case("metric-timeout"), wrong_gap, timeout_base)["deviations"] == ["incorrect_attribution"]
    timed_out["status"] = "no_failure_observed"
    assert assess_case(_case("metric-timeout"), timed_out, timeout_base)["deviations"] == ["unsupported_clean"]


def test_accuracy_flags_a_wrong_conclusion_without_calling_it_an_execution_error(tmp_path):
    case = _case("active-fault")
    case["expected"]["incident"]["window_status"] = "no_anomaly_observed"
    case_file = tmp_path / "wrong.json"
    case_file.write_text(json.dumps([case]), encoding="utf-8")

    result = _evaluate(tmp_path, "--cases", case_file)
    assert result.returncode == 1, result.stdout or result.stderr
    verdict = json.loads(result.stdout)
    assert verdict["summary"]["execution_errors"] == 0
    scored, = verdict["cases"]
    assert scored["task_id"] and scored["deviations"] == ["false_positive"]
    failed, = [item for item in scored["checks"] if not item["passed"]]
    assert (failed["field"], failed["expected"], failed["actual"]) == (
        "incident.window_status", "no_anomaly_observed", "anomaly_observed",
    )


def test_accuracy_does_not_score_cli_or_invalid_case_failure(tmp_path):
    case = _case("healthy")
    case["inputs"]["window"][0] = "invalid"
    cases = tmp_path / "invalid.json"
    cases.write_text(json.dumps([case]), encoding="utf-8")
    result = _evaluate(tmp_path, "--cases", cases)

    assert result.returncode != 0
    summary = json.loads(result.stdout)["summary"]
    assert summary["execution_errors"] == 1 and summary["evaluated"] == 0
    assert not any(summary["diagnostic_errors"].values())


@pytest.mark.parametrize(("section", "value"), [
    ("incident", None),
    ("incident_traces", {"log_evidence_index": 0, "followups": [None]}),
])
def test_malformed_readback_is_an_execution_error(monkeypatch, section, value):
    monkeypatch.syspath_prepend(str(EXAMPLE))
    import incident_accuracy

    report = {
        "task_id": "fixture-report", "status": "undetermined",
        "incident": {"window_status": "anomaly_observed", "current_evidence_index": 0,
                     "window_evidence_indexes": [0], "anomaly_evidence_indexes": [0], "unavailable_evidence_indexes": []},
        "evidence": [{"tool": "inspect_service_log", "trace_candidates": {"candidates": []}}],
        section: value,
    }
    monkeypatch.setattr(incident_accuracy, "collect_report", lambda case: (report, report, "http://127.0.0.1:1"))
    outcome = incident_accuracy._run_case(_case("active-fault"), None)
    assert outcome["passed"] is False and "execution_error" in outcome
    assert "deviations" not in outcome


@pytest.mark.parametrize("fault", ["missing_gaps", "empty_logs", "invalid_window_status"])
def test_invalid_labels_are_rejected_before_running_the_case(monkeypatch, fault):
    monkeypatch.syspath_prepend(str(EXAMPLE))
    import incident_accuracy

    case = _case("healthy")
    if fault == "missing_gaps":
        del case["expected"]["unavailable_sources"]
    elif fault == "empty_logs":
        case["expected"]["observations"]["logs"] = {}
    else:
        case["expected"]["incident"]["window_status"] = "spelling_error"

    def forbidden_run(case):
        pytest.fail("An invalid label must fail before the diagnosis runs.")

    monkeypatch.setattr(incident_accuracy, "collect_report", forbidden_run)
    outcome = incident_accuracy._run_case(case, None)
    assert outcome["passed"] is False and "execution_error" in outcome


def test_fixture_accepts_utc_z_windows(tmp_path):
    case = _case("healthy")
    case["inputs"]["window"] = [value.replace("+00:00", "Z") for value in case["inputs"]["window"]]
    cases = tmp_path / "utc-z.json"
    cases.write_text(json.dumps([case]), encoding="utf-8")
    result = _evaluate(tmp_path, "--cases", cases)
    assert result.returncode == 0, result.stdout or result.stderr
