from urllib.parse import parse_qs, urlsplit

from test_incident_trace_cli import QUERY, output, respond, run, write_rows, write_target


def test_history_saves_by_default_and_rechecks_using_the_saved_scope(tmp_path, monkeypatch, processing_service):
    monkeypatch.setenv("OPSPILOT_PROMETHEUS_TOKEN", "fixture-prometheus-token")
    monkeypatch.setenv("OPSPILOT_JAEGER_TOKEN", "fixture-jaeger-token")
    with processing_service(respond) as (endpoint, requests):
        write_target(tmp_path, endpoint.removesuffix("/processing"))
        write_rows(tmp_path)
        preview = output(run(tmp_path, *QUERY, "--follow-traces", "--plan", "Check history"))
        assert not requests and not (tmp_path / "reports.sqlite3").exists()
        initial = run(tmp_path, *QUERY, "--follow-traces", "Check history")
        report = output(initial)
        task_id = report["task_id"]
        assert task_id in initial.stderr
        task = output(run(tmp_path, "task", task_id))
        assert task["status"] == "completed" and task["request"]["kind"] == "incident_window"
        assert task["plan"] == preview
        assert task["checkpoint"]["evidence"] == report["evidence"]
        assert len(task["attempts"]) == 5 and all(item["outcome"] == "observed" for item in task["attempts"])
        database = (tmp_path / "reports.sqlite3").read_bytes()
        assert b"fixture-prometheus-token" not in database and b"fixture-jaeger-token" not in database

        (tmp_path / "target.json").unlink()
        before = list(requests)
        assert output(run(tmp_path, "resume", task_id)) == report
        assert requests == before
        fresh = output(run(tmp_path, "recheck", task_id))
        assert fresh["task_id"] != task_id and fresh["previous_task_id"] == task_id
        assert fresh["incident"]["window_start"] == report["incident"]["window_start"]
        assert fresh["evidence"][0]["observed_at"] > report["evidence"][0]["observed_at"]
        def scopes(paths):
            for path in paths:
                fields = parse_qs(urlsplit(path).query)
                fields.pop("timeout", None)
                yield urlsplit(path).path, fields

        assert list(scopes(requests[len(before):])) == list(scopes(before))
    assert output(run(tmp_path, "report", task_id)) == report
    delta = output(run(tmp_path, "compare-incident", task_id, fresh["task_id"]))
    assert delta["window_relation"] == "same_window"
