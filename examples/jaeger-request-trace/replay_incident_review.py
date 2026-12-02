"""Replay unified incident review with archived v2.9 reports and no network access."""

import argparse
import hashlib
import json
import shutil
import sqlite3
from contextlib import closing
from pathlib import Path
from uuid import uuid4

from replay_service_calls import cli, read_json, write_json


DB = "reports.sqlite3"
FLAG = "--include-downstream-logs"


def reviewed(directory, task_id, format_name):
    return cli(directory, "report", task_id, FLAG, "--format", format_name)


def insert_invalid_examples(directory, report, other_task_id):
    foreign, wrong_trace, wrong_reference, wrong_coverage = (str(uuid4()) for _ in range(4))
    details = report["downstream_log_check"]
    with closing(sqlite3.connect(directory / DB)) as connection, connection:
        for task_id, override in (
            (foreign, {"original_task_id": other_task_id}),
            (wrong_trace, {"trace_id": "f" * 32 if details["trace_id"] != "f" * 32 else "e" * 32}),
            (wrong_reference, {"evidence_index": -1}),
        ):
            payload = {key: value for key, value in report.items() if key != "task_id"}
            payload["downstream_log_check"] = {**details, **override}
            connection.execute("INSERT INTO reports VALUES (?, ?)", (task_id, json.dumps(payload)))
        payload = {key: value for key, value in report.items() if key != "task_id"}
        payload["evidence"] = [{**report["evidence"][0], "http_status": 403}]
        connection.execute("INSERT INTO reports VALUES (?, ?)", (wrong_coverage, json.dumps(payload)))
    return foreign, sorted([wrong_trace, wrong_reference, wrong_coverage])


def replay(archive, output):
    records = read_json(archive / "verification.json")
    original_id = records["original_task_id"]
    runs = records["runs"]
    ids = [run["task_id"] for run in runs.values()]
    source = archive / "jaeger"
    digest = hashlib.sha256((source / DB).read_bytes()).hexdigest()
    original = json.loads(cli(source, "report", original_id))
    original_markdown = cli(source, "report", original_id, "--format", "markdown")

    cache = {name: reviewed(source, original_id, name) for name in ("json", "markdown")}
    review = json.loads(cache["json"])
    checks = {entry["task_id"]: entry for entry in review["downstream_log_checks"]}
    assert review["original"] == original and set(checks) == set(ids)
    assert not review["invalid_downstream_log_checks"] and cache["markdown"].startswith(original_markdown)
    for label, run in runs.items():
        saved = json.loads(cli(source, "report", run["task_id"]))
        assert saved == read_json(source / f"{label}.json")
        assert cli(source, "report", run["task_id"], "--format", "markdown") == (source / f"{label}.md").read_text(encoding="utf-8")
        check = checks[run["task_id"]]
        evidence = saved["evidence"][check["evidence_index"]]
        assert all(check[key] == value for key, value in saved["downstream_log_check"].items())
        assert check["source"] == evidence["source"] and check["observed_at"] == evidence["observed_at"]
        assert check["result"] == run["result"] and check["reason"] == run["reason"]
        assert len(check["trace_log_records"]) == run["records"] and run["task_id"] in cache["markdown"]

    bundle = output / "review.zip"
    imported = output / "imported"
    imported.mkdir()
    cli(source, "export-reports", "--output", str(bundle), original_id, *ids)
    cli(imported, "import-reports", str(bundle))
    for format_name, expected in cache.items():
        assert reviewed(imported, original_id, format_name) == expected
    write_json(output / "review.json", review)
    (output / "review.md").write_text(cache["markdown"], encoding="utf-8")

    damaged = output / "invalid-examples"
    damaged.mkdir()
    shutil.copyfile(imported / DB, damaged / DB)
    foreign_id, invalid_ids = insert_invalid_examples(
        damaged, read_json(source / "matched.json"), records["gateway_only_rejected"],
    )
    damaged_view = json.loads(reviewed(damaged, original_id, "json"))
    assert damaged_view["original"] == original and damaged_view["downstream_log_checks"] == review["downstream_log_checks"]
    assert [row["task_id"] for row in damaged_view["invalid_downstream_log_checks"]] == invalid_ids
    assert foreign_id not in json.dumps(damaged_view)
    write_json(damaged / "review.json", damaged_view)

    older_id = records["gateway_only_rejected"]
    older_report = json.loads(reviewed(archive / "envoy", older_id, "json"))
    assert older_report["original"]["task_id"] == older_id
    assert older_report["downstream_log_checks"] == older_report["invalid_downstream_log_checks"] == []
    assert hashlib.sha256((source / DB).read_bytes()).hexdigest() == digest
    return {
        "original_task_id": original_id, "supplement_results": {task_id: row["result"] for task_id, row in checks.items()},
        "older_report_without_supplements": older_id, "excluded_invalid_task_ids": invalid_ids,
        "ignored_foreign_task_id": foreign_id, "identical_formats_after_import": list(cache), "source_unchanged": True,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--archive", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    output = args.output.resolve()
    output.mkdir(parents=True)
    result = replay(args.archive.resolve(), output)
    write_json(output / "verification.json", result)
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
