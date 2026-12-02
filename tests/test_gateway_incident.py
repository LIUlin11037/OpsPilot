import json
from urllib.parse import urlsplit

import pytest

from test_incident_trace_cli import A, B, C, QUERY, output, respond, run
from test_loki import GATEWAY_SIGNALS
from test_loki_incident_cli import _write_target


END = 1704067290000000000
LOKI = "/loki/api/v1/query_range"


def _row(status, markers, trace_id, stamp=END, *, level="ERROR"):
    return [str(stamp), json.dumps({
        "response": status, "signals": markers, "trace_id": trace_id, "level": level,
        "message": "private text",
    })]


def _logs(rows, neighbors=()):
    return json.dumps({
        "status": "success", "data": {"resultType": "streams", "result": [
            {"stream": {"app": "orders"}, "values": rows},
            {"stream": {"app": "neighbor"}, "values": neighbors},
        ]},
    }).encode()


def test_gateway_classification_confines_citations_to_the_historical_log(tmp_path, processing_service):
    rows = [
        _row(503, "failed", A), _row(503, "-", B, END - 1), _row(504, "expired", C, END - 2),
        _row(504, "expired", B, END - 3), _row(503, "failed", None, END + 1),
        _row(503, "expired", None, END - 4),
    ]

    def response(path):
        if urlsplit(path).path == LOKI:
            return 200, _logs(rows, [_row(503, "failed", B)])
        if urlsplit(path).path == "/ready":
            return 503, b""
        return respond(path)

    with processing_service(response) as (url, requests):
        _write_target(tmp_path, url.removesuffix("/processing"), gateway_signals=GATEWAY_SIGNALS)
        preview = output(run(tmp_path, *QUERY, "--plan", "Investigate"))
        assert preview["checks"][1]["gateway_signals"] == GATEWAY_SIGNALS and not requests
        report = output(run(tmp_path, *QUERY, "Investigate"))
        gateway = report["gateway_failure_evidence"]
        assert gateway["coverage"] == "partial" and gateway["unknown_count"] == 3
        assert gateway["evidence_index"] == 1
        assert [
            (group["category"], group["count"], group["samples"][0]["trace_id"])
            for group in gateway["classifications"]
        ] == [("upstream_connect_failure", 1, A), ("upstream_timeout", 1, C)]
        assert gateway["classifications"][0]["samples"][0]["loki_row"] == 1
        assert report["next_checks"][0]["scope"].keys() == {"service", "observed_at"}
        assert "gateway_log_events" not in repr(report) and "private text" not in repr(report)

        task = report["task_id"]
        (tmp_path / "target.json").unlink()
        rechecked = output(run(tmp_path, "recheck", task))
        assert rechecked["gateway_failure_evidence"] == gateway
        assert [urlsplit(path).path for path in requests].count(LOKI) == 2

    assert output(run(tmp_path, "report", task)) == report
    markdown = run(tmp_path, "report", task, "--format", "markdown").stdout
    assert "Gateway failure evidence" in markdown and "Upstream connection failure" in markdown
    assert "Upstream timeout" in markdown and "Logs with unknown classification" in markdown


@pytest.mark.parametrize(("status", "rows", "coverage", "unknown"), [
    (200, (), "complete", 0),
    (200, [_row(503, None, A)], "complete", 1),
    (200, [_row(503, "failed", A), _row(504, "expired", A)], "complete", 2),
    (200, [_row(503, "failed", A), _row(200, "failed", A, level="INFO")], "complete", 2),
    (200, [_row(503, "failed", A), _row(None, "failed", A, level="INFO")], "complete", 2),
    (403, (), "unavailable", 0),
])
def test_gateway_unknown_and_unavailable_are_distinct(tmp_path, processing_service, status, rows, coverage, unknown):
    def response(path):
        return (status, _logs(rows)) if urlsplit(path).path == LOKI else respond(path)

    with processing_service(response) as (url, _):
        _write_target(tmp_path, url.removesuffix("/processing"), gateway_signals=GATEWAY_SIGNALS)
        report = output(run(tmp_path, *QUERY, "Investigate"))
    assert report["gateway_failure_evidence"] == {
        "evidence_index": 1, "coverage": coverage, "unknown_count": unknown, "classifications": [],
    }


def test_confirmed_gateway_failure_at_info_level_is_a_historical_anomaly(tmp_path, processing_service):
    def response(path):
        if urlsplit(path).path == LOKI:
            return 200, _logs([_row(503, "failed", A, level="INFO")])
        return respond(path)

    with processing_service(response) as (url, _):
        _write_target(tmp_path, url.removesuffix("/processing"), gateway_signals=GATEWAY_SIGNALS)
        report = output(run(tmp_path, *QUERY, "Investigate"))
    assert report["evidence"][1]["error_count"] == 0
    assert report["incident"]["current_health"] == "healthy"
    assert report["incident"]["window_status"] == "anomaly_observed"
    assert report["incident"]["anomaly_evidence_indexes"] == [1]
    assert report["status"] == "undetermined"
    assert report["next_checks"][0]["evidence_indexes"] == [1]
