from http.client import HTTPConnection
import json
from time import sleep
from urllib.parse import parse_qs, urlsplit

import pytest

from opspilot.core.incident_window import parse_incident_window


WINDOW = parse_incident_window("2000-01-01T00:00:00Z", "2000-01-01T00:02:00Z")
START = 946684800000000000
END = 946684920000000000
TRACE_A = "12345678123456781234567812345678"
TRACE_B = "abcdef12abcdef12abcdef12abcdef12"
GATEWAY_SIGNALS = {
    "status_field": "response",
    "marker_field": "signals",
    "markers": {
        "failed": {"category": "upstream_connect_failure", "status": 503},
        "expired": {"category": "upstream_timeout", "status": 504},
    },
}


def _connector(url, token=None, **options):
    from opspilot.connectors.loki import LokiConnector
    from opspilot.loki_config import parse_loki_config

    return LokiConnector(parse_loki_config({"base_url": url, **options}), token)


def _line(stamp, level="INFO", trace_id=None):
    return [str(stamp), json.dumps({"level": level, "trace_id": trace_id, "message": "private text"})]


def _stream(service, *values):
    return {"stream": {"app": service}, "values": values}


def _body(*streams):
    return json.dumps({"status": "success", "data": {"resultType": "streams", "result": streams}}).encode()


def test_bounded_exact_get_and_nanosecond_order(processing_service, monkeypatch):
    from opspilot.connectors import loki

    class CaptureHeaders(HTTPConnection):
        def request(self, method, path, *, headers):
            assert method == "GET"
            assert headers["X-Scope-OrgID"] == "test-org"
            assert headers["Authorization"] == "Bearer readonly-key"
            super().request(method, path, headers=headers)

    monkeypatch.setattr(loki, "HTTPConnection", CaptureHeaders)
    body = _body(
        _stream("api/main", _line(START, "INFO"), _line(END - 2, "ERROR", TRACE_A)),
        _stream("api/main", _line(END, "FATAL", TRACE_B), _line(END - 1, "ERROR", TRACE_A)),
    )
    with processing_service(lambda _: (200, body)) as (url, requests):
        read = _connector(url, "readonly-key", tenant="test-org", service_label="app", max_entries=4).inspect_window(
            WINDOW, "api/main", include_trace_candidates=True,
        )

    assert len(requests) == 1
    parsed = urlsplit(requests[0])
    assert parsed.path == "/processing/loki/api/v1/query_range"
    assert parse_qs(parsed.query) == {
        "query": ['{app="api/main"}'], "start": [str(START)], "end": [str(END + 1)],
        "limit": ["5"], "direction": ["backward"],
    }
    assert read["outcome"] == "observed" and read["scope_complete"] is True
    assert (read["matched_entries"], read["error_count"]) == (4, 3)
    selection = read["trace_candidates"]
    assert [x["trace_id"] for x in selection["candidates"]] == [TRACE_B, TRACE_A]
    assert [x["timestamp_unix_nano"] for x in selection["candidates"]] == [str(END), str(END - 1)]
    assert selection["duplicate_rows"] == 1
    assert "readonly-key" not in repr(read) and "private text" not in repr(read)


def test_request_log_read_rechecks_exact_service_window_and_trace(processing_service):
    def row(stamp, trace_id, code):
        return [str(stamp), json.dumps({
            "trace_id": trace_id, "level": "error", "error_code": code, "message": "private text", "status": 503,
        })]

    body = _body(
        _stream("neighbor", row(END, TRACE_A, "FOREIGN_SERVICE")),
        _stream("orders", row(END, TRACE_B, "FOREIGN_REQUEST"),
                row(END + 1, TRACE_A, "OUTSIDE_WINDOW"), row(END, TRACE_A.upper(), "DB_TIMEOUT"),
                row(START, TRACE_A, "private unstructured value")),
    )
    with processing_service(lambda _: (200, body)) as (url, requests):
        read = _connector(url, service_label="app").inspect_window(WINDOW, "orders", trace_id=TRACE_A)
    query = parse_qs(urlsplit(requests[0]).query)
    assert len(requests) == 1
    assert query["query"][0].startswith('{app="orders"} | line_format `{{ with fromJson (__line__) }}')
    assert query["query"][0].endswith('| __error__="" |= `{"trace_id":` | keep app')
    assert TRACE_A in query["query"][0] and query["end"] == [str(END + 1)]
    assert read["scope_complete"] is False and read["matched_entries"] == 2
    assert read["trace_log_records"] == [
        {"timestamp": "2000-01-01T00:02:00.000000000+00:00", "loki_row": 4, "level": "ERROR", "error_code": "DB_TIMEOUT"},
        {"timestamp": "2000-01-01T00:00:00.000000000+00:00", "loki_row": 5, "level": "ERROR"},
    ]
    assert "private" not in repr(read) and "FOREIGN" not in repr(read)


def test_request_log_read_uses_the_row_limit_and_legacy_id(processing_service):
    body = _body(_stream("orders", _line(START, "INFO", "a" * 16), _line(END, "WARN", "a" * 16)))
    with processing_service(lambda _: (200, body)) as (url, requests):
        read = _connector(url, service_label="app", max_entries=1).inspect_window(WINDOW, "orders", trace_id="a" * 16)
    query = parse_qs(urlsplit(requests[0]).query)
    assert "0" * 16 + "a" * 16 in query["query"][0] and query["limit"] == ["2"]
    assert read["scope_complete"] is False and read["truncated"] is True
    assert [row["level"] for row in read["trace_log_records"]] == ["WARN"]


def test_trace_filter_reads_the_body_when_service_label_is_named_trace_id():
    connector = _connector("http://127.0.0.1", service_label="trace_id")
    query = connector.trace_selector("orders", TRACE_A)
    assert query.startswith('{trace_id="orders"} | line_format `{{ with fromJson (__line__) }}')
    assert f'(count "(?i)^({TRACE_A})$" .trace_id)' in query and query.endswith("| keep trace_id")


def test_json_fields_use_literal_keys_and_nested_objects(processing_service):
    fields = {"level": ["event", "severity"], "trace_id": ["trace.id"], "status_code": ["http", "status"]}
    entries = [
        [str(END), json.dumps({
            "event": {"severity": "info"}, "trace.id": TRACE_A, "trace_id": TRACE_B, "http": {"status": "422"},
        })],
        [str(END - 1), json.dumps({"event": {"severity": "error"}, "trace_id": TRACE_B})],
        [str(END - 2), json.dumps({"event": [{"severity": "error"}], "trace.id": TRACE_B})],
    ]
    with processing_service(lambda _: (200, _body(_stream("api", *entries)))) as (url, _):
        read = _connector(url, service_label="app", json_fields=fields, anomaly_status_codes=[422]).inspect_window(
            WINDOW, "api", include_trace_candidates=True,
        )
    assert read["json_fields"] == fields and read["log_gaps"] == ["invalid_log_record", "unverified_log_fields"]
    assert (read["error_count"], read["status_match_count"], read["invalid_entries"]) == (1, 1, 1)
    selected = read["trace_candidates"]
    candidate, = selected["candidates"]
    assert (candidate["trace_id"], candidate["level"], candidate["http_status"]) == (TRACE_A, "INFO", 422)
    assert selected["missing_ids"] == 1


def test_mapped_level_rejects_unrecognized_values_as_coverage_gaps(processing_service):
    fields = {"level": ["severity"], "trace_id": ["traceId"]}
    native = _body(_stream("api", [str(END), json.dumps({"severity": "message text", "traceId": TRACE_A})]))
    projected = _body(_stream("api", _line(END, "message text", TRACE_A)))
    for body, trace in ((native, None), (projected, TRACE_A)):
        with processing_service(lambda _: (200, body)) as (url, _):
            read = _connector(url, service_label="app", json_fields=fields).inspect_window(WINDOW, "api", trace_id=trace)
        assert read["scope_complete"] is False and read["log_gaps"] == ["invalid_log_record"]
        assert read["matched_entries"] == 0 and read["invalid_entries"] == 1


@pytest.mark.parametrize(("fields", "field"), [
    (None, "json_fields"), ({"extra": ["foo"]}, "json_fields"), ({"trace_id": "traceId"}, "trace_id"),
    ({"level": []}, "level"), ({"level": ["foo", "bar", "baz", "deep", "deeper"]}, "level"),
    ({"status_code": [True]}, "status_code"), ({"error_code": ['key` | json']}, "error_code"),
])
def test_json_fields_reject_invalid_path_configuration(fields, field):
    with pytest.raises(ValueError, match=rf"loki\.json_fields.*{field if field != 'json_fields' else ''}"):
        _connector("http://127.0.0.1", json_fields=fields)


def test_partial_rows_keep_only_valid_records_inside_scope(processing_service):
    body = _body(
        _stream("neighbor", _line(END, "ERROR", TRACE_A)),
        _stream("api", _line(END + 1, "ERROR", TRACE_A), _line(START - 1, "ERROR", TRACE_A),
                [str(END), "bad json"], _line(END, "ERROR", TRACE_B)),
    )
    with processing_service(lambda _: (200, body)) as (url, _):
        read = _connector(url, service_label="app").inspect_window(WINDOW, "api", include_trace_candidates=True)
    assert read["scope_complete"] is False
    assert (read["matched_entries"], read["error_count"], read["invalid_entries"], read["out_of_scope_entries"]) == (1, 1, 1, 3)
    assert [x["trace_id"] for x in read["trace_candidates"]["candidates"]] == [TRACE_B]


def test_invalid_stream_label_keeps_real_row_counts_and_ordinals(processing_service):
    body = _body(
        {"stream": {"different_label": "api"}, "values": [_line(START)] * 3},
        {"stream": {"app": "api"}, "values": None},
        _stream("api", _line(END, "ERROR", TRACE_B)),
    )
    with processing_service(lambda _: (200, body)) as (url, _):
        read = _connector(url, service_label="app", max_entries=3).inspect_window(
            WINDOW, "api", include_trace_candidates=True,
        )
    assert (read["received_entries"], read["invalid_entries"], read["matched_entries"]) == (4, 3, 1)
    assert read["malformed_streams"] == 1
    assert read["scope_complete"] is False and read["truncated"] is True
    assert read["trace_candidates"]["candidates"][0]["loki_row"] == 4


def test_loki_values_validate_optional_structured_metadata(processing_service):
    body = _body(_stream(
        "api", [*_line(START), False], [*_line(END, "ERROR", TRACE_B), {"fixture": "example"}],
    ))
    with processing_service(lambda _: (200, body)) as (url, _):
        read = _connector(url, service_label="app").inspect_window(WINDOW, "api")
    assert (read["matched_entries"], read["invalid_entries"], read["error_count"]) == (1, 1, 1)
    assert read["scope_complete"] is False


def test_entry_limit_keeps_newest_and_marks_incomplete(processing_service):
    body = _body(_stream("api", _line(START, "ERROR", TRACE_A), _line(END)))
    with processing_service(lambda _: (200, body)) as (url, _):
        read = _connector(url, service_label="app", max_entries=1).inspect_window(WINDOW, "api")
    assert read["scope_complete"] is False and read["truncated"] is True
    assert read["matched_entries"] == 1 and read["error_count"] == 0
    assert "trace_candidates" not in read


def test_gateway_events_use_only_configured_fields_and_scoped_rows(processing_service):
    def row(stamp, status, marker, trace=TRACE_A, level="INFO"):
        return [str(stamp), json.dumps({
            "level": level, "response": status, "signals": marker, "trace_id": trace, "message": "private text",
        })]

    body = _body(
        _stream("neighbor", row(END, 503, "failed")),
        _stream("api", row(END + 1, 503, "failed"), row(END, 503, "failed"),
                row(END - 1, 503, "raw private signal", trace="invalid"),
                row(START, 200, "-")),
    )
    with processing_service(lambda _: (200, body)) as (url, _):
        base = {"service_label": "app", "max_entries": 3}
        read = _connector(url, **base, gateway_signals=GATEWAY_SIGNALS).inspect_window(
            WINDOW, "api", include_gateway_events=True,
        )
        legacy = _connector(url, **base).inspect_window(WINDOW, "api")
    assert "gateway_log_events" not in legacy
    exact, unknown = read["gateway_log_events"]
    assert exact == {
        "status": 503, "markers": ["failed"], "markers_known": True, "trace_id": TRACE_A,
        "timestamp_unix_nano": str(END), "loki_row": 3,
    }
    assert unknown["markers"] == [] and not unknown["markers_known"] and "trace_id" not in unknown
    assert "private" not in repr(read)


@pytest.mark.parametrize("mapping", [
    {},
    {**GATEWAY_SIGNALS, "status_field": "bad field"},
    {**GATEWAY_SIGNALS, "markers": {"invalid": {"category": "injected", "status": 503}}},
    {**GATEWAY_SIGNALS, "markers": {"failed": {"category": "upstream_connect_failure", "status": 200}}},
])
def test_gateway_signal_mapping_rejects_invalid_configuration(mapping):
    with pytest.raises(ValueError, match="loki.gateway_signals"):
        _connector("http://127.0.0.1", gateway_signals=mapping)


@pytest.mark.parametrize(("status", "body", "outcome", "reason"), [
    (200, _body(), "observed", None),
    (200, b'{"status":"success","data":{"resultType":"streams"}}', "missing", "invalid_response"),
    (200, b" " * (1024 * 1024 + 1), "missing", "response_limit"),
    (302, b"", "missing", "unexpected_http_status"),
    (401, b"token body", "missing", "authentication_failed"),
    (403, b"token body", "missing", "access_denied"),
])
def test_zero_or_failed_queries_remain_distinct(processing_service, status, body, outcome, reason):
    with processing_service(lambda _: (status, body)) as (url, requests):
        read = _connector(url).inspect_window(WINDOW, "api")
    assert len(requests) == 1
    assert (read["outcome"], read.get("reason")) == (outcome, reason)
    assert read["scope_complete"] is (outcome == "observed")
    assert read.get("error_count") == (0 if outcome == "observed" else None)


def test_timeout_is_not_an_empty_result(processing_service):
    def slow(_):
        sleep(0.2)
        return 200, _body()

    with processing_service(slow) as (url, _):
        read = _connector(url, timeout_seconds=0.05).inspect_window(WINDOW, "api")
    assert read["outcome"] == "timeout" and read["reason"] == "request_timeout"


def test_credentials_are_not_sent_over_nonlocal_http():
    read = _connector("http://example.invalid", "secret").inspect_window(WINDOW, "api")
    assert read["reason"] == "insecure_auth_endpoint"


@pytest.mark.parametrize("options", [
    {"base_url": "https://user:secret@example.test"},
    {"base_url": "https://example.test?token=secret"},
    {"service_label": 'app=~".*"'}, {"tenant": "one|two"}, {"tenant": None},
    {"max_entries": True}, {"max_entries": 501}, {"timeout_seconds": 10.01},
])
def test_loki_rejects_invalid_config(options):
    from opspilot.loki_config import parse_loki_config

    with pytest.raises(ValueError, match="loki"):
        parse_loki_config({"base_url": "https://example.test", **options})
