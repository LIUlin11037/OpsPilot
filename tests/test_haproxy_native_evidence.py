import importlib.util
from pathlib import Path

import pytest


def evidence():
    path = Path(__file__).resolve().parents[1] / "examples/haproxy-onboarding/native_evidence.py"
    spec = importlib.util.spec_from_file_location("haproxy_evidence", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_capture_keeps_native_status_marker_and_time_without_creating_a_trace_id():
    capture = evidence()
    found = capture.access_records(
        "ignored startup message\n"
        "OPSPILOT 1700000000 009 target 503 SC fault1\n"
        "OPSPILOT 1700000001 125 target 503 -- fault2\n"
        "OPSPILOT 1700000002 003 neighbor 504 sH neighbor1",
        {"fault1", "fault2"},
    )
    assert found == {
        "fault1": ("target", "1700000000009000000", "503", "SC"),
        "fault2": ("target", "1700000001125000000", "503", "--"),
    }
    streams = capture.loki_payload(found)["streams"]
    assert streams[0]["stream"] == {"service_name": "target"}
    assert '"trace_id"' not in streams[0]["values"][0][1]
    assert '"termination_state": "SC"' in streams[0]["values"][0][1]


def test_duplicate_native_request_is_not_silently_overwritten():
    capture = evidence()
    line = "OPSPILOT 1700000000 001 target 503 SC repeat"
    with pytest.raises(ValueError, match="Duplicate"):
        capture.access_records(f"{line}\n{line}", {"repeat"})
