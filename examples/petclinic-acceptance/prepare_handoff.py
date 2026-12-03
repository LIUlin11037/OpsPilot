"""Prepare the read-only files for a first-time PetClinic incident investigation."""

import argparse
import json
from pathlib import Path
from shutil import copyfile

from capture import local_origin, save
from opspilot.core.incident_window import parse_incident_window


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--read-origin", required=True, type=local_origin)
    parser.add_argument("--captures", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()

    windows = {}
    for label, name in (("baseline", "A"), ("fault", "B"), ("recovery", "C")):
        window = json.loads((args.captures / f"{name}.json").read_text(encoding="utf-8"))
        parse_incident_window(window["start"], window["end"])
        windows[label] = {key: window[key] for key in ("start", "end")}
        if name == "B":
            windows[label]["sample_trace_id"] = window["requests"][-1]["trace_id"]

    origin = args.read_origin
    loki = {
        "base_url": origin + "/logs", "service_label": "service_name",
        "timeout_seconds": 5, "max_entries": 100, "anomaly_status_codes": [500, 502, 503, 504],
    }
    target = {
        "health": {"service_url": origin + "/health"},
        "prometheus": {
            "base_url": origin + "/prometheus", "service": "api-gateway", "step_seconds": 5,
            "queries": {
                "error_rate": {"metric": "http_server_requests_seconds_count", "unit": "ratio", "threshold": 0.1},
            },
        },
        "loki": loki, "jaeger": {"base_url": origin + "/traces", "timeout_seconds": 5},
    }
    args.output.mkdir(parents=True)
    save(args.output / "target.json", target)
    save(args.output / "loki.json", loki)
    save(args.output / "windows.json", windows)
    guide = Path(__file__).resolve().parents[2] / "docs" / "first-petclinic-onboarding.md"
    copyfile(guide, args.output / "START.md")


if __name__ == "__main__":
    main()
