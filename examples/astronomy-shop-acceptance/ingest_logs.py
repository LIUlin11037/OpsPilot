"""Copy native frontend and payment log fields into the experiment's Loki."""

import argparse
import json
from collections import defaultdict
from datetime import datetime
from pathlib import Path
from urllib.request import Request, urlopen

from workload import loopback_url


def captured_logs(path: Path):
    with path.open(encoding="utf-8") as source:
        for source_line, line in enumerate(source, 1):
            if not line.endswith("\n"):
                break  # The collector can be writing the final batch.
            for group in json.loads(line)["resourceLogs"]:
                service = next((
                    attribute["value"].get("stringValue")
                    for attribute in group["resource"]["attributes"]
                    if attribute["key"] == "service.name"
                ), None)
                if service not in {"frontend", "payment"}:
                    continue
                for scope in group["scopeLogs"]:
                    for record in scope["logRecords"]:
                        yield source_line, service, record


def nanos(value: str) -> int:
    return int(datetime.fromisoformat(value).timestamp()) * 1_000_000_000


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--loki", type=loopback_url, required=True)
    parser.add_argument("--logs", type=Path, required=True)
    parser.add_argument("--windows", type=Path, nargs="+", required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()

    windows = [json.loads(path.read_text(encoding="utf-8")) for path in args.windows]
    limits = [(nanos(window["start"]), nanos(window["end"])) for window in windows]
    streams = defaultdict(list)
    provenance = []
    for source_line, service, record in captured_logs(args.logs):
        stamp = record.get("timeUnixNano", "0")
        if not any(start <= int(stamp) <= end for start, end in limits):
            continue
        values = {"level": record.get("severityText", "UNKNOWN").upper()}
        if trace_id := record.get("traceId"):
            values["trace_id"] = trace_id
        attributes = {attribute["key"]: attribute["value"] for attribute in record.get("attributes", [])}
        status = attributes.get("http.response.status_code", {}).get("intValue")
        if status is not None:
            values["status_code"] = int(status)
        streams[service].append((stamp, json.dumps(values, separators=(",", ":"))))
        provenance.append({
            "source_line": source_line, "service": service, "time_unix_nano": stamp,
            "native_severity": record.get("severityText"), "span_id": record.get("spanId"), **values,
        })

    if set(streams) != {"frontend", "payment"}:
        raise RuntimeError("Expected native logs from both frontend and payment.")
    body = {"streams": [
        {"stream": {"service_name": service}, "values": sorted(rows)}
        for service, rows in sorted(streams.items())
    ]}
    with args.output.open("x", encoding="utf-8") as output:
        json.dump(provenance, output, indent=2)

    request = Request(f"{args.loki}/loki/api/v1/push", data=json.dumps(body).encode(), headers={
        "Content-Type": "application/json",
    })
    with urlopen(request, timeout=10) as response:
        if response.status != 204:
            raise RuntimeError(f"Loki returned HTTP {response.status}.")
    print({service: len(rows) for service, rows in streams.items()})


if __name__ == "__main__":
    main()
