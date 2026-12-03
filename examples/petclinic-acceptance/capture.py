"""Capture PetClinic request windows and publish their observed logs to isolated Loki."""

import argparse
import hashlib
import json
import re
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from time import monotonic, sleep, time
from urllib.error import HTTPError
from urllib.parse import urlsplit
from urllib.request import Request, urlopen
from uuid import uuid4

from opspilot.core.incident_window import timestamp_parts


NANO = 1_000_000_000
EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
OWNERS = "/api/customer/owners"
CUSTOMER_LOG = re.compile(
    r"^(?P<timestamp>\S+)\s+(?P<level>[A-Z]+)\s+\d+\s+---\s+"
    r"\[customers-service\]\s+\[[^\]]*\]\s+\[(?P<trace_id>[a-f0-9]{32})-[a-f0-9]{16}\]"
)


def local_origin(value):
    address = urlsplit(value)
    if (
        address.scheme != "http" or address.hostname != "127.0.0.1" or not address.port
        or address.username is not None or address.path or address.query or address.fragment
    ):
        raise argparse.ArgumentTypeError("Enter the local experiment origin as http://127.0.0.1:PORT.")
    return value


def utc(seconds):
    return datetime.fromtimestamp(seconds, timezone.utc).isoformat(timespec="seconds")


def save(path, payload):
    with path.open("x", encoding="utf-8") as handle:
        json.dump(payload, handle, indent=2)
        handle.write("\n")


def sample(origin):
    trace_id = uuid4().hex
    request = Request(origin + OWNERS, headers={"traceparent": f"00-{trace_id}-{uuid4().hex[:16]}-01"})
    started = monotonic()
    try:
        response = urlopen(request, timeout=12)
    except HTTPError as error:
        response = error
    with response:
        body = response.read(1024 * 1024 + 1)
        if len(body) > 1024 * 1024:
            raise ValueError("The isolated owners response exceeds 1 MiB.")
        return {
            "at": datetime.now(timezone.utc).isoformat(), "trace_id": trace_id, "http_status": response.status,
            "elapsed_ms": round((monotonic() - started) * 1000, 3), "body_sha256": hashlib.sha256(body).hexdigest(),
        }


def capture(args):
    start = int(time())
    requests = []
    for offset in ((0,) if args.smoke else (12, 18, 24, 36, 42, 48)):
        sleep(max(0, start + offset - time()))
        row = sample(args.origin)
        requests.append(row)
        print(f"{row['trace_id']} HTTP {row['http_status']}", flush=True)
    sleep(max(0, start + (0 if args.smoke else 70) - time()))
    save(args.output, {"start": utc(start), "end": utc(int(time()) + 1), "requests": requests})
    if any((row["http_status"] != 200 if args.expect == "healthy" else row["http_status"] < 500) for row in requests):
        raise ValueError(f"Unexpected HTTP status in the {args.expect} window.")


def lines(path):
    with path.open(encoding="utf-8-sig") as handle:
        for number, line in enumerate(handle, 1):
            if line.startswith("{"):
                yield number, json.loads(line, parse_float=Decimal)


def customer_timestamp(value):
    second, remainder = timestamp_parts(value)
    delta = second - EPOCH
    return (delta.days * 86400 + delta.seconds) * NANO + delta.microseconds * 1000 + int(remainder[:3].ljust(3, "0"))


def publish(args):
    statuses = {}
    for window in args.windows:
        for record in json.loads(window.read_text(encoding="utf-8"))["requests"]:
            statuses[record["trace_id"]] = record["http_status"]

    rows = {"api-gateway": [], "customers-service": []}
    provenance = []

    def append(service, number, stamp, values):
        rows[service].append([str(stamp), json.dumps(values)])
        provenance.append({
            "service": service, "source_line": number, "timestamp_unix_nano": str(stamp), **values,
        })

    observed = set()
    for number, event in lines(args.access):
        request = event.get("request", {})
        if request.get("uri") != OWNERS:
            continue
        headers = {name.lower(): values for name, values in request.get("headers", {}).items()}
        parts = headers.get("traceparent", [""])[0].split("-")
        if len(parts) != 4 or parts[1] not in statuses:
            continue
        trace_id = parts[1]
        if event["status"] != statuses[trace_id] or trace_id in observed:
            raise ValueError("The gateway access log disagrees with the recorded HTTP request.")
        append("api-gateway", number, int(event["ts"] * NANO), {
            "level": event["level"].upper(), "trace_id": trace_id, "status_code": event["status"],
        })
        observed.add(trace_id)
    if observed != statuses.keys():
        raise ValueError("Some captured requests do not have a corresponding access log.")

    # The upstream app supplies its own Logback pattern. Keep only the request's native header fields.
    with args.customers.open(encoding="utf-8-sig") as log:
        for number, line in enumerate(log, 1):
            if (event := CUSTOMER_LOG.match(line)) and event["trace_id"] in statuses:
                append("customers-service", number, customer_timestamp(event["timestamp"]), {
                    "level": event["level"], "trace_id": event["trace_id"],
                })
    failed = {trace_id for trace_id, status in statuses.items() if status >= 500}
    if not any(row["trace_id"] in failed for row in provenance if row["service"] == "customers-service"):
        raise ValueError("No native customers-service log belongs to a recorded failing request.")
    push = {"streams": [
        {"stream": {"service_name": service}, "values": sorted(values)} for service, values in rows.items() if values
    ]}
    request = Request(args.loki + "/loki/api/v1/push", data=json.dumps(push).encode(),
                      headers={"Content-Type": "application/json"})
    with urlopen(request, timeout=10) as response:
        if response.status != 204:
            raise RuntimeError(f"Isolated Loki ingestion returned HTTP {response.status}.")
    save(args.output, provenance)
    print({service: len(values) for service, values in rows.items()})


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    take = commands.add_parser("capture")
    take.add_argument("--origin", required=True, type=local_origin)
    take.add_argument("--expect", choices=("healthy", "failed"), required=True)
    take.add_argument("--smoke", action="store_true")
    take.add_argument("--output", required=True, type=Path)
    take.set_defaults(run=capture)
    push = commands.add_parser("publish")
    push.add_argument("--loki", required=True, type=local_origin)
    push.add_argument("--access", required=True, type=Path)
    push.add_argument("--customers", required=True, type=Path)
    push.add_argument("--windows", required=True, type=Path, nargs="+")
    push.add_argument("--output", required=True, type=Path)
    push.set_defaults(run=publish)
    args = parser.parse_args()
    args.run(args)


if __name__ == "__main__":
    main()
