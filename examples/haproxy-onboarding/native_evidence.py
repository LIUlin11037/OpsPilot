"""Preserve the native fields of the tagged HAProxy experiment requests."""

import json
import re
from collections import defaultdict


_ACCESS = re.compile(r"OPSPILOT ([0-9]{1,12}) ([0-9]{3}) (target|neighbor) ([0-9]{3}) (\S{2}) ([A-Za-z0-9]+)")


def access_records(log, sample_ids):
    rows = {}
    for line in log.splitlines():
        match = _ACCESS.fullmatch(line)
        if not match:
            continue
        seconds, millis, service, status, marker, sample = match.groups()
        if sample not in sample_ids:
            continue
        if sample in rows:
            raise ValueError(f"Duplicate tagged access record for {sample}.")
        rows[sample] = (service, str(int(seconds) * 1_000_000_000 + int(millis) * 1_000_000), status, marker)
    return rows


def loki_payload(rows):
    streams = defaultdict(list)
    for sample, (service, stamp, status, marker) in rows.items():
        streams[service].append([stamp, json.dumps({
            "level": "INFO", "status_code": status, "termination_state": marker, "sample": sample,
        })])
    return {"streams": [
        {"stream": {"service_name": service}, "values": sorted(values, key=lambda item: int(item[0]))}
        for service, values in streams.items()
    ]}
