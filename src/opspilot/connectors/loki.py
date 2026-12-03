"""Read scoped service-log evidence from Loki's range query API."""

import json
import re
from collections.abc import Iterator
from contextlib import closing
from dataclasses import dataclass, field
from datetime import datetime, timezone
from http.client import HTTPConnection, HTTPException, HTTPSConnection
from time import monotonic
from urllib.parse import quote, urlencode, urlsplit

from opspilot.connectors.http_deadline import connect_before_deadline, interrupt_at_deadline, is_loopback, remaining_time
from opspilot.core.diagnosis import (
    SERVICE_LOG_ERROR_LEVELS, TRACE_LOG_ERROR_CODE_PATTERN, TRACE_LOG_LEVELS, LogFieldCount, ServiceLogRead, TraceLogRecord,
)
from opspilot.core.gateway_evidence import GatewayLogEvent, GatewaySignals
from opspilot.core.incident_window import IncidentWindow
from opspilot.core.trace_evidence import MAX_INCIDENT_TRACE_LOOKUPS, TraceLogSelection, normalize_trace_id
from opspilot.loki_config import LOKI_MAX_RESPONSE_BYTES, LokiConfig

_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
_NANOSECONDS = 1_000_000_000
_HTTP_ERRORS = {401: "authentication_failed", 403: "access_denied", 408: "request_timeout", 504: "request_timeout"}
_ERROR_CODE = re.compile(TRACE_LOG_ERROR_CODE_PATTERN)


def _trace_log_projection(trace: str, level: str, code: str, *, mapped_level: bool) -> str:
    levels = "|".join(sorted(TRACE_LOG_LEVELS))
    unknown = "" if mapped_level else "UNKNOWN"
    return (
        '{{ $level := "" }}'
        f'{{{{ if eq (printf "%T" {level}) "string" }}}}'
        f'{{{{ $level = upper (trim {level}) }}}}'
        f'{{{{ if and $level (not (count "^({levels})$" $level)) }}}}'
        f'{{{{ $level = "{unknown}" }}}}{{{{ end }}}}{{{{ end }}}}'
        '{{ $code := "" }}'
        f'{{{{ if and (eq (printf "%T" {code}) "string") (count "^{TRACE_LOG_ERROR_CODE_PATTERN}$" {code}) }}}}'
        f'{{{{ $code = {code} }}}}{{{{ end }}}}'
        f'{{"trace_id":{{{{ printf "%q" {trace} }}}},'
        '"level":{{ printf "%q" $level }},"error_code":{{ printf "%q" $code }}}'
    )


def _template_lookup(variable: str, path: list[str]) -> str:
    # Lookups walk objects only. A missing or non-object parent leaves the value empty.
    return f"{{{{ {variable} := . }}}}" + "".join(
        f'{{{{ if eq (printf "%T" {variable}) "map[string]interface {{}}" }}}}'
        f'{{{{ {variable} = index {variable} {json.dumps(key)} }}}}'
        f'{{{{ else }}}}{{{{ {variable} = "" }}}}{{{{ end }}}}'
        for key in path
    )


def _body_field(entry: object, field: str, fields: dict[str, list[str]]) -> object:
    for key in fields.get(field, [field]):
        if not isinstance(entry, dict):
            return None
        entry = entry.get(key)
    return entry


class _LokiReadError(Exception):
    pass


def _unix_nanoseconds(stamp: datetime) -> int:
    delta = stamp - _EPOCH
    return (delta.days * 86400 + delta.seconds) * _NANOSECONDS + delta.microseconds * 1000


def _timestamp(nanoseconds: int) -> str:
    seconds, fraction = divmod(nanoseconds, _NANOSECONDS)
    stamp = datetime.fromtimestamp(seconds, timezone.utc)
    return f"{stamp.strftime('%Y-%m-%dT%H:%M:%S')}.{fraction:09d}+00:00"


def _parse_stamp(value: object) -> int:
    if not isinstance(value, str) or not 1 <= len(value) <= 20:
        raise ValueError
    digits = value.removeprefix("-")
    if not digits.isascii() or not digits.isdecimal() or len(digits) > 19:
        raise ValueError
    stamp = int(value)
    if not -(2**63) <= stamp < 2**63:
        raise ValueError
    return stamp


@dataclass(frozen=True)
class _LogRow:
    stamp: int
    ordinal: int
    level: str
    trace_id: object
    gateway_event: GatewayLogEvent | None = None
    error_code: str | None = None
    anomalous_status: int | None = None


def _trace_record(row: _LogRow) -> TraceLogRecord:
    result: TraceLogRecord = {
        "timestamp": _timestamp(row.stamp), "loki_row": row.ordinal,
        "level": row.level if row.level in TRACE_LOG_LEVELS else "UNKNOWN",
    }
    if row.error_code is not None:
        result["error_code"] = row.error_code
    return result


def _matches_trace(value: object, trace_id: str) -> bool:
    if not isinstance(value, str):
        return False
    try:
        return normalize_trace_id(value) == trace_id
    except ValueError:
        return False


def _http_status(raw_status: object) -> int | None:
    if isinstance(raw_status, str) and len(raw_status) == 3 and raw_status.isascii() and raw_status.isdecimal():
        raw_status = int(raw_status)
    return raw_status if type(raw_status) is int and 100 <= raw_status <= 599 else None


def _field_value_is_valid(field: str, value: object) -> bool:
    if field == "status_code":
        return _http_status(value) is not None
    if not isinstance(value, str):
        return False
    if field == "level":
        return value.strip().upper() in TRACE_LOG_LEVELS
    if field == "error_code":
        return _ERROR_CODE.fullmatch(value) is not None
    try:
        normalize_trace_id(value)
    except ValueError:
        return False
    return True


def _field_counts(entries: list[tuple[int, int, dict]], fields: dict[str, list[str]], limit: int) -> dict[str, LogFieldCount]:
    samples = sorted(entries, key=lambda row: (-row[0], row[1]))[:limit]
    counts: dict[str, LogFieldCount] = {}
    for field in fields:
        values = [_body_field(entry, field, fields) for _, _, entry in samples]
        missing = sum(value is None for value in values)
        valid = sum(_field_value_is_valid(field, value) for value in values)
        counts[field] = {"valid": valid, "missing": missing, "invalid": len(values) - valid - missing}
    return counts


def _gateway_event(
    entry: dict, signals: GatewaySignals, stamp: int, ordinal: int, level: str, trace_id: object,
) -> GatewayLogEvent | None:
    status = _http_status(entry.get(signals["status_field"]))
    raw_markers = entry.get(signals["marker_field"])
    tokens = raw_markers.split(",") if isinstance(raw_markers, str) and len(raw_markers) <= 512 else []
    markers = list(dict.fromkeys(token.strip() for token in tokens))
    known = [marker for marker in markers if marker in signals["markers"]]
    if not known and (status is None or status < 500) and level not in SERVICE_LOG_ERROR_LEVELS:
        return None
    event: GatewayLogEvent = {
        "status": status, "markers": known, "markers_known": bool(known) and known == markers,
        "timestamp_unix_nano": str(stamp), "loki_row": ordinal,
    }
    if isinstance(trace_id, str):
        try:
            event["trace_id"] = normalize_trace_id(trace_id)
        except ValueError:
            pass
    return event


def _select_traces(rows: list[_LogRow]) -> TraceLogSelection:
    selection: TraceLogSelection = {"candidates": [], "missing_ids": 0, "invalid_ids": 0, "duplicate_rows": 0, "over_limit": 0}
    seen = set()
    for row in rows:
        if row.trace_id is None:
            selection["missing_ids"] += 1
            continue
        try:
            if not isinstance(row.trace_id, str):
                raise ValueError
            trace_id = normalize_trace_id(row.trace_id)
        except ValueError:
            selection["invalid_ids"] += 1
            continue
        if trace_id in seen:
            selection["duplicate_rows"] += 1
            continue
        seen.add(trace_id)
        if len(selection["candidates"]) >= MAX_INCIDENT_TRACE_LOOKUPS:
            selection["over_limit"] += 1
            continue
        selection["candidates"].append({
            "trace_id": trace_id, "timestamp": _timestamp(row.stamp), "level": row.level,
            "timestamp_unix_nano": str(row.stamp), "loki_row": row.ordinal,
        })
        if row.anomalous_status is not None:
            selection["candidates"][-1]["http_status"] = row.anomalous_status
    return selection


def _stream_rows(streams: list, label: str, service: str) -> Iterator[tuple[str, object]]:
    for stream in streams:
        if not isinstance(stream, dict) or not isinstance(stream.get("values"), list):
            yield "malformed_stream", None
            continue
        values = stream["values"]
        labels = stream.get("stream")
        if not isinstance(labels, dict) or not isinstance(labels.get(label), str):
            if not values:
                yield "malformed_stream", None
            scope = "invalid"
        else:
            scope = "scoped" if labels[label] == service else "out_of_scope"
        for value in values:
            yield scope, value


def _parse_rows(
    result: ServiceLogRead, body: bytearray, config: LokiConfig, service: str, start: int, end: int,
    include_trace_candidates: bool, include_gateway_events: bool, trace_id: str | None,
    *, inspect_json_fields: bool = False,
) -> None:
    payload = json.loads(body)
    if not isinstance(payload, dict) or payload.get("status") != "success":
        raise ValueError
    data = payload.get("data")
    if not isinstance(data, dict) or data.get("resultType") != "streams" or not isinstance(data.get("result"), list):
        raise ValueError

    signals = config.gateway_signals if include_gateway_events else None
    status_codes = config.anomaly_status_codes if trace_id is None else None
    source_fields = config.json_fields or {}
    mapped_level = "level" in source_fields
    fields = source_fields if trace_id is None else {}
    inspected_fields = dict(fields) if inspect_json_fields else {}
    if status_codes:
        inspected_fields["status_code"] = fields.get("status_code", ["status_code"])
    rows: list[_LogRow] = []
    sampled_entries: list[tuple[int, int, dict]] = []
    invalid = out_of_scope = ordinal = malformed = 0
    for scope, value in _stream_rows(data["result"], config.service_label, service):
        if scope == "malformed_stream":
            malformed += 1
            continue
        ordinal += 1
        if scope == "invalid":
            invalid += 1
            continue
        if scope == "out_of_scope":
            out_of_scope += 1
            continue
        try:
            if not isinstance(value, list) or len(value) not in (2, 3) or not isinstance(value[1], str):
                raise ValueError
            if len(value) == 3 and not isinstance(value[2], dict):
                raise ValueError
            stamp = _parse_stamp(value[0])
            if not start <= stamp <= end:
                out_of_scope += 1
                continue
            entry = json.loads(value[1])
            if inspected_fields and isinstance(entry, dict):
                sampled_entries.append((stamp, ordinal, entry))
            level = _body_field(entry, "level", fields)
            if not isinstance(level, str) or not level.strip():
                raise ValueError
            level = level.strip().upper()
            if mapped_level and level not in TRACE_LOG_LEVELS:
                raise ValueError
        except (ValueError, RecursionError):
            invalid += 1
            continue
        entry_trace = _body_field(entry, "trace_id", fields)
        if trace_id is not None and not _matches_trace(entry_trace, trace_id):
            out_of_scope += 1
            continue
        code = entry.get("error_code") if trace_id is not None else None
        error_code = code if isinstance(code, str) and _ERROR_CODE.fullmatch(code) else None
        event = None if signals is None else _gateway_event(entry, signals, stamp, ordinal, level, entry_trace)
        status = _http_status(_body_field(entry, "status_code", fields)) if status_codes else None
        rows.append(_LogRow(stamp, ordinal, level, entry_trace, event, error_code,
                            status if status_codes and status in status_codes else None))

    rows.sort(key=lambda row: (-row.stamp, row.ordinal))
    retained = rows[:config.max_entries]
    errors = [row for row in retained if row.level in SERVICE_LOG_ERROR_LEVELS]
    truncated = ordinal > config.max_entries
    unverified_status = False
    if inspected_fields:
        result["json_field_counts"] = _field_counts(sampled_entries, inspected_fields, config.max_entries)
    if status_codes:
        status_counts = result["json_field_counts"]["status_code"]
        unverified_status = status_counts["missing"] + status_counts["invalid"] > 0
        result["status_match_count"] = sum(row.anomalous_status is not None for row in retained)
    gaps = [
        name for name, present in (
            ("entry_limit", truncated), ("invalid_log_record", invalid), ("invalid_log_stream", malformed),
            ("out_of_scope_log_record", out_of_scope),
            ("unverified_log_fields", unverified_status),
            ("backend_warnings", payload.get("warnings")),
        ) if present
    ]
    result.update(
        outcome="observed", scope_complete=not gaps, received_entries=ordinal, matched_entries=len(retained),
        error_count=len(errors), invalid_entries=invalid, out_of_scope_entries=out_of_scope, truncated=truncated,
        log_gaps=gaps,
    )
    if malformed:
        result["malformed_streams"] = malformed
    if include_trace_candidates:
        result["trace_candidates"] = _select_traces([
            row for row in retained if row.level in SERVICE_LOG_ERROR_LEVELS or row.anomalous_status is not None
        ])
    if signals is not None:
        result["gateway_log_events"] = [row.gateway_event for row in retained if row.gateway_event is not None]
    if trace_id is not None:
        result["trace_log_records"] = [_trace_record(row) for row in retained]


@dataclass(frozen=True)
class LokiConnector:
    config: LokiConfig
    token: str | None = field(default=None, repr=False)
    deadline: float | None = None

    def trace_selector(self, service: str, trace_id: str) -> str:
        trace_id = normalize_trace_id(trace_id)
        selector = self.config.selector(service)
        identifiers = trace_id if not trace_id.startswith("0" * 16) else f"{trace_id}|{trace_id[16:]}"
        match = f"(?i)^({identifiers})$"
        # Read the JSON body directly so existing stream labels cannot supply a trace ID.
        # Drop formatter errors before returning lines because Loki preserves their original bodies.
        fields = self.config.json_fields or {}
        projected = ("trace_id", "level", "error_code")
        trace, level, code = (f"$source_{name}" if name in fields else f".{name}" for name in projected)
        lookups = "".join(_template_lookup(f"$source_{name}", fields[name]) for name in projected if name in fields)
        projection = (
            '{{ with fromJson (__line__) }}' + lookups
            + f'{{{{ if and (eq (printf "%T" {trace}) "string") (count "{match}" {trace}) }}}}'
            + _trace_log_projection(trace, level, code, mapped_level="level" in fields) + '{{ end }}{{ end }}'
        )
        return f'{selector} | line_format `{projection}` | __error__="" |= `{{"trace_id":` | keep {self.config.service_label}'

    def unavailable(
        self, window: IncidentWindow, service: str, reason: str, *, include_status_rule: bool = True,
    ) -> ServiceLogRead:
        result: ServiceLogRead = {
            "source": self.config.endpoint, "observed_at": datetime.now(timezone.utc).isoformat(),
            "window_start": window.start.isoformat(), "window_end": window.end.isoformat(), "service": service,
            "log_backend": "loki", "service_label": self.config.service_label, "tenant": self.config.tenant,
            "scope_complete": False, "outcome": "timeout" if reason == "request_timeout" else "missing",
            "reason": reason,
        }
        if include_status_rule and self.config.anomaly_status_codes is not None:
            result["anomaly_status_codes"] = self.config.anomaly_status_codes
        if self.config.json_fields is not None:
            result["json_fields"] = self.config.json_fields
        return result

    def _get(self, params: dict[str, str | int], body: bytearray) -> int:
        url = urlsplit(self.config.endpoint)
        host = url.hostname
        if host is None:
            raise _LokiReadError("invalid_request")
        headers = {"Accept": "application/json", "Accept-Encoding": "identity"}
        if self.token:
            if url.scheme != "https" and not is_loopback(host):
                raise _LokiReadError("insecure_auth_endpoint")
            headers["Authorization"] = f"Bearer {self.token}"
        if self.config.tenant is not None:
            headers["X-Scope-OrgID"] = self.config.tenant
        path = quote(url.path, safe="/%:@!$&'()*+,;=") + "?" + urlencode(params)
        connection_type = HTTPSConnection if url.scheme == "https" else HTTPConnection
        deadline = monotonic() + self.config.timeout_seconds
        if self.deadline is not None:
            deadline = min(deadline, self.deadline)
        connection = connection_type(host, url.port, timeout=remaining_time(deadline))
        with closing(connect_before_deadline(connection, deadline)):
            with interrupt_at_deadline(connection.sock, deadline):
                connection.request("GET", path, headers=headers)
                with connection.getresponse() as response:
                    remaining_time(deadline)
                    if response.status != 200:
                        return response.status
                    if response.length is not None and response.length > LOKI_MAX_RESPONSE_BYTES:
                        raise _LokiReadError("response_limit")
                    while not response.isclosed():
                        remaining_time(deadline)
                        chunk = response.read1(min(16384, LOKI_MAX_RESPONSE_BYTES + 1 - len(body)))
                        remaining_time(deadline)
                        if not chunk:
                            break
                        body.extend(chunk)
                        if len(body) > LOKI_MAX_RESPONSE_BYTES:
                            raise _LokiReadError("response_limit")
                    if response.length:
                        raise _LokiReadError("invalid_response")
                    return response.status

    def inspect_window(
        self, window: IncidentWindow, service: str, *, include_trace_candidates: bool = False,
        include_gateway_events: bool = False, trace_id: str | None = None, inspect_json_fields: bool = False,
    ) -> ServiceLogRead:
        if trace_id is None:
            selector = self.config.selector(service)
        else:
            trace_id = normalize_trace_id(trace_id)
            selector = self.trace_selector(service, trace_id)
        start, end = _unix_nanoseconds(window.start), _unix_nanoseconds(window.end)
        params = {
            "query": selector, "start": start, "end": end + 1,
            "limit": self.config.max_entries + 1, "direction": "backward",
        }
        body = bytearray()
        status = None
        include_status_rule = trace_id is None
        try:
            status = self._get(params, body)
            if status != 200:
                raise _LokiReadError(_HTTP_ERRORS.get(status, "unexpected_http_status"))
        except TimeoutError:
            return self.unavailable(window, service, "request_timeout", include_status_rule=include_status_rule)
        except (OSError, HTTPException):
            return self.unavailable(window, service, "transport_error", include_status_rule=include_status_rule)
        except (ValueError, _LokiReadError) as error:
            reason = str(error) if isinstance(error, _LokiReadError) else "invalid_request"
            result = self.unavailable(window, service, reason, include_status_rule=include_status_rule)
            if status is not None:
                result["http_status"] = status
            return result

        result = self.unavailable(window, service, "invalid_response", include_status_rule=include_status_rule)
        result["http_status"] = status
        try:
            _parse_rows(result, body, self.config, service, start, end, include_trace_candidates, include_gateway_events,
                        trace_id, inspect_json_fields=inspect_json_fields)
        except (ValueError, RecursionError):
            return result
        del result["reason"]
        return result
