"""Validate a single Loki log source and its read limits."""

import re
from dataclasses import dataclass
from urllib.parse import urlsplit

from opspilot.config_file import parse_timeout_seconds
from opspilot.core.gateway_evidence import GATEWAY_FAILURE_CATEGORIES, GatewaySignals

LOKI_MAX_RESPONSE_BYTES = 1024 * 1024
LOKI_RANGE_PATH = "/loki/api/v1/query_range"
_LABEL = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
_TENANT = re.compile(r"[A-Za-z0-9!_.*'()-]{1,150}")
_FIELD = re.compile(r"[A-Za-z_][A-Za-z0-9_-]{0,63}")
_MARKER = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,31}")
_JSON_KEY = re.compile(r"[A-Za-z0-9_@.-]{1,64}")
_LOG_FIELDS = frozenset({"level", "trace_id", "status_code", "error_code"})


@dataclass(frozen=True)
class LokiConfig:
    base_url: str
    service_label: str = "service_name"
    tenant: str | None = None
    timeout_seconds: float = 5
    max_entries: int = 500
    gateway_signals: GatewaySignals | None = None
    anomaly_status_codes: list[int] | None = None
    json_fields: dict[str, list[str]] | None = None

    @property
    def endpoint(self) -> str:
        return f"{self.base_url}{LOKI_RANGE_PATH}"

    def selector(self, service: str) -> str:
        if not re.fullmatch(r"[A-Za-z0-9_.:/-]{1,128}", service):
            raise ValueError("Loki requires an exact nonempty prometheus.service value.")
        return f'{{{self.service_label}="{service}"}}'


def _parse_gateway_signals(value: object) -> GatewaySignals:
    error = "loki.gateway_signals"
    if not isinstance(value, dict) or value.keys() != {"status_field", "marker_field", "markers"}:
        raise ValueError(f"{error} requires status_field, marker_field and markers.")
    status_field, marker_field = value["status_field"], value["marker_field"]
    if any(not isinstance(field, str) or not _FIELD.fullmatch(field) for field in (status_field, marker_field)):
        raise ValueError(f"{error} field names must identify top-level JSON fields.")
    if status_field == marker_field:
        raise ValueError(f"{error} requires distinct status_field and marker_field.")
    markers = value["markers"]
    if not isinstance(markers, dict) or not 1 <= len(markers) <= 16:
        raise ValueError(f"{error}.markers requires 1 to 16 rules.")
    for marker, rule in markers.items():
        if not isinstance(marker, str) or not _MARKER.fullmatch(marker):
            raise ValueError(f"{error}.markers keys must be short ASCII markers.")
        if (
            not isinstance(rule, dict) or rule.keys() != {"category", "status"}
            or rule["category"] not in GATEWAY_FAILURE_CATEGORIES
            or type(rule["status"]) is not int or not 500 <= rule["status"] <= 599
        ):
            raise ValueError(f"{error}.markers.{marker} requires a supported category and a 5xx status.")
    return {"status_field": status_field, "marker_field": marker_field,
            "markers": {marker: dict(rule) for marker, rule in markers.items()}}


def _parse_json_fields(value: object) -> dict[str, list[str]] | None:
    if not isinstance(value, dict) or value.keys() - _LOG_FIELDS:
        raise ValueError("loki.json_fields must map level, trace_id, status_code, or error_code to JSON paths.")
    for field, path in value.items():
        if not isinstance(path, list) or not 1 <= len(path) <= 4 or any(
            not isinstance(key, str) or not _JSON_KEY.fullmatch(key) for key in path
        ):
            raise ValueError(f"loki.json_fields.{field} requires 1 to 4 JSON keys using ASCII letters, digits, _, @, . or -.")
    return {field: list(path) for field, path in value.items()} or None


def parse_loki_config(value: object) -> LokiConfig:
    if not isinstance(value, dict):
        raise ValueError("loki must be a JSON object.")
    if value.keys() - {
        "base_url", "service_label", "tenant", "timeout_seconds", "max_entries", "gateway_signals", "anomaly_status_codes",
        "json_fields",
    }:
        raise ValueError("loki configuration contains unsupported fields.")
    base = value.get("base_url")
    error = "loki.base_url must be an HTTP(S) URL without credentials, a query or a fragment."
    if not isinstance(base, str) or any(c.isspace() or ord(c) < 32 or c in "?#\\" for c in base):
        raise ValueError(error)
    try:
        url = urlsplit(base)
        valid = url.scheme in ("http", "https") and url.hostname and url.port != 0 and url.username is None
    except ValueError:
        valid = False
    if not valid:
        raise ValueError(error)

    label = value.get("service_label", "service_name")
    if not isinstance(label, str) or not _LABEL.fullmatch(label):
        raise ValueError("loki.service_label must be a Loki stream label name.")
    tenant = value.get("tenant")
    if "tenant" in value and (not isinstance(tenant, str) or not _TENANT.fullmatch(tenant) or tenant in (".", "..")):
        raise ValueError("loki.tenant must identify exactly one valid Loki tenant.")
    try:
        timeout = parse_timeout_seconds(value.get("timeout_seconds", 5))
    except ValueError as exc:
        raise ValueError(f"loki.{exc}") from exc
    if timeout > 10:
        raise ValueError("loki.timeout_seconds must be at most 10 seconds.")
    maximum = value.get("max_entries", 500)
    if type(maximum) is not int or not 1 <= maximum <= 500:
        raise ValueError("loki.max_entries must be an integer between 1 and 500.")
    signals = _parse_gateway_signals(value["gateway_signals"]) if "gateway_signals" in value else None
    codes = value.get("anomaly_status_codes")
    if "anomaly_status_codes" in value and (
        not isinstance(codes, list) or not 1 <= len(codes) <= 16
        or any(type(code) is not int or not 400 <= code <= 599 for code in codes)
        or len(set(codes)) != len(codes)
    ):
        raise ValueError("loki.anomaly_status_codes requires 1 to 16 distinct integer HTTP statuses in 400–599.")
    fields = _parse_json_fields(value["json_fields"]) if "json_fields" in value else None
    return LokiConfig(base.rstrip("/"), label, tenant, timeout, maximum, signals, sorted(codes) if codes else None, fields)
