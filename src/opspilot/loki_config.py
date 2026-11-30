"""Validate a single Loki log source and its read limits."""

import re
from dataclasses import dataclass
from urllib.parse import urlsplit

from opspilot.config_file import parse_timeout_seconds

LOKI_MAX_RESPONSE_BYTES = 1024 * 1024
_LABEL = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
_TENANT = re.compile(r"[A-Za-z0-9!_.*'()-]{1,150}")


@dataclass(frozen=True)
class LokiConfig:
    base_url: str
    service_label: str = "service_name"
    tenant: str | None = None
    timeout_seconds: float = 5
    max_entries: int = 500

    @property
    def endpoint(self) -> str:
        return f"{self.base_url}/loki/api/v1/query_range"

    def selector(self, service: str) -> str:
        if not re.fullmatch(r"[A-Za-z0-9_.:/-]{1,128}", service):
            raise ValueError("Loki requires an exact nonempty prometheus.service value.")
        return f'{{{self.service_label}="{service}"}}'


def parse_loki_config(value: object) -> LokiConfig:
    if not isinstance(value, dict):
        raise ValueError("loki must be a JSON object.")
    if value.keys() - {"base_url", "service_label", "tenant", "timeout_seconds", "max_entries"}:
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
    return LokiConfig(base.rstrip("/"), label, tenant, timeout, maximum)
