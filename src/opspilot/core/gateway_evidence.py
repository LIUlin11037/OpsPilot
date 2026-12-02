"""Contracts for normalized gateway access log observations."""

from typing import Literal, TypedDict


GatewayFailureCategory = Literal["upstream_connect_failure", "upstream_timeout"]
GATEWAY_FAILURE_CATEGORIES: tuple[GatewayFailureCategory, ...] = ("upstream_connect_failure", "upstream_timeout")


class GatewayMarkerRule(TypedDict):
    category: GatewayFailureCategory
    status: int


class GatewaySignals(TypedDict):
    status_field: str
    marker_field: str
    markers: dict[str, GatewayMarkerRule]


class _GatewayLogEventFields(TypedDict):
    status: int | None
    markers: list[str]
    markers_known: bool
    timestamp_unix_nano: str
    loki_row: int


class GatewayLogEvent(_GatewayLogEventFields, total=False):
    trace_id: str


class _GatewaySampleFields(TypedDict):
    status: int
    markers: list[str]
    timestamp: str
    timestamp_unix_nano: str
    loki_row: int


class GatewayFailureSample(_GatewaySampleFields, total=False):
    trace_id: str


class GatewayClassification(TypedDict):
    category: GatewayFailureCategory
    count: int
    samples: list[GatewayFailureSample]


class GatewayFailureEvidence(TypedDict):
    evidence_index: int
    coverage: Literal["complete", "partial", "unavailable"]
    unknown_count: int
    classifications: list[GatewayClassification]
