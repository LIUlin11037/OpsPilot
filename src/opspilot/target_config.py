"""Configuration for the read-only workflows of a diagnostic target."""

from dataclasses import dataclass
from pathlib import Path

from opspilot.config_file import parse_timeout_seconds, read_config_object
from opspilot.health_config import HealthConfig, parse_health_config
from opspilot.jaeger_config import JaegerConfig, parse_jaeger_config
from opspilot.loki_config import LokiConfig, parse_loki_config
from opspilot.prometheus_config import PrometheusConfig, parse_prometheus_config


@dataclass(frozen=True)
class RabbitMQTargetConfig:
    management_url: str
    queue: str
    vhost: str = "/"
    timeout_seconds: float = 5.0
    consumer_health_url: str | None = None
    processing_url: str | None = None
    processing_record: Path | None = None


@dataclass(frozen=True)
class OrderTargetConfig:
    environment: str
    orders_db: Path
    inventory_db: Path
    shipping_db: Path


@dataclass(frozen=True)
class TargetConfig:
    health: HealthConfig | None = None
    rabbitmq: RabbitMQTargetConfig | None = None
    hirehub_snapshot: Path | None = None
    voting_snapshot: Path | None = None
    order: OrderTargetConfig | None = None
    prometheus: PrometheusConfig | None = None
    jaeger: JaegerConfig | None = None
    loki: LokiConfig | None = None


def _rabbitmq_string(data: dict[str, object], field: str, default: str = "") -> str:
    value = data.get(field, default)
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"rabbitmq.{field} must be a nonempty string.")
    return value


def _parse_rabbitmq(data: dict[str, object], config_dir: Path) -> RabbitMQTargetConfig:
    fields = {
        "management_url", "queue", "vhost", "timeout_seconds",
        "consumer_health_url", "processing_url", "processing_record",
    }
    if data.keys() - fields:
        raise ValueError("RabbitMQ configuration contains unsupported fields.")
    if "processing_url" in data and "processing_record" in data:
        raise ValueError("rabbitmq.processing_url and rabbitmq.processing_record are mutually exclusive.")
    consumer_health_url = (
        _rabbitmq_string(data, "consumer_health_url") if "consumer_health_url" in data else None
    )
    processing_url = _rabbitmq_string(data, "processing_url") if "processing_url" in data else None
    processing_record = (
        config_dir / _rabbitmq_string(data, "processing_record")
        if "processing_record" in data else None
    )
    return RabbitMQTargetConfig(
        management_url=_rabbitmq_string(data, "management_url"),
        queue=_rabbitmq_string(data, "queue"),
        vhost=_rabbitmq_string(data, "vhost", "/"),
        timeout_seconds=parse_timeout_seconds(data.get("timeout_seconds", 5.0)),
        consumer_health_url=consumer_health_url,
        processing_url=processing_url,
        processing_record=processing_record,
    )


def _parse_snapshot(data: object, config_dir: Path, label: str) -> Path:
    section = label.lower()
    if not isinstance(data, dict):
        raise ValueError(f"{section} must be a JSON object.")
    if data.keys() - {"snapshot"}:
        raise ValueError(f"{label} configuration contains unsupported fields.")
    snapshot = data.get("snapshot")
    if not isinstance(snapshot, str) or not snapshot.strip():
        raise ValueError(f"{section}.snapshot must be a nonempty path.")
    return config_dir / snapshot


def _parse_order(data: object, config_dir: Path) -> OrderTargetConfig:
    if not isinstance(data, dict):
        raise ValueError("order must be a JSON object.")
    unsupported = data.keys() - {"environment", "orders_db", "inventory_db", "shipping_db"}
    if unsupported:
        names = ", ".join(repr(name) for name in sorted(unsupported))
        raise ValueError(f"Order configuration contains unsupported fields: {names}.")

    def required(field: str) -> str:
        value = data.get(field)
        if not isinstance(value, str) or not value.strip():
            raise ValueError(f"order.{field} must be a nonempty string.")
        return value

    return OrderTargetConfig(
        environment=required("environment"),
        orders_db=config_dir / required("orders_db"),
        inventory_db=config_dir / required("inventory_db"),
        shipping_db=config_dir / required("shipping_db"),
    )


def load_target_config(path: Path) -> TargetConfig:
    data = read_config_object(path, "Target")
    unsupported = data.keys() - {"health", "rabbitmq", "hirehub", "voting", "order", "prometheus", "jaeger", "loki"}
    if unsupported:
        names = ", ".join(repr(name) for name in sorted(unsupported))
        raise ValueError(f"Target configuration contains unsupported fields: {names}.")
    if not data:
        raise ValueError("Target configuration requires a health, rabbitmq, hirehub, voting, order, or jaeger section.")
    health = data.get("health")
    rabbitmq = data.get("rabbitmq")
    if "health" in data and not isinstance(health, dict):
        raise ValueError("health must be a JSON object.")
    if "prometheus" in data and health is None:
        raise ValueError("prometheus requires a health section.")
    if "loki" in data and "prometheus" not in data:
        raise ValueError("loki requires a prometheus section to identify the incident service.")
    if "rabbitmq" in data and not isinstance(rabbitmq, dict):
        raise ValueError("rabbitmq must be a JSON object.")
    config_dir = path.absolute().parent
    return TargetConfig(
        health=parse_health_config(health, config_dir=config_dir) if isinstance(health, dict) else None,
        rabbitmq=_parse_rabbitmq(rabbitmq, config_dir) if isinstance(rabbitmq, dict) else None,
        hirehub_snapshot=_parse_snapshot(data["hirehub"], config_dir, "HireHub") if "hirehub" in data else None,
        voting_snapshot=_parse_snapshot(data["voting"], config_dir, "Voting") if "voting" in data else None,
        order=_parse_order(data["order"], config_dir) if "order" in data else None,
        prometheus=parse_prometheus_config(data["prometheus"]) if "prometheus" in data else None,
        jaeger=parse_jaeger_config(data["jaeger"]) if "jaeger" in data else None,
        loki=parse_loki_config(data["loki"]) if "loki" in data else None,
    )
