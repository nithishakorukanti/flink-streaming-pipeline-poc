"""
Kafka source and sink connector configuration for MSK integration.

Provides dataclass-based configuration for Apache Kafka consumers and
producers with MSK-compatible security settings (SASL_SSL). Includes
serialization/deserialization utilities for the event schema.
"""

import json
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Optional

from src.event_processor import UserEvent


@dataclass
class KafkaSourceConfig:
    """Configuration for a Kafka consumer (source connector)."""

    bootstrap_servers: str
    topic: str
    group_id: str
    security_protocol: str = "SASL_SSL"
    sasl_mechanism: str = "AWS_MSK_IAM"
    auto_offset_reset: str = "earliest"
    enable_auto_commit: bool = False
    max_poll_records: int = 500
    fetch_max_wait_ms: int = 500
    session_timeout_ms: int = 30000
    extra_properties: dict = field(default_factory=dict)


@dataclass
class KafkaSinkConfig:
    """Configuration for a Kafka producer (sink connector)."""

    bootstrap_servers: str
    topic: str
    security_protocol: str = "SASL_SSL"
    sasl_mechanism: str = "AWS_MSK_IAM"
    acks: str = "all"
    retries: int = 3
    batch_size: int = 16384
    linger_ms: int = 10
    compression_type: str = "snappy"
    idempotence: bool = True
    extra_properties: dict = field(default_factory=dict)


class KafkaConnector:
    """
    Manages Kafka source and sink configurations with MSK-compatible settings.

    Provides factory methods for creating consumer/producer configs and
    utilities for serializing/deserializing user interaction events to/from
    the Kafka wire format (JSON with ISO-8601 timestamps).
    """

    def __init__(self, bootstrap_servers: str, security_protocol: str = "SASL_SSL"):
        self.bootstrap_servers = bootstrap_servers
        self.security_protocol = security_protocol

    def create_source_config(
        self,
        topic: str,
        group_id: str,
        auto_offset_reset: str = "earliest",
        **kwargs: Any,
    ) -> KafkaSourceConfig:
        """
        Create a Kafka consumer configuration.

        Args:
            topic: The source topic to consume from.
            group_id: Consumer group identifier.
            auto_offset_reset: Where to start reading if no committed offset exists.
            **kwargs: Additional consumer properties.

        Returns:
            A fully populated KafkaSourceConfig dataclass.
        """
        return KafkaSourceConfig(
            bootstrap_servers=self.bootstrap_servers,
            topic=topic,
            group_id=group_id,
            security_protocol=self.security_protocol,
            auto_offset_reset=auto_offset_reset,
            extra_properties=kwargs,
        )

    def create_sink_config(
        self,
        topic: str,
        acks: str = "all",
        compression_type: str = "snappy",
        **kwargs: Any,
    ) -> KafkaSinkConfig:
        """
        Create a Kafka producer configuration.

        Args:
            topic: The sink topic to produce to.
            acks: Acknowledgement level ("all", "1", "0").
            compression_type: Message compression algorithm.
            **kwargs: Additional producer properties.

        Returns:
            A fully populated KafkaSinkConfig dataclass.
        """
        return KafkaSinkConfig(
            bootstrap_servers=self.bootstrap_servers,
            topic=topic,
            security_protocol=self.security_protocol,
            acks=acks,
            compression_type=compression_type,
            extra_properties=kwargs,
        )

    @staticmethod
    def serialize_event(event: UserEvent) -> bytes:
        """
        Serialize a UserEvent to JSON bytes for Kafka production.

        Converts the event to a JSON object with ISO-8601 timestamp format,
        suitable for cross-language consumption.

        Args:
            event: The UserEvent to serialize.

        Returns:
            UTF-8 encoded JSON bytes.
        """
        payload = {
            "event_id": event.event_id,
            "user_id": event.user_id,
            "event_type": event.event_type,
            "timestamp": event.timestamp.isoformat(),
            "properties": event.properties,
        }
        return json.dumps(payload, default=str).encode("utf-8")

    @staticmethod
    def deserialize_event(data: bytes) -> UserEvent:
        """
        Deserialize JSON bytes from Kafka into a UserEvent.

        Parses ISO-8601 timestamps and reconstructs the full event object.

        Args:
            data: UTF-8 encoded JSON bytes from Kafka.

        Returns:
            A reconstructed UserEvent instance.

        Raises:
            json.JSONDecodeError: If the data is not valid JSON.
            KeyError: If required fields are missing.
            ValueError: If the timestamp format is invalid.
        """
        payload = json.loads(data.decode("utf-8"))
        return UserEvent(
            user_id=payload["user_id"],
            event_type=payload["event_type"],
            timestamp=datetime.fromisoformat(payload["timestamp"]),
            properties=payload.get("properties", {}),
            event_id=payload.get("event_id", ""),
        )

    def get_consumer_properties(self, config: KafkaSourceConfig) -> dict[str, Any]:
        """
        Convert a KafkaSourceConfig to a flat properties dict.

        Returns the configuration in a format compatible with Kafka client
        libraries and Flink's KafkaSource builder.

        Args:
            config: The source configuration to flatten.

        Returns:
            A dict of Kafka consumer properties.
        """
        props = {
            "bootstrap.servers": config.bootstrap_servers,
            "group.id": config.group_id,
            "security.protocol": config.security_protocol,
            "sasl.mechanism": config.sasl_mechanism,
            "auto.offset.reset": config.auto_offset_reset,
            "enable.auto.commit": str(config.enable_auto_commit).lower(),
            "max.poll.records": str(config.max_poll_records),
            "fetch.max.wait.ms": str(config.fetch_max_wait_ms),
            "session.timeout.ms": str(config.session_timeout_ms),
        }
        props.update(config.extra_properties)
        return props

    def get_producer_properties(self, config: KafkaSinkConfig) -> dict[str, Any]:
        """
        Convert a KafkaSinkConfig to a flat properties dict.

        Returns the configuration in a format compatible with Kafka client
        libraries and Flink's KafkaSink builder.

        Args:
            config: The sink configuration to flatten.

        Returns:
            A dict of Kafka producer properties.
        """
        props = {
            "bootstrap.servers": config.bootstrap_servers,
            "security.protocol": config.security_protocol,
            "sasl.mechanism": config.sasl_mechanism,
            "acks": config.acks,
            "retries": str(config.retries),
            "batch.size": str(config.batch_size),
            "linger.ms": str(config.linger_ms),
            "compression.type": config.compression_type,
            "enable.idempotence": str(config.idempotence).lower(),
        }
        props.update(config.extra_properties)
        return props
