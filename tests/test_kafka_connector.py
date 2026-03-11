"""
Tests for the KafkaConnector — configuration creation and event serialization.
"""

import json
import pytest
from datetime import datetime

from src.kafka_connector import KafkaConnector, KafkaSourceConfig, KafkaSinkConfig
from src.event_processor import UserEvent


@pytest.fixture
def connector():
    """Create a KafkaConnector with MSK-style settings."""
    return KafkaConnector(
        bootstrap_servers="b-1.msk-cluster.amazonaws.com:9096",
        security_protocol="SASL_SSL",
    )


@pytest.fixture
def sample_event():
    """A sample UserEvent for serialization tests."""
    return UserEvent(
        user_id="user_42",
        event_type="purchase",
        timestamp=datetime(2026, 3, 10, 14, 30, 0),
        properties={"item_id": "SKU-001", "amount": 29.99},
    )


class TestSourceConfig:
    """Test Kafka consumer configuration creation."""

    def test_create_source_config_defaults(self, connector):
        """Source config should include MSK-compatible defaults."""
        config = connector.create_source_config(
            topic="user-interactions",
            group_id="flink-processor-group",
        )

        assert isinstance(config, KafkaSourceConfig)
        assert config.topic == "user-interactions"
        assert config.group_id == "flink-processor-group"
        assert config.security_protocol == "SASL_SSL"
        assert config.sasl_mechanism == "AWS_MSK_IAM"
        assert config.auto_offset_reset == "earliest"
        assert config.enable_auto_commit is False

    def test_create_source_config_custom_offset(self, connector):
        """Source config should accept custom auto_offset_reset."""
        config = connector.create_source_config(
            topic="events",
            group_id="group-1",
            auto_offset_reset="latest",
        )
        assert config.auto_offset_reset == "latest"

    def test_consumer_properties_flat_dict(self, connector):
        """Consumer properties should be a flat string-keyed dict."""
        config = connector.create_source_config(
            topic="events", group_id="group-1"
        )
        props = connector.get_consumer_properties(config)

        assert props["bootstrap.servers"] == "b-1.msk-cluster.amazonaws.com:9096"
        assert props["group.id"] == "group-1"
        assert props["security.protocol"] == "SASL_SSL"
        assert props["enable.auto.commit"] == "false"


class TestSinkConfig:
    """Test Kafka producer configuration creation."""

    def test_create_sink_config_defaults(self, connector):
        """Sink config should include idempotent producer defaults."""
        config = connector.create_sink_config(topic="processed-aggregations")

        assert isinstance(config, KafkaSinkConfig)
        assert config.topic == "processed-aggregations"
        assert config.acks == "all"
        assert config.idempotence is True
        assert config.compression_type == "snappy"

    def test_create_sink_config_custom_compression(self, connector):
        """Sink config should accept custom compression type."""
        config = connector.create_sink_config(
            topic="output", compression_type="lz4"
        )
        assert config.compression_type == "lz4"

    def test_producer_properties_flat_dict(self, connector):
        """Producer properties should be a flat string-keyed dict."""
        config = connector.create_sink_config(topic="output")
        props = connector.get_producer_properties(config)

        assert props["bootstrap.servers"] == "b-1.msk-cluster.amazonaws.com:9096"
        assert props["acks"] == "all"
        assert props["enable.idempotence"] == "true"
        assert props["compression.type"] == "snappy"


class TestEventSerialization:
    """Test event serialization and deserialization roundtrip."""

    def test_serialize_produces_valid_json(self, sample_event):
        """Serialized output should be valid JSON bytes."""
        data = KafkaConnector.serialize_event(sample_event)

        assert isinstance(data, bytes)
        payload = json.loads(data.decode("utf-8"))
        assert payload["user_id"] == "user_42"
        assert payload["event_type"] == "purchase"
        assert payload["properties"]["item_id"] == "SKU-001"

    def test_deserialize_reconstructs_event(self, sample_event):
        """Deserializing serialized data should produce an equivalent event."""
        data = KafkaConnector.serialize_event(sample_event)
        restored = KafkaConnector.deserialize_event(data)

        assert restored.user_id == sample_event.user_id
        assert restored.event_type == sample_event.event_type
        assert restored.timestamp == sample_event.timestamp
        assert restored.properties == sample_event.properties

    def test_roundtrip_preserves_all_fields(self):
        """Full roundtrip should preserve all event fields including event_id."""
        original = UserEvent(
            user_id="user_99",
            event_type="view",
            timestamp=datetime(2026, 1, 15, 9, 0, 0),
            properties={"page": "/home"},
            event_id="custom-id-123",
        )

        data = KafkaConnector.serialize_event(original)
        restored = KafkaConnector.deserialize_event(data)

        assert restored.event_id == "custom-id-123"
        assert restored.user_id == "user_99"

    def test_deserialize_invalid_json_raises(self):
        """Deserializing invalid JSON should raise an error."""
        with pytest.raises(json.JSONDecodeError):
            KafkaConnector.deserialize_event(b"not json")

    def test_deserialize_missing_fields_raises(self):
        """Deserializing JSON without required fields should raise KeyError."""
        incomplete = json.dumps({"user_id": "u1"}).encode("utf-8")
        with pytest.raises(KeyError):
            KafkaConnector.deserialize_event(incomplete)
