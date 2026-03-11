"""
Tests for the MongoSink — batch writes, upserts, retries, and lifecycle.
"""

import pytest

from src.mongo_sink import MongoSink, MongoSinkConfig, WriteResult


@pytest.fixture
def config():
    """Create a MongoSinkConfig for testing."""
    return MongoSinkConfig(
        connection_string="mongodb+srv://cluster0.example.mongodb.net",
        database="user_analytics",
        collection="activity_summaries",
        batch_size=3,
        max_retries=2,
        retry_delay_seconds=0.01,  # fast retries for tests
    )


@pytest.fixture
def sink(config):
    """Create an open MongoSink."""
    return MongoSink(config)


class TestBatchWrites:
    """Test batch write operations."""

    def test_successful_batch_write(self, sink):
        """A normal batch write should succeed and report correct counts."""
        records = [{"user_id": "u1", "clicks": 10}, {"user_id": "u2", "clicks": 5}]
        result = sink.write_batch(records)

        assert result.success is True
        assert result.records_written == 2
        assert result.records_failed == 0
        assert result.retry_count == 0

    def test_batch_write_with_retry(self, sink):
        """A transient failure should be retried and eventually succeed."""
        records = [{"user_id": "u1", "clicks": 10}]
        result = sink.write_batch(records, simulate_failure=True)

        assert result.success is True
        assert result.records_written == 1
        assert result.retry_count == 1  # failed once, then succeeded

    def test_batch_write_exhausts_retries(self, config):
        """When all retries are exhausted, write should report failure."""
        config.max_retries = 0  # no retries allowed
        sink = MongoSink(config)

        records = [{"user_id": "u1"}]
        result = sink.write_batch(records, simulate_failure=True)

        assert result.success is False
        assert result.records_failed == 1
        assert len(result.errors) > 0

    def test_write_to_closed_sink_raises(self, sink):
        """Writing to a closed sink should raise RuntimeError."""
        sink.close()
        with pytest.raises(RuntimeError, match="closed"):
            sink.write_batch([{"user_id": "u1"}])


class TestUpsertAndBuffer:
    """Test upsert buffering and auto-flush."""

    def test_upsert_buffers_until_batch_size(self, sink):
        """Records should be buffered until batch_size is reached."""
        # batch_size is 3; first two should just buffer
        r1 = sink.upsert_record({"user_id": "u1", "clicks": 1})
        r2 = sink.upsert_record({"user_id": "u2", "clicks": 2})

        assert r1.records_written == 0
        assert r2.records_written == 0

        stats = sink.get_stats()
        assert stats["buffer_size"] == 2
        assert stats["total_written"] == 0

    def test_upsert_auto_flushes_at_batch_size(self, sink):
        """When buffer reaches batch_size, it should auto-flush."""
        sink.upsert_record({"user_id": "u1", "clicks": 1})
        sink.upsert_record({"user_id": "u2", "clicks": 2})
        result = sink.upsert_record({"user_id": "u3", "clicks": 3})

        assert result.records_written == 3
        assert sink.get_stats()["buffer_size"] == 0
        assert sink.get_stats()["total_written"] == 3

    def test_upsert_adds_metadata_fields(self, sink):
        """Upserted records should have _upsert_key and _upsert_at metadata."""
        sink.upsert_record({"user_id": "u1", "clicks": 1}, key_field="user_id")

        # Inspect the buffered record
        assert len(sink._buffer) == 1
        assert sink._buffer[0]["_upsert_key"] == "user_id"
        assert "_upsert_at" in sink._buffer[0]


class TestFlushAndClose:
    """Test explicit flush and sink lifecycle."""

    def test_flush_empty_buffer(self, sink):
        """Flushing an empty buffer should return a no-op result."""
        result = sink.flush()
        assert result.success is True
        assert result.records_written == 0

    def test_flush_partial_buffer(self, sink):
        """Flushing a partially filled buffer should write all buffered records."""
        sink.upsert_record({"user_id": "u1"})
        sink.upsert_record({"user_id": "u2"})

        result = sink.flush()
        assert result.success is True
        assert result.records_written == 2
        assert sink.get_stats()["buffer_size"] == 0

    def test_close_flushes_remaining(self, sink):
        """Closing the sink should flush any remaining buffered records."""
        sink.upsert_record({"user_id": "u1"})
        sink.close()

        assert sink.get_stats()["total_written"] == 1
        assert sink.get_stats()["is_open"] is False

    def test_close_idempotent(self, sink):
        """Closing an already-closed sink should be a no-op."""
        sink.close()
        sink.close()  # should not raise
        assert sink.get_stats()["is_open"] is False


class TestMongoStats:
    """Test operational statistics tracking."""

    def test_stats_after_operations(self, sink):
        """Stats should accurately reflect write/retry/failure history."""
        sink.write_batch([{"a": 1}, {"b": 2}])
        sink.write_batch([{"c": 3}], simulate_failure=True)

        stats = sink.get_stats()
        assert stats["total_written"] == 3
        assert stats["total_retries"] == 1
        assert stats["write_history_count"] == 2
