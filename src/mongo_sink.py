"""
MongoDB Atlas output connector with batch writes and retry logic.

Provides a production-style sink for writing aggregated window results
to MongoDB for online-serving use cases. Supports batch upserts,
configurable retry policies, and connection pool simulation.
"""

import time
import logging
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Optional

logger = logging.getLogger(__name__)


@dataclass
class MongoSinkConfig:
    """Configuration for the MongoDB Atlas sink connector."""

    connection_string: str
    database: str
    collection: str
    batch_size: int = 100
    max_retries: int = 3
    retry_delay_seconds: float = 1.0
    write_timeout_seconds: float = 30.0
    max_pool_size: int = 10


@dataclass
class WriteResult:
    """Result metadata for a batch write or upsert operation."""

    success: bool
    records_written: int
    records_failed: int
    retry_count: int
    duration_ms: float
    errors: list[str] = field(default_factory=list)


class MongoSink:
    """
    Batched MongoDB sink with retry logic for real-time serving.

    Accumulates records in an internal buffer and flushes them in batches
    to MongoDB when the buffer reaches the configured batch size or when
    flush() is called explicitly. Supports upsert semantics for
    idempotent writes (important for exactly-once processing with Flink
    checkpoints).
    """

    def __init__(self, config: MongoSinkConfig):
        self.config = config
        self._buffer: list[dict[str, Any]] = []
        self._total_written: int = 0
        self._total_failed: int = 0
        self._total_retries: int = 0
        self._is_open: bool = True
        self._write_history: list[WriteResult] = []

        # Simulated connection pool tracking
        self._pool_size: int = 0
        self._max_pool_size: int = config.max_pool_size

        logger.info(
            "MongoSink initialised: db=%s collection=%s batch_size=%d",
            config.database,
            config.collection,
            config.batch_size,
        )

    def write_batch(
        self,
        records: list[dict[str, Any]],
        simulate_failure: bool = False,
    ) -> WriteResult:
        """
        Write a batch of records to MongoDB with retry logic.

        Attempts the write up to max_retries times. On each retry, waits
        for retry_delay_seconds before retrying. In simulation mode,
        no actual MongoDB connection is made.

        Args:
            records: List of document dicts to insert.
            simulate_failure: If True, simulates a transient write failure
                             on the first attempt (for testing retry logic).

        Returns:
            A WriteResult with success/failure counts and timing.

        Raises:
            RuntimeError: If the sink has been closed.
        """
        if not self._is_open:
            raise RuntimeError("Cannot write to a closed MongoSink")

        start_time = time.time()
        attempt = 0
        last_error = ""

        while attempt <= self.config.max_retries:
            try:
                if simulate_failure and attempt == 0:
                    raise ConnectionError("Simulated transient MongoDB write failure")

                # Simulated write operation
                written = len(records)
                self._total_written += written

                duration_ms = (time.time() - start_time) * 1000
                result = WriteResult(
                    success=True,
                    records_written=written,
                    records_failed=0,
                    retry_count=attempt,
                    duration_ms=round(duration_ms, 2),
                )
                self._write_history.append(result)

                logger.info(
                    "Batch write succeeded: %d records in %.2fms (retries=%d)",
                    written,
                    duration_ms,
                    attempt,
                )
                return result

            except (ConnectionError, TimeoutError) as e:
                last_error = str(e)
                attempt += 1
                self._total_retries += 1

                if attempt <= self.config.max_retries:
                    logger.warning(
                        "Write attempt %d failed: %s. Retrying in %.1fs...",
                        attempt,
                        last_error,
                        self.config.retry_delay_seconds,
                    )
                    time.sleep(self.config.retry_delay_seconds)

        # All retries exhausted
        failed_count = len(records)
        self._total_failed += failed_count
        duration_ms = (time.time() - start_time) * 1000

        result = WriteResult(
            success=False,
            records_written=0,
            records_failed=failed_count,
            retry_count=attempt - 1,
            duration_ms=round(duration_ms, 2),
            errors=[last_error],
        )
        self._write_history.append(result)

        logger.error(
            "Batch write failed after %d retries: %s", self.config.max_retries, last_error
        )
        return result

    def upsert_record(
        self,
        record: dict[str, Any],
        key_field: str = "user_id",
    ) -> WriteResult:
        """
        Upsert a single record (insert or update based on key).

        Buffers the record internally. When the buffer reaches batch_size,
        flushes automatically. Call flush() to force a write of remaining
        buffered records.

        Args:
            record: The document dict to upsert.
            key_field: The field to use as the upsert key.

        Returns:
            A WriteResult if a batch flush was triggered, or a zero-count
            result if the record was only buffered.
        """
        if not self._is_open:
            raise RuntimeError("Cannot upsert to a closed MongoSink")

        # Tag with upsert metadata
        record["_upsert_key"] = key_field
        record["_upsert_at"] = datetime.utcnow().isoformat()
        self._buffer.append(record)

        # Auto-flush when buffer is full
        if len(self._buffer) >= self.config.batch_size:
            return self.flush()

        return WriteResult(
            success=True,
            records_written=0,
            records_failed=0,
            retry_count=0,
            duration_ms=0.0,
        )

    def flush(self) -> WriteResult:
        """
        Flush the internal buffer to MongoDB.

        Writes all buffered records as a single batch. After flushing, the
        buffer is cleared regardless of write success or failure.

        Returns:
            A WriteResult for the batch write operation.
        """
        if not self._buffer:
            return WriteResult(
                success=True,
                records_written=0,
                records_failed=0,
                retry_count=0,
                duration_ms=0.0,
            )

        records = list(self._buffer)
        self._buffer.clear()
        return self.write_batch(records)

    def close(self) -> None:
        """
        Close the sink, flushing any remaining buffered records.

        After closing, further writes will raise RuntimeError.
        """
        if self._is_open:
            if self._buffer:
                self.flush()
            self._is_open = False
            self._pool_size = 0
            logger.info(
                "MongoSink closed. Total written=%d, failed=%d, retries=%d",
                self._total_written,
                self._total_failed,
                self._total_retries,
            )

    def get_stats(self) -> dict[str, Any]:
        """Return operational statistics for monitoring."""
        return {
            "is_open": self._is_open,
            "buffer_size": len(self._buffer),
            "total_written": self._total_written,
            "total_failed": self._total_failed,
            "total_retries": self._total_retries,
            "write_history_count": len(self._write_history),
        }
