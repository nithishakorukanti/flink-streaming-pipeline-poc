"""
Metrics collection, structured logging, and alerting for production observability.

Tracks key pipeline health indicators: throughput, latency percentiles,
late-event ratio, checkpoint duration, and backpressure. Provides structured
JSON logging and configurable alert thresholds.
"""

import json
import logging
import time
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Optional


@dataclass
class AlertThresholds:
    """Configurable thresholds that trigger alerts when exceeded."""

    late_event_ratio: float = 0.05
    processing_latency_p99_ms: float = 500.0
    backpressure_ratio: float = 0.3


@dataclass
class Alert:
    """Represents a triggered alert."""

    metric_name: str
    current_value: float
    threshold: float
    severity: str  # "warning" or "critical"
    timestamp: datetime = field(default_factory=datetime.utcnow)
    message: str = ""


class MetricsCollector:
    """
    Collects and aggregates pipeline metrics for observability dashboards.

    Tracks:
    - events_processed: total event throughput counter
    - events_late: count of late-arriving events
    - processing_latency: per-event processing time in milliseconds
    - checkpoint_duration: time taken to complete each checkpoint
    - backpressure_ratio: fraction of time the pipeline is backpressured

    Provides structured JSON log output and alert threshold evaluation.
    """

    def __init__(
        self,
        thresholds: Optional[AlertThresholds] = None,
        log_level: str = "INFO",
    ):
        self.thresholds = thresholds or AlertThresholds()
        self._events_processed: int = 0
        self._events_late: int = 0
        self._latencies_ms: list[float] = []
        self._checkpoint_durations_ms: list[float] = []
        self._backpressure_samples: list[float] = []
        self._alerts: list[Alert] = []
        self._start_time: datetime = datetime.utcnow()

        # Set up structured JSON logger
        self._logger = logging.getLogger("flink_pipeline.metrics")
        self._logger.setLevel(getattr(logging, log_level.upper(), logging.INFO))

    def record_event_processed(self, latency_ms: Optional[float] = None) -> None:
        """
        Record that an event was successfully processed.

        Args:
            latency_ms: Optional processing latency in milliseconds.
        """
        self._events_processed += 1
        if latency_ms is not None:
            self._latencies_ms.append(latency_ms)

    def record_late_event(self) -> None:
        """Record that a late event was detected."""
        self._events_late += 1

    def record_latency(self, latency_ms: float) -> None:
        """
        Record a processing latency sample.

        Args:
            latency_ms: The processing time in milliseconds.
        """
        self._latencies_ms.append(latency_ms)

    def record_checkpoint_duration(self, duration_ms: float) -> None:
        """
        Record the duration of a checkpoint operation.

        Args:
            duration_ms: Time taken to complete the checkpoint in milliseconds.
        """
        self._checkpoint_durations_ms.append(duration_ms)

    def record_backpressure(self, ratio: float) -> None:
        """
        Record a backpressure sample.

        Args:
            ratio: Backpressure ratio between 0.0 (no pressure) and 1.0 (fully blocked).
        """
        self._backpressure_samples.append(max(0.0, min(1.0, ratio)))

    def get_metrics_summary(self) -> dict[str, Any]:
        """
        Compute a full metrics summary for dashboard consumption.

        Calculates percentile latencies (p50, p95, p99), average checkpoint
        duration, late-event ratio, and mean backpressure.

        Returns:
            A dict with all computed metric values.
        """
        latency_stats = self._compute_latency_percentiles()
        late_ratio = (
            self._events_late / self._events_processed
            if self._events_processed > 0
            else 0.0
        )
        avg_checkpoint = (
            sum(self._checkpoint_durations_ms) / len(self._checkpoint_durations_ms)
            if self._checkpoint_durations_ms
            else 0.0
        )
        avg_backpressure = (
            sum(self._backpressure_samples) / len(self._backpressure_samples)
            if self._backpressure_samples
            else 0.0
        )

        return {
            "events_processed": self._events_processed,
            "events_late": self._events_late,
            "late_event_ratio": round(late_ratio, 4),
            "latency_p50_ms": latency_stats.get("p50", 0.0),
            "latency_p95_ms": latency_stats.get("p95", 0.0),
            "latency_p99_ms": latency_stats.get("p99", 0.0),
            "avg_checkpoint_duration_ms": round(avg_checkpoint, 2),
            "avg_backpressure_ratio": round(avg_backpressure, 4),
            "total_checkpoints": len(self._checkpoint_durations_ms),
            "alert_count": len(self._alerts),
            "uptime_seconds": (datetime.utcnow() - self._start_time).total_seconds(),
        }

    def check_alerts(self) -> list[Alert]:
        """
        Evaluate all configured alert thresholds against current metrics.

        Returns:
            A list of newly triggered Alert objects. Also appends them to
            the internal alert history.
        """
        new_alerts: list[Alert] = []
        summary = self.get_metrics_summary()

        # Late event ratio alert
        if summary["late_event_ratio"] > self.thresholds.late_event_ratio:
            alert = Alert(
                metric_name="late_event_ratio",
                current_value=summary["late_event_ratio"],
                threshold=self.thresholds.late_event_ratio,
                severity="warning",
                message=(
                    f"Late event ratio {summary['late_event_ratio']:.4f} "
                    f"exceeds threshold {self.thresholds.late_event_ratio}"
                ),
            )
            new_alerts.append(alert)

        # Processing latency P99 alert
        if summary["latency_p99_ms"] > self.thresholds.processing_latency_p99_ms:
            alert = Alert(
                metric_name="processing_latency_p99",
                current_value=summary["latency_p99_ms"],
                threshold=self.thresholds.processing_latency_p99_ms,
                severity="critical",
                message=(
                    f"P99 latency {summary['latency_p99_ms']:.2f}ms "
                    f"exceeds threshold {self.thresholds.processing_latency_p99_ms}ms"
                ),
            )
            new_alerts.append(alert)

        # Backpressure ratio alert
        if summary["avg_backpressure_ratio"] > self.thresholds.backpressure_ratio:
            alert = Alert(
                metric_name="backpressure_ratio",
                current_value=summary["avg_backpressure_ratio"],
                threshold=self.thresholds.backpressure_ratio,
                severity="critical",
                message=(
                    f"Backpressure ratio {summary['avg_backpressure_ratio']:.4f} "
                    f"exceeds threshold {self.thresholds.backpressure_ratio}"
                ),
            )
            new_alerts.append(alert)

        self._alerts.extend(new_alerts)
        return new_alerts

    def get_structured_log(self) -> str:
        """
        Produce a structured JSON log line for the current metrics state.

        Suitable for ingestion by log aggregation systems (ELK, CloudWatch,
        Datadog).

        Returns:
            A JSON-formatted string with all current metrics.
        """
        summary = self.get_metrics_summary()
        log_entry = {
            "timestamp": datetime.utcnow().isoformat(),
            "level": "INFO",
            "logger": "flink_pipeline.metrics",
            "pipeline": "user-interaction-processor",
            "metrics": summary,
        }
        return json.dumps(log_entry, default=str)

    def get_alert_history(self) -> list[Alert]:
        """Return the full history of triggered alerts."""
        return list(self._alerts)

    def reset(self) -> None:
        """Reset all metrics counters (useful for testing)."""
        self._events_processed = 0
        self._events_late = 0
        self._latencies_ms.clear()
        self._checkpoint_durations_ms.clear()
        self._backpressure_samples.clear()
        self._alerts.clear()
        self._start_time = datetime.utcnow()

    # ---- internal helpers ----

    def _compute_latency_percentiles(self) -> dict[str, float]:
        """Compute p50, p95, and p99 latency from recorded samples."""
        if not self._latencies_ms:
            return {"p50": 0.0, "p95": 0.0, "p99": 0.0}

        sorted_latencies = sorted(self._latencies_ms)
        n = len(sorted_latencies)

        def percentile(p: float) -> float:
            index = int(p / 100.0 * (n - 1))
            return round(sorted_latencies[index], 2)

        return {
            "p50": percentile(50),
            "p95": percentile(95),
            "p99": percentile(99),
        }
