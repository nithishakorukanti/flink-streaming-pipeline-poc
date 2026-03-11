"""
Event-time watermark generation and late-event detection.

Implements Flink's bounded-out-of-orderness watermark strategy, which
tracks the maximum observed event timestamp and emits watermarks that
trail behind by a configurable tolerance. Events arriving after the
watermark are classified as late.
"""

from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Optional


@dataclass
class WatermarkState:
    """Tracks the internal state of the watermark generator."""

    max_timestamp: Optional[datetime] = None
    current_watermark: Optional[datetime] = None
    events_seen: int = 0
    late_events_seen: int = 0
    on_time_events_seen: int = 0


class WatermarkGenerator:
    """
    Generates watermarks using a bounded-out-of-orderness strategy.

    The watermark is always set to:
        max_observed_timestamp - max_out_of_orderness

    Any event with a timestamp at or before the current watermark is
    considered late. This mirrors Flink's
    `WatermarkStrategy.forBoundedOutOfOrderness(Duration)`.
    """

    def __init__(self, max_out_of_orderness_ms: int = 5000):
        """
        Args:
            max_out_of_orderness_ms: Maximum expected delay (in milliseconds)
                between an event's timestamp and the time it is processed.
                Larger values tolerate more disorder but increase latency.
        """
        self.max_out_of_orderness_ms = max_out_of_orderness_ms
        self._max_out_of_orderness = timedelta(milliseconds=max_out_of_orderness_ms)
        self._state = WatermarkState()

    def generate_watermark(self, event_timestamp: datetime) -> datetime:
        """
        Update the watermark based on a newly observed event timestamp.

        If the incoming timestamp advances the maximum, the watermark moves
        forward accordingly. Otherwise, the watermark stays unchanged.

        Args:
            event_timestamp: The event-time timestamp of the incoming event.

        Returns:
            The (possibly updated) current watermark.
        """
        self._state.events_seen += 1

        self.update_max_timestamp(event_timestamp)

        new_watermark = self._state.max_timestamp - self._max_out_of_orderness

        if (
            self._state.current_watermark is None
            or new_watermark > self._state.current_watermark
        ):
            self._state.current_watermark = new_watermark

        # Track on-time vs late
        if self.is_late_event(event_timestamp):
            self._state.late_events_seen += 1
        else:
            self._state.on_time_events_seen += 1

        return self._state.current_watermark

    def is_late_event(self, event_timestamp: datetime) -> bool:
        """
        Determine whether an event is late relative to the current watermark.

        An event is late if its timestamp is strictly before the current
        watermark position.

        Args:
            event_timestamp: The event-time timestamp to check.

        Returns:
            True if the event is late, False if on-time or if no watermark
            has been established yet.
        """
        if self._state.current_watermark is None:
            return False
        return event_timestamp < self._state.current_watermark

    def get_current_watermark(self) -> Optional[datetime]:
        """
        Return the current watermark position.

        Returns:
            The current watermark datetime, or None if no events have been
            processed yet.
        """
        return self._state.current_watermark

    def update_max_timestamp(self, event_timestamp: datetime) -> None:
        """
        Update the maximum observed timestamp if the new one is greater.

        Args:
            event_timestamp: The event-time timestamp to compare.
        """
        if (
            self._state.max_timestamp is None
            or event_timestamp > self._state.max_timestamp
        ):
            self._state.max_timestamp = event_timestamp

    def get_progress(self) -> dict:
        """
        Return a summary of watermark progress for monitoring.

        Useful for observability dashboards and backpressure detection.

        Returns:
            A dict containing watermark position, event counts, and the
            late-event ratio.
        """
        total = self._state.events_seen
        late_ratio = (
            self._state.late_events_seen / total if total > 0 else 0.0
        )

        return {
            "max_timestamp": (
                self._state.max_timestamp.isoformat()
                if self._state.max_timestamp
                else None
            ),
            "current_watermark": (
                self._state.current_watermark.isoformat()
                if self._state.current_watermark
                else None
            ),
            "events_seen": self._state.events_seen,
            "on_time_events": self._state.on_time_events_seen,
            "late_events": self._state.late_events_seen,
            "late_event_ratio": round(late_ratio, 4),
            "max_out_of_orderness_ms": self.max_out_of_orderness_ms,
        }
