"""
Core event processing logic with tumbling and sliding window aggregations.

Simulates Apache Flink's windowing semantics for real-time user interaction
event processing. Handles late data, out-of-order events, and produces
aggregated activity summaries per time window.
"""

from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any, Optional
from collections import defaultdict


@dataclass
class UserEvent:
    """Represents a user interaction event (click, view, purchase)."""

    user_id: str
    event_type: str  # "click", "view", "purchase"
    timestamp: datetime
    properties: dict = field(default_factory=dict)
    event_id: str = ""

    def __post_init__(self):
        if not self.event_id:
            ts_str = self.timestamp.strftime("%Y%m%d%H%M%S%f")
            self.event_id = f"{self.user_id}_{self.event_type}_{ts_str}"


@dataclass
class WindowResult:
    """Aggregated output for a time window."""

    window_start: datetime
    window_end: datetime
    user_id: str
    event_count: int
    event_type_counts: dict
    first_event: datetime
    last_event: datetime
    is_late_window: bool = False


class EventProcessor:
    """
    Processes user interaction events using Flink-style windowing semantics.

    Supports tumbling windows (non-overlapping, fixed-size) and sliding windows
    (overlapping, with configurable slide interval). Handles late-arriving data
    by routing it through a side output for separate processing.
    """

    def __init__(
        self,
        tumbling_window_size_ms: int = 60000,
        sliding_window_size_ms: int = 60000,
        sliding_window_slide_ms: int = 15000,
        allowed_lateness_ms: int = 5000,
    ):
        self.tumbling_window_size_ms = tumbling_window_size_ms
        self.sliding_window_size_ms = sliding_window_size_ms
        self.sliding_window_slide_ms = sliding_window_slide_ms
        self.allowed_lateness_ms = allowed_lateness_ms

        # Keyed state: user_id -> list of events per tumbling window
        self._tumbling_windows: dict[str, dict[str, list[UserEvent]]] = defaultdict(
            lambda: defaultdict(list)
        )
        # Keyed state: user_id -> list of events per sliding window
        self._sliding_windows: dict[str, dict[str, list[UserEvent]]] = defaultdict(
            lambda: defaultdict(list)
        )
        self._late_events: list[UserEvent] = []
        self._current_watermark: Optional[datetime] = None
        self._processed_count: int = 0

    def process_event(
        self, event: UserEvent, current_watermark: Optional[datetime] = None
    ) -> dict[str, Any]:
        """
        Process a single user interaction event.

        Routes the event to the appropriate window or marks it as late based
        on the current watermark position.

        Args:
            event: The user interaction event to process.
            current_watermark: The current watermark timestamp for lateness detection.

        Returns:
            A dict with processing result metadata including window assignment
            and lateness status.
        """
        if current_watermark:
            self._current_watermark = current_watermark

        self._processed_count += 1

        # Check if this event is late relative to the watermark
        is_late = False
        if self._current_watermark and event.timestamp < self._current_watermark:
            is_late = True
            lateness_ms = (
                self._current_watermark - event.timestamp
            ).total_seconds() * 1000
            if lateness_ms > self.allowed_lateness_ms:
                return self.handle_late_event(event)

        # Assign to tumbling window
        tumbling_key = self._get_tumbling_window_key(event.timestamp)
        self._tumbling_windows[event.user_id][tumbling_key].append(event)

        # Assign to all applicable sliding windows
        sliding_keys = self._get_sliding_window_keys(event.timestamp)
        for sk in sliding_keys:
            self._sliding_windows[event.user_id][sk].append(event)

        return {
            "event_id": event.event_id,
            "user_id": event.user_id,
            "tumbling_window": tumbling_key,
            "sliding_windows": sliding_keys,
            "is_late": is_late,
            "status": "processed",
        }

    def apply_tumbling_window(self, user_id: str) -> list[WindowResult]:
        """
        Apply tumbling window aggregation for a specific user.

        Tumbling windows are non-overlapping, fixed-size time intervals.
        Each event belongs to exactly one window.

        Args:
            user_id: The user to aggregate windows for.

        Returns:
            List of WindowResult objects with aggregated event data per window.
        """
        results = []

        if user_id not in self._tumbling_windows:
            return results

        for window_key, events in self._tumbling_windows[user_id].items():
            if not events:
                continue

            window_start, window_end = self._parse_window_key(window_key)
            event_type_counts: dict[str, int] = defaultdict(int)
            for e in events:
                event_type_counts[e.event_type] += 1

            timestamps = [e.timestamp for e in events]
            results.append(
                WindowResult(
                    window_start=window_start,
                    window_end=window_end,
                    user_id=user_id,
                    event_count=len(events),
                    event_type_counts=dict(event_type_counts),
                    first_event=min(timestamps),
                    last_event=max(timestamps),
                )
            )

        return sorted(results, key=lambda r: r.window_start)

    def apply_sliding_window(self, user_id: str) -> list[WindowResult]:
        """
        Apply sliding window aggregation for a specific user.

        Sliding windows overlap: each has a fixed size but slides by a smaller
        interval, so a single event may appear in multiple windows.

        Args:
            user_id: The user to aggregate windows for.

        Returns:
            List of WindowResult objects with aggregated event data per window.
        """
        results = []

        if user_id not in self._sliding_windows:
            return results

        for window_key, events in self._sliding_windows[user_id].items():
            if not events:
                continue

            window_start, window_end = self._parse_window_key(window_key)
            event_type_counts: dict[str, int] = defaultdict(int)
            for e in events:
                event_type_counts[e.event_type] += 1

            timestamps = [e.timestamp for e in events]
            results.append(
                WindowResult(
                    window_start=window_start,
                    window_end=window_end,
                    user_id=user_id,
                    event_count=len(events),
                    event_type_counts=dict(event_type_counts),
                    first_event=min(timestamps),
                    last_event=max(timestamps),
                )
            )

        return sorted(results, key=lambda r: r.window_start)

    def handle_late_event(self, event: UserEvent) -> dict[str, Any]:
        """
        Handle an event that arrives after the allowed lateness threshold.

        Late events are collected in a side output for downstream analysis
        (e.g., data quality monitoring, late-arriving corrections).

        Args:
            event: The late-arriving event.

        Returns:
            A dict indicating the event was routed to the late side output.
        """
        self._late_events.append(event)
        return {
            "event_id": event.event_id,
            "user_id": event.user_id,
            "status": "late_side_output",
            "is_late": True,
            "lateness_ms": (
                (self._current_watermark - event.timestamp).total_seconds() * 1000
                if self._current_watermark
                else 0
            ),
        }

    def get_late_events(self) -> list[UserEvent]:
        """Return all events that were routed to the late side output."""
        return list(self._late_events)

    def get_processed_count(self) -> int:
        """Return the total number of events processed."""
        return self._processed_count

    # ---- internal helpers ----

    def _get_tumbling_window_key(self, timestamp: datetime) -> str:
        """Compute the tumbling window key for a given event timestamp."""
        epoch_ms = int(timestamp.timestamp() * 1000)
        window_start_ms = (
            epoch_ms // self.tumbling_window_size_ms
        ) * self.tumbling_window_size_ms
        window_end_ms = window_start_ms + self.tumbling_window_size_ms

        start = datetime.fromtimestamp(window_start_ms / 1000)
        end = datetime.fromtimestamp(window_end_ms / 1000)
        return f"{start.isoformat()}|{end.isoformat()}"

    def _get_sliding_window_keys(self, timestamp: datetime) -> list[str]:
        """Compute all sliding window keys that contain the given timestamp."""
        epoch_ms = int(timestamp.timestamp() * 1000)
        keys = []

        # Find the earliest slide that could contain this timestamp
        first_slide_ms = (
            (epoch_ms - self.sliding_window_size_ms) // self.sliding_window_slide_ms
            + 1
        ) * self.sliding_window_slide_ms
        last_slide_ms = (
            epoch_ms // self.sliding_window_slide_ms
        ) * self.sliding_window_slide_ms

        slide_ms = first_slide_ms
        while slide_ms <= last_slide_ms:
            window_start_ms = slide_ms
            window_end_ms = slide_ms + self.sliding_window_size_ms
            if window_start_ms <= epoch_ms < window_end_ms:
                start = datetime.fromtimestamp(window_start_ms / 1000)
                end = datetime.fromtimestamp(window_end_ms / 1000)
                keys.append(f"{start.isoformat()}|{end.isoformat()}")
            slide_ms += self.sliding_window_slide_ms

        return keys

    def _parse_window_key(self, key: str) -> tuple[datetime, datetime]:
        """Parse a window key back into start and end datetimes."""
        start_str, end_str = key.split("|")
        return datetime.fromisoformat(start_str), datetime.fromisoformat(end_str)
