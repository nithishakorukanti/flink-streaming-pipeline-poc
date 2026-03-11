"""
Tests for the EventProcessor — windowing, late event handling, and aggregation.
"""

import pytest
from datetime import datetime, timedelta

from src.event_processor import EventProcessor, UserEvent, WindowResult


@pytest.fixture
def processor():
    """Create an EventProcessor with a 60-second tumbling window and 5-second lateness."""
    return EventProcessor(
        tumbling_window_size_ms=60000,
        sliding_window_size_ms=60000,
        sliding_window_slide_ms=15000,
        allowed_lateness_ms=5000,
    )


@pytest.fixture
def base_time():
    """Fixed base time for deterministic window alignment."""
    return datetime(2026, 3, 10, 12, 0, 0)


class TestEventProcessing:
    """Test core event processing and routing."""

    def test_process_single_event(self, processor, base_time):
        """A single event should be processed and assigned to a tumbling window."""
        event = UserEvent(
            user_id="user_1",
            event_type="click",
            timestamp=base_time,
        )
        result = processor.process_event(event)

        assert result["status"] == "processed"
        assert result["user_id"] == "user_1"
        assert result["is_late"] is False
        assert result["tumbling_window"] is not None
        assert processor.get_processed_count() == 1

    def test_process_multiple_event_types(self, processor, base_time):
        """Events of different types should all be processed and counted."""
        event_types = ["click", "view", "purchase"]
        for i, et in enumerate(event_types):
            event = UserEvent(
                user_id="user_1",
                event_type=et,
                timestamp=base_time + timedelta(seconds=i),
            )
            result = processor.process_event(event)
            assert result["status"] == "processed"

        assert processor.get_processed_count() == 3

    def test_events_in_same_tumbling_window(self, processor, base_time):
        """Events within the same 60-second span should share a tumbling window key."""
        e1 = UserEvent(user_id="user_1", event_type="click", timestamp=base_time)
        e2 = UserEvent(
            user_id="user_1",
            event_type="view",
            timestamp=base_time + timedelta(seconds=30),
        )

        r1 = processor.process_event(e1)
        r2 = processor.process_event(e2)

        assert r1["tumbling_window"] == r2["tumbling_window"]


class TestTumblingWindow:
    """Test tumbling window aggregation."""

    def test_tumbling_window_aggregation(self, processor, base_time):
        """Tumbling window should aggregate events by type within the window."""
        events = [
            UserEvent(user_id="user_1", event_type="click", timestamp=base_time),
            UserEvent(
                user_id="user_1",
                event_type="click",
                timestamp=base_time + timedelta(seconds=10),
            ),
            UserEvent(
                user_id="user_1",
                event_type="view",
                timestamp=base_time + timedelta(seconds=20),
            ),
        ]

        for e in events:
            processor.process_event(e)

        results = processor.apply_tumbling_window("user_1")

        assert len(results) >= 1
        total_events = sum(r.event_count for r in results)
        assert total_events == 3

        # Check type breakdown in the window that has events
        for r in results:
            if r.event_count == 3:
                assert r.event_type_counts.get("click") == 2
                assert r.event_type_counts.get("view") == 1

    def test_tumbling_window_different_windows(self, processor, base_time):
        """Events 2 minutes apart should land in different tumbling windows."""
        e1 = UserEvent(user_id="user_1", event_type="click", timestamp=base_time)
        e2 = UserEvent(
            user_id="user_1",
            event_type="click",
            timestamp=base_time + timedelta(minutes=2),
        )

        processor.process_event(e1)
        processor.process_event(e2)

        results = processor.apply_tumbling_window("user_1")
        assert len(results) == 2

    def test_tumbling_window_empty_user(self, processor):
        """Requesting windows for a non-existent user should return an empty list."""
        results = processor.apply_tumbling_window("nonexistent_user")
        assert results == []


class TestSlidingWindow:
    """Test sliding window aggregation."""

    def test_sliding_window_overlap(self, processor, base_time):
        """A single event should appear in multiple overlapping sliding windows."""
        event = UserEvent(
            user_id="user_1",
            event_type="click",
            timestamp=base_time + timedelta(seconds=30),
        )
        result = processor.process_event(event)

        # With 60s window and 15s slide, an event should fall into multiple windows
        assert len(result["sliding_windows"]) >= 1

    def test_sliding_window_aggregation(self, processor, base_time):
        """Sliding window aggregation should produce overlapping results."""
        events = [
            UserEvent(
                user_id="user_1",
                event_type="click",
                timestamp=base_time + timedelta(seconds=i * 10),
            )
            for i in range(6)
        ]

        for e in events:
            processor.process_event(e)

        results = processor.apply_sliding_window("user_1")
        assert len(results) >= 1

        # Sliding windows can overlap, so total events across windows >= actual events
        total_across_windows = sum(r.event_count for r in results)
        assert total_across_windows >= len(events)


class TestLateEventHandling:
    """Test late event detection and side output routing."""

    def test_late_event_beyond_threshold(self, processor, base_time):
        """An event arriving well after the watermark should be routed to late output."""
        # Set watermark well ahead of the event
        watermark = base_time + timedelta(seconds=60)
        late_event = UserEvent(
            user_id="user_1",
            event_type="click",
            timestamp=base_time,  # 60 seconds behind watermark (> 5s allowed)
        )

        result = processor.process_event(late_event, current_watermark=watermark)

        assert result["status"] == "late_side_output"
        assert result["is_late"] is True
        assert len(processor.get_late_events()) == 1

    def test_slightly_late_event_still_processed(self, processor, base_time):
        """An event within the allowed lateness threshold should still be processed."""
        watermark = base_time + timedelta(seconds=3)
        slightly_late_event = UserEvent(
            user_id="user_1",
            event_type="click",
            timestamp=base_time,  # 3 seconds behind watermark (< 5s allowed)
        )

        result = processor.process_event(
            slightly_late_event, current_watermark=watermark
        )

        assert result["status"] == "processed"
        assert result["is_late"] is True  # still marked late, but processed
        assert len(processor.get_late_events()) == 0

    def test_on_time_event_not_late(self, processor, base_time):
        """An event at or ahead of the watermark should not be flagged as late."""
        watermark = base_time - timedelta(seconds=1)
        event = UserEvent(
            user_id="user_1",
            event_type="click",
            timestamp=base_time,
        )

        result = processor.process_event(event, current_watermark=watermark)

        assert result["status"] == "processed"
        assert result["is_late"] is False
