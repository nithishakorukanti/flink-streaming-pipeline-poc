"""
Tests for the WatermarkGenerator — watermark progression and late event detection.
"""

import pytest
from datetime import datetime, timedelta

from src.watermark_handler import WatermarkGenerator


@pytest.fixture
def generator():
    """Create a WatermarkGenerator with 5-second out-of-orderness tolerance."""
    return WatermarkGenerator(max_out_of_orderness_ms=5000)


@pytest.fixture
def base_time():
    return datetime(2026, 3, 10, 12, 0, 0)


class TestWatermarkGeneration:
    """Test watermark progression mechanics."""

    def test_first_event_sets_watermark(self, generator, base_time):
        """The first event should establish the initial watermark."""
        watermark = generator.generate_watermark(base_time)

        assert watermark is not None
        expected = base_time - timedelta(milliseconds=5000)
        assert watermark == expected

    def test_watermark_advances_with_newer_events(self, generator, base_time):
        """Watermark should advance as newer events arrive."""
        generator.generate_watermark(base_time)
        wm1 = generator.get_current_watermark()

        later = base_time + timedelta(seconds=10)
        generator.generate_watermark(later)
        wm2 = generator.get_current_watermark()

        assert wm2 > wm1

    def test_watermark_does_not_regress(self, generator, base_time):
        """Watermark should never go backwards when older events arrive."""
        generator.generate_watermark(base_time + timedelta(seconds=30))
        wm_after_newer = generator.get_current_watermark()

        generator.generate_watermark(base_time)  # older event
        wm_after_older = generator.get_current_watermark()

        assert wm_after_older == wm_after_newer

    def test_watermark_trails_by_out_of_orderness(self, generator, base_time):
        """Watermark should always be exactly max_out_of_orderness behind the max timestamp."""
        ts = base_time + timedelta(seconds=60)
        generator.generate_watermark(ts)

        expected_wm = ts - timedelta(milliseconds=5000)
        assert generator.get_current_watermark() == expected_wm


class TestLateEventDetection:
    """Test late event classification."""

    def test_event_before_watermark_is_late(self, generator, base_time):
        """An event with a timestamp before the current watermark is late."""
        # Advance watermark by processing a future event
        generator.generate_watermark(base_time + timedelta(seconds=30))

        # Watermark is now at base_time + 30s - 5s = base_time + 25s
        old_event_ts = base_time  # well before watermark
        assert generator.is_late_event(old_event_ts) is True

    def test_event_after_watermark_is_on_time(self, generator, base_time):
        """An event with a timestamp after the current watermark is on-time."""
        generator.generate_watermark(base_time)

        future_ts = base_time + timedelta(seconds=10)
        assert generator.is_late_event(future_ts) is False

    def test_no_watermark_means_not_late(self, generator, base_time):
        """Before any events are processed, nothing should be considered late."""
        assert generator.is_late_event(base_time) is False

    def test_event_exactly_at_watermark_is_not_late(self, generator, base_time):
        """An event exactly at the watermark boundary should not be late (strict <)."""
        generator.generate_watermark(base_time)
        wm = generator.get_current_watermark()

        # Event at exactly the watermark is not strictly before it
        assert generator.is_late_event(wm) is False


class TestWatermarkProgress:
    """Test progress reporting for observability."""

    def test_progress_with_no_events(self, generator):
        """Progress should report zeros when no events have been processed."""
        progress = generator.get_progress()

        assert progress["events_seen"] == 0
        assert progress["late_events"] == 0
        assert progress["late_event_ratio"] == 0.0
        assert progress["max_timestamp"] is None

    def test_progress_counts_late_and_on_time(self, generator, base_time):
        """Progress should accurately count late vs on-time events."""
        # Process 3 on-time events that advance the watermark
        for i in range(3):
            generator.generate_watermark(base_time + timedelta(seconds=i * 20))

        # Process 1 late event (well behind the watermark)
        generator.generate_watermark(base_time - timedelta(seconds=60))

        progress = generator.get_progress()
        assert progress["events_seen"] == 4
        assert progress["on_time_events"] == 3
        assert progress["late_events"] == 1
        assert progress["late_event_ratio"] == 0.25

    def test_progress_reports_max_out_of_orderness(self, generator):
        """Progress should include the configured max_out_of_orderness."""
        progress = generator.get_progress()
        assert progress["max_out_of_orderness_ms"] == 5000


class TestMaxTimestampUpdate:
    """Test the max timestamp tracking."""

    def test_update_max_timestamp_with_newer(self, generator, base_time):
        """A newer timestamp should update the max."""
        generator.update_max_timestamp(base_time)
        generator.update_max_timestamp(base_time + timedelta(seconds=10))

        assert generator._state.max_timestamp == base_time + timedelta(seconds=10)

    def test_update_max_timestamp_with_older_no_change(self, generator, base_time):
        """An older timestamp should not change the max."""
        later = base_time + timedelta(seconds=10)
        generator.update_max_timestamp(later)
        generator.update_max_timestamp(base_time)

        assert generator._state.max_timestamp == later
