"""
Tests for the StateManager — keyed state, checkpointing, restore, and TTL.
"""

import pytest
from datetime import datetime, timedelta

from src.state_manager import StateManager, Checkpoint


@pytest.fixture
def state_mgr():
    """Create a StateManager with 1-hour default TTL."""
    return StateManager(default_ttl_seconds=3600)


@pytest.fixture
def base_time():
    return datetime(2026, 3, 10, 12, 0, 0)


class TestStateUpdates:
    """Test keyed state creation and updates."""

    def test_create_new_state(self, state_mgr, base_time):
        """Creating a new key should store the value and return a StateEntry."""
        entry = state_mgr.update_state("user_1", {"clicks": 5}, timestamp=base_time)

        assert entry.key == "user_1"
        assert entry.value == {"clicks": 5}
        assert entry.created_at == base_time
        assert state_mgr.get_state_size() == 1

    def test_update_existing_state(self, state_mgr, base_time):
        """Updating an existing key should replace the value and bump updated_at."""
        state_mgr.update_state("user_1", {"clicks": 5}, timestamp=base_time)
        later = base_time + timedelta(seconds=30)
        entry = state_mgr.update_state("user_1", {"clicks": 10}, timestamp=later)

        assert entry.value == {"clicks": 10}
        assert entry.created_at == base_time  # original creation time preserved
        assert entry.updated_at == later
        assert entry.access_count == 1  # one update after creation
        assert state_mgr.get_state_size() == 1

    def test_get_state_returns_value(self, state_mgr):
        """get_state should return the stored value."""
        state_mgr.update_state("user_1", "hello")
        assert state_mgr.get_state("user_1") == "hello"

    def test_get_state_missing_key_returns_none(self, state_mgr):
        """get_state for a non-existent key should return None."""
        assert state_mgr.get_state("nonexistent") is None

    def test_multiple_keys(self, state_mgr):
        """Multiple keys should coexist independently."""
        state_mgr.update_state("user_1", "a")
        state_mgr.update_state("user_2", "b")
        state_mgr.update_state("user_3", "c")

        assert state_mgr.get_state_size() == 3
        assert set(state_mgr.get_all_keys()) == {"user_1", "user_2", "user_3"}


class TestCheckpointing:
    """Test checkpoint creation and restore."""

    def test_create_checkpoint(self, state_mgr):
        """A checkpoint should capture a snapshot of all current state."""
        state_mgr.update_state("user_1", {"clicks": 5})
        state_mgr.update_state("user_2", {"clicks": 3})

        checkpoint = state_mgr.create_checkpoint(metadata={"offset": 100})

        assert checkpoint.checkpoint_id == 1
        assert len(checkpoint.state_snapshot) == 2
        assert checkpoint.metadata == {"offset": 100}
        assert state_mgr.get_checkpoint_count() == 1

    def test_restore_from_checkpoint(self, state_mgr):
        """Restoring should replace all current state with the checkpoint snapshot."""
        state_mgr.update_state("user_1", {"clicks": 5})
        state_mgr.update_state("user_2", {"clicks": 3})
        checkpoint = state_mgr.create_checkpoint()

        # Modify state after checkpoint
        state_mgr.update_state("user_1", {"clicks": 99})
        state_mgr.update_state("user_3", {"clicks": 1})

        assert state_mgr.get_state_size() == 3  # user_1, user_2, user_3

        # Restore
        restored_count = state_mgr.restore_from_checkpoint(checkpoint)

        assert restored_count == 2
        assert state_mgr.get_state_size() == 2
        assert state_mgr.get_state("user_1") == {"clicks": 5}  # reverted
        assert state_mgr.get_state("user_3") is None  # not in checkpoint

    def test_multiple_checkpoints(self, state_mgr):
        """Multiple checkpoints should be independently restorable."""
        state_mgr.update_state("user_1", "v1")
        cp1 = state_mgr.create_checkpoint()

        state_mgr.update_state("user_1", "v2")
        cp2 = state_mgr.create_checkpoint()

        state_mgr.restore_from_checkpoint(cp1)
        assert state_mgr.get_state("user_1") == "v1"

        state_mgr.restore_from_checkpoint(cp2)
        assert state_mgr.get_state("user_1") == "v2"

    def test_latest_checkpoint(self, state_mgr):
        """get_latest_checkpoint should return the most recent one."""
        assert state_mgr.get_latest_checkpoint() is None

        state_mgr.update_state("k", "v")
        cp1 = state_mgr.create_checkpoint()
        cp2 = state_mgr.create_checkpoint()

        assert state_mgr.get_latest_checkpoint().checkpoint_id == cp2.checkpoint_id


class TestStateTTL:
    """Test state time-to-live expiration."""

    def test_expired_state_returns_none(self, base_time):
        """State that exceeds its TTL should return None on get."""
        mgr = StateManager(default_ttl_seconds=60)
        mgr.update_state("user_1", "data", timestamp=base_time)

        # Access 61 seconds later
        expired_time = base_time + timedelta(seconds=61)
        # Manually set updated_at to base_time to ensure TTL check works
        mgr._state["user_1"].updated_at = base_time

        # expire_stale_state should detect it
        expired = mgr.expire_stale_state(now=expired_time)
        assert "user_1" in expired
        assert mgr.get_state_size() == 0

    def test_non_expired_state_survives(self):
        """State within its TTL should remain accessible."""
        mgr = StateManager(default_ttl_seconds=3600)
        # Use current time so the TTL has not elapsed when get_state checks
        now = datetime.utcnow()
        mgr.update_state("user_1", "data", timestamp=now)

        still_valid_time = now + timedelta(seconds=30)
        expired = mgr.expire_stale_state(now=still_valid_time)
        assert expired == []
        assert mgr.get_state("user_1") == "data"

    def test_custom_ttl_per_key(self, base_time):
        """Per-key TTL should override the default."""
        mgr = StateManager(default_ttl_seconds=3600)
        mgr.update_state("short_lived", "data", ttl_seconds=10, timestamp=base_time)
        mgr.update_state("long_lived", "data", ttl_seconds=7200, timestamp=base_time)

        check_time = base_time + timedelta(seconds=15)
        expired = mgr.expire_stale_state(now=check_time)

        assert "short_lived" in expired
        assert "long_lived" not in expired


class TestStateStats:
    """Test operational statistics."""

    def test_stats_reflect_operations(self, state_mgr):
        """Stats should accurately reflect update and checkpoint counts."""
        state_mgr.update_state("k1", "v1")
        state_mgr.update_state("k2", "v2")
        state_mgr.update_state("k1", "v1_updated")
        state_mgr.create_checkpoint()

        stats = state_mgr.get_stats()
        assert stats["state_size"] == 2
        assert stats["total_updates"] == 3
        assert stats["checkpoint_count"] == 1
        assert stats["total_restores"] == 0
