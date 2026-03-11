"""
Stateful stream processing with checkpointing and fault tolerance.

Simulates Apache Flink's keyed state backend, checkpoint coordination,
and state TTL management. Provides snapshot-based fault tolerance with
deterministic restore semantics.
"""

import copy
import json
import time
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any, Optional


@dataclass
class StateEntry:
    """A single keyed state entry with TTL metadata."""

    key: str
    value: Any
    created_at: datetime
    updated_at: datetime
    access_count: int = 0
    ttl_seconds: Optional[int] = None

    def is_expired(self, now: Optional[datetime] = None) -> bool:
        """Check if this state entry has exceeded its TTL."""
        if self.ttl_seconds is None:
            return False
        reference = now or datetime.utcnow()
        return (reference - self.updated_at).total_seconds() > self.ttl_seconds


@dataclass
class Checkpoint:
    """A point-in-time snapshot of all keyed state."""

    checkpoint_id: int
    timestamp: datetime
    state_snapshot: dict[str, dict]
    metadata: dict = field(default_factory=dict)


class StateManager:
    """
    Manages keyed state for user sessions with checkpoint-based fault tolerance.

    Simulates Flink's ValueState and MapState backends with support for:
    - Per-key state updates and lookups
    - Periodic checkpoint creation (full state snapshots)
    - Deterministic restore from any checkpoint
    - State TTL with automatic expiration
    - Incremental state metrics
    """

    def __init__(self, default_ttl_seconds: Optional[int] = 3600):
        self._state: dict[str, StateEntry] = {}
        self._checkpoints: list[Checkpoint] = []
        self._checkpoint_counter: int = 0
        self._default_ttl_seconds = default_ttl_seconds
        self._total_updates: int = 0
        self._total_restores: int = 0

    def update_state(
        self,
        key: str,
        value: Any,
        ttl_seconds: Optional[int] = None,
        timestamp: Optional[datetime] = None,
    ) -> StateEntry:
        """
        Create or update a keyed state entry.

        If the key already exists, updates the value and refreshes the
        updated_at timestamp (which also resets the TTL clock).

        Args:
            key: The state key (typically user_id or session_id).
            value: The state value to store.
            ttl_seconds: Optional per-key TTL override. Uses default if None.
            timestamp: Optional explicit timestamp. Uses current time if None.

        Returns:
            The created or updated StateEntry.
        """
        now = timestamp or datetime.utcnow()
        effective_ttl = ttl_seconds if ttl_seconds is not None else self._default_ttl_seconds

        if key in self._state:
            entry = self._state[key]
            entry.value = value
            entry.updated_at = now
            entry.access_count += 1
            entry.ttl_seconds = effective_ttl
        else:
            entry = StateEntry(
                key=key,
                value=value,
                created_at=now,
                updated_at=now,
                ttl_seconds=effective_ttl,
            )
            self._state[key] = entry

        self._total_updates += 1
        return entry

    def get_state(self, key: str) -> Optional[Any]:
        """
        Retrieve the current value for a keyed state entry.

        Returns None if the key does not exist or has expired.

        Args:
            key: The state key to look up.

        Returns:
            The state value, or None if not found/expired.
        """
        entry = self._state.get(key)
        if entry is None:
            return None
        if entry.is_expired():
            del self._state[key]
            return None
        entry.access_count += 1
        return entry.value

    def create_checkpoint(
        self, metadata: Optional[dict] = None
    ) -> Checkpoint:
        """
        Create a full snapshot of all current keyed state.

        Simulates Flink's checkpoint barrier protocol: captures a consistent
        snapshot of all keyed state at the current point in time.

        Args:
            metadata: Optional metadata to attach to the checkpoint (e.g.,
                      source offsets, watermark position).

        Returns:
            A Checkpoint object containing the serialised state snapshot.
        """
        self._checkpoint_counter += 1
        now = datetime.utcnow()

        # Deep copy all state entries into a serialisable snapshot
        snapshot: dict[str, dict] = {}
        for key, entry in self._state.items():
            snapshot[key] = {
                "key": entry.key,
                "value": copy.deepcopy(entry.value),
                "created_at": entry.created_at.isoformat(),
                "updated_at": entry.updated_at.isoformat(),
                "access_count": entry.access_count,
                "ttl_seconds": entry.ttl_seconds,
            }

        checkpoint = Checkpoint(
            checkpoint_id=self._checkpoint_counter,
            timestamp=now,
            state_snapshot=snapshot,
            metadata=metadata or {},
        )

        self._checkpoints.append(checkpoint)
        return checkpoint

    def restore_from_checkpoint(self, checkpoint: Checkpoint) -> int:
        """
        Restore all keyed state from a previous checkpoint.

        Clears the current state completely and replaces it with the snapshot
        stored in the given checkpoint. This provides exactly-once semantics
        when combined with Kafka offset management.

        Args:
            checkpoint: The checkpoint to restore from.

        Returns:
            The number of state entries restored.
        """
        self._state.clear()

        for key, data in checkpoint.state_snapshot.items():
            self._state[key] = StateEntry(
                key=data["key"],
                value=copy.deepcopy(data["value"]),
                created_at=datetime.fromisoformat(data["created_at"]),
                updated_at=datetime.fromisoformat(data["updated_at"]),
                access_count=data["access_count"],
                ttl_seconds=data["ttl_seconds"],
            )

        self._total_restores += 1
        return len(self._state)

    def expire_stale_state(self, now: Optional[datetime] = None) -> list[str]:
        """
        Remove all state entries that have exceeded their TTL.

        Should be called periodically (e.g., on each checkpoint) to prevent
        unbounded state growth.

        Args:
            now: Reference time for TTL checks. Uses current time if None.

        Returns:
            List of keys that were expired and removed.
        """
        reference = now or datetime.utcnow()
        expired_keys = [
            key for key, entry in self._state.items() if entry.is_expired(reference)
        ]

        for key in expired_keys:
            del self._state[key]

        return expired_keys

    def get_state_size(self) -> int:
        """Return the number of active keyed state entries."""
        return len(self._state)

    def get_all_keys(self) -> list[str]:
        """Return a list of all active state keys."""
        return list(self._state.keys())

    def get_checkpoint_count(self) -> int:
        """Return the total number of checkpoints created."""
        return len(self._checkpoints)

    def get_latest_checkpoint(self) -> Optional[Checkpoint]:
        """Return the most recent checkpoint, or None if none exist."""
        return self._checkpoints[-1] if self._checkpoints else None

    def get_stats(self) -> dict[str, Any]:
        """Return operational statistics for monitoring."""
        return {
            "state_size": self.get_state_size(),
            "total_updates": self._total_updates,
            "total_restores": self._total_restores,
            "checkpoint_count": self.get_checkpoint_count(),
        }
