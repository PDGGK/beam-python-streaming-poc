"""
Sample UnboundedSource implementations to prove the API works.

CounterSource -- generates incrementing integers at a configurable rate.
TimestampedCounterSource -- same, but each record carries an event-time timestamp.
"""

from __future__ import annotations

import time
from datetime import datetime, timezone
from typing import List, Optional

from beam_streaming_poc.unbounded_source import (
    TIMESTAMP_MAX_VALUE,
    TIMESTAMP_MIN_VALUE,
    CheckpointMark,
    NoopCheckpointMark,
    UnboundedReader,
    UnboundedSource,
)

# =========================================================================== #
#  CounterSource                                                              #
# =========================================================================== #


class CounterCheckpointMark(CheckpointMark):
    """Checkpoint that remembers the next counter value to emit."""

    def __init__(self, next_value: int) -> None:
        self.next_value = next_value
        self.finalized = False

    def finalize_checkpoint(self) -> None:
        self.finalized = True


class CounterReader(UnboundedReader[int]):
    """
    Reader that emits incrementing integers starting from a given offset.

    - start() positions at the first value and returns True immediately
      (there is always data).
    - advance() increments the counter. If *max_records_per_batch* is set,
      advance() returns False after that many records in a single batch to
      simulate the "no data right now" pattern.
    - get_watermark() returns the timestamp of the last emitted record.
    """

    def __init__(
        self,
        source: "CounterSource",
        start_value: int = 0,
        max_records_per_batch: int = 10,
    ) -> None:
        self._source = source
        self._next_value = start_value
        self._current: Optional[int] = None
        self._max_per_batch = max_records_per_batch
        self._batch_count = 0
        self._watermark = TIMESTAMP_MIN_VALUE

    def start(self) -> bool:
        self._batch_count = 0
        self._current = self._next_value
        self._next_value += 1
        self._batch_count += 1
        self._watermark = datetime.now(tz=timezone.utc)
        return True

    def advance(self) -> bool:
        if self._batch_count >= self._max_per_batch:
            return False
        self._current = self._next_value
        self._next_value += 1
        self._batch_count += 1
        self._watermark = datetime.now(tz=timezone.utc)
        return True

    def get_current(self) -> int:
        if self._current is None:
            raise RuntimeError("No current element -- call start() first")
        return self._current

    def get_current_timestamp(self) -> datetime:
        return self._watermark

    def get_current_record_id(self) -> bytes:
        if self._current is None:
            return b""
        return str(self._current).encode("utf-8")

    def get_watermark(self) -> datetime:
        return self._watermark

    def get_checkpoint_mark(self) -> CounterCheckpointMark:
        return CounterCheckpointMark(self._next_value)

    def close(self) -> None:
        pass


class CounterSource(UnboundedSource[int, CounterCheckpointMark]):
    """
    An unbounded source that generates incrementing integers.

    Splits are independent copies that all start from the same offset
    (or the checkpointed offset).
    """

    def __init__(
        self,
        start: int = 0,
        max_records_per_batch: int = 10,
    ) -> None:
        self._start = start
        self._max_per_batch = max_records_per_batch

    def split(self, desired_num_splits: int) -> List["CounterSource"]:
        # For simplicity, return N identical copies.
        return [
            CounterSource(start=self._start, max_records_per_batch=self._max_per_batch)
            for _ in range(max(1, desired_num_splits))
        ]

    def create_reader(
        self, checkpoint: Optional[CounterCheckpointMark] = None
    ) -> CounterReader:
        start_val = checkpoint.next_value if checkpoint is not None else self._start
        return CounterReader(
            source=self,
            start_value=start_val,
            max_records_per_batch=self._max_per_batch,
        )

    def requires_deduping(self) -> bool:
        return False


# =========================================================================== #
#  TimestampedCounterSource                                                   #
# =========================================================================== #


class TimestampedCounterCheckpointMark(CheckpointMark):
    """Checkpoint that remembers counter + last event timestamp."""

    def __init__(self, next_value: int, last_timestamp: datetime) -> None:
        self.next_value = next_value
        self.last_timestamp = last_timestamp
        self.finalized = False

    def finalize_checkpoint(self) -> None:
        self.finalized = True


class TimestampedCounterReader(UnboundedReader[int]):
    """
    Reader that emits integers with deterministic event-time timestamps.

    Each record's timestamp is ``base_time + counter * interval_secs``.
    This makes watermark behaviour predictable in tests.
    """

    def __init__(
        self,
        source: "TimestampedCounterSource",
        start_value: int = 0,
        max_records_per_batch: int = 10,
        base_time: Optional[datetime] = None,
        interval_secs: float = 1.0,
    ) -> None:
        self._source = source
        self._next_value = start_value
        self._current: Optional[int] = None
        self._max_per_batch = max_records_per_batch
        self._batch_count = 0
        self._base_time = base_time or datetime(2025, 1, 1, tzinfo=timezone.utc)
        self._interval_secs = interval_secs
        self._current_timestamp = TIMESTAMP_MIN_VALUE
        self._watermark = TIMESTAMP_MIN_VALUE

    def _event_time(self, value: int) -> datetime:
        from datetime import timedelta

        return self._base_time + timedelta(seconds=value * self._interval_secs)

    def start(self) -> bool:
        self._batch_count = 0
        self._current = self._next_value
        self._next_value += 1
        self._batch_count += 1
        self._current_timestamp = self._event_time(self._current)
        self._watermark = self._current_timestamp
        return True

    def advance(self) -> bool:
        if self._batch_count >= self._max_per_batch:
            return False
        self._current = self._next_value
        self._next_value += 1
        self._batch_count += 1
        self._current_timestamp = self._event_time(self._current)
        self._watermark = self._current_timestamp
        return True

    def get_current(self) -> int:
        if self._current is None:
            raise RuntimeError("No current element -- call start() first")
        return self._current

    def get_current_timestamp(self) -> datetime:
        return self._current_timestamp

    def get_current_record_id(self) -> bytes:
        if self._current is None:
            return b""
        return str(self._current).encode("utf-8")

    def get_watermark(self) -> datetime:
        return self._watermark

    def get_checkpoint_mark(self) -> TimestampedCounterCheckpointMark:
        return TimestampedCounterCheckpointMark(
            next_value=self._next_value,
            last_timestamp=self._current_timestamp,
        )

    def close(self) -> None:
        pass


class TimestampedCounterSource(
    UnboundedSource[int, TimestampedCounterCheckpointMark]
):
    """
    An unbounded source that generates integers with deterministic event-time
    timestamps.
    """

    def __init__(
        self,
        start: int = 0,
        max_records_per_batch: int = 10,
        base_time: Optional[datetime] = None,
        interval_secs: float = 1.0,
    ) -> None:
        self._start = start
        self._max_per_batch = max_records_per_batch
        self._base_time = base_time or datetime(2025, 1, 1, tzinfo=timezone.utc)
        self._interval_secs = interval_secs

    def split(self, desired_num_splits: int) -> List["TimestampedCounterSource"]:
        return [
            TimestampedCounterSource(
                start=self._start,
                max_records_per_batch=self._max_per_batch,
                base_time=self._base_time,
                interval_secs=self._interval_secs,
            )
            for _ in range(max(1, desired_num_splits))
        ]

    def create_reader(
        self, checkpoint: Optional[TimestampedCounterCheckpointMark] = None
    ) -> TimestampedCounterReader:
        start_val = checkpoint.next_value if checkpoint is not None else self._start
        return TimestampedCounterReader(
            source=self,
            start_value=start_val,
            max_records_per_batch=self._max_per_batch,
            base_time=self._base_time,
            interval_secs=self._interval_secs,
        )

    def requires_deduping(self) -> bool:
        return False
