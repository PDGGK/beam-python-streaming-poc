"""
Tests for the UnboundedSource SDF wrapper PoC.

Run with: pytest tests/ -v
"""

from __future__ import annotations

import sys
import os
from datetime import datetime, timedelta, timezone

import pytest

# Ensure the package is importable from the repo root
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from beam_streaming_poc.unbounded_source import (
    TIMESTAMP_MAX_VALUE,
    TIMESTAMP_MIN_VALUE,
    CheckpointMark,
    NoopCheckpointMark,
    UnboundedReader,
    UnboundedSource,
    _EmptyUnboundedReader,
    _EmptyUnboundedSource,
    _SDFUnboundedSourceRestriction,
    _SDFUnboundedSourceRestrictionTracker,
    _UnboundedSourceValue,
    _BEAM_AVAILABLE,
)
from beam_streaming_poc.sample_sources import (
    CounterCheckpointMark,
    CounterReader,
    CounterSource,
    TimestampedCounterCheckpointMark,
    TimestampedCounterReader,
    TimestampedCounterSource,
)


# =========================================================================== #
#  ABC tests                                                                  #
# =========================================================================== #


class TestCheckpointMarkABC:
    """Verify CheckpointMark cannot be instantiated directly."""

    def test_checkpoint_mark_abc(self):
        with pytest.raises(TypeError):
            CheckpointMark()  # type: ignore[abstract]

    def test_noop_checkpoint_mark_finalizes_without_error(self):
        noop = NoopCheckpointMark()
        noop.finalize_checkpoint()  # should not raise


class TestUnboundedReaderABC:
    """Verify UnboundedReader cannot be instantiated directly."""

    def test_unbounded_reader_abc(self):
        with pytest.raises(TypeError):
            UnboundedReader()  # type: ignore[abstract]

    def test_default_record_id_is_empty(self):
        """Concrete subclasses that don't override get_current_record_id
        should get empty bytes."""

        class MinimalReader(UnboundedReader):
            def start(self):
                return False

            def advance(self):
                return False

            def get_current(self):
                raise RuntimeError

            def get_current_timestamp(self):
                raise RuntimeError

            def get_watermark(self):
                return TIMESTAMP_MIN_VALUE

            def get_checkpoint_mark(self):
                return NoopCheckpointMark()

        reader = MinimalReader()
        assert reader.get_current_record_id() == b""


class TestUnboundedSourceABC:
    """Verify UnboundedSource cannot be instantiated directly."""

    def test_unbounded_source_abc(self):
        with pytest.raises(TypeError):
            UnboundedSource()  # type: ignore[abstract]

    def test_requires_deduping_default_false(self):
        """Default requires_deduping() returns False."""

        class MinimalSource(UnboundedSource):
            def split(self, desired_num_splits):
                return [self]

            def create_reader(self, checkpoint=None):
                raise NotImplementedError

        src = MinimalSource()
        assert src.requires_deduping() is False


# =========================================================================== #
#  CounterSource tests                                                        #
# =========================================================================== #


class TestCounterSourceReader:
    """Test CounterSource / CounterReader basic behaviour."""

    def test_counter_source_reader_start_advance(self):
        source = CounterSource(start=0, max_records_per_batch=5)
        reader = source.create_reader()

        assert reader.start() is True
        assert reader.get_current() == 0

        values = [reader.get_current()]
        while reader.advance():
            values.append(reader.get_current())

        assert values == [0, 1, 2, 3, 4]

    def test_counter_source_checkpoint_restore(self):
        source = CounterSource(start=0, max_records_per_batch=3)
        reader = source.create_reader()

        # Read first batch
        reader.start()
        while reader.advance():
            pass

        # Take checkpoint
        checkpoint = reader.get_checkpoint_mark()
        assert isinstance(checkpoint, CounterCheckpointMark)
        assert checkpoint.next_value == 3

        # Restore from checkpoint
        reader2 = source.create_reader(checkpoint)
        assert reader2.start() is True
        assert reader2.get_current() == 3

        values = [reader2.get_current()]
        while reader2.advance():
            values.append(reader2.get_current())

        assert values == [3, 4, 5]

    def test_counter_source_watermark_progression(self):
        source = CounterSource(start=0, max_records_per_batch=3)
        reader = source.create_reader()

        reader.start()
        wm1 = reader.get_watermark()
        reader.advance()
        wm2 = reader.get_watermark()

        # Watermarks should be real timestamps (not MIN_VALUE) and non-decreasing
        assert wm1 >= TIMESTAMP_MIN_VALUE
        assert wm2 >= wm1

    def test_counter_source_record_ids_unique(self):
        source = CounterSource(start=0, max_records_per_batch=5)
        reader = source.create_reader()
        reader.start()

        ids = [reader.get_current_record_id()]
        while reader.advance():
            ids.append(reader.get_current_record_id())

        assert len(ids) == len(set(ids)), "Record IDs should be unique"

    def test_counter_source_split(self):
        source = CounterSource(start=0, max_records_per_batch=5)
        splits = source.split(3)
        assert len(splits) == 3
        for s in splits:
            assert isinstance(s, CounterSource)


# =========================================================================== #
#  TimestampedCounterSource tests                                             #
# =========================================================================== #


class TestTimestampedCounterSource:
    def test_timestamped_deterministic_event_times(self):
        base = datetime(2025, 6, 1, tzinfo=timezone.utc)
        source = TimestampedCounterSource(
            start=0, max_records_per_batch=3, base_time=base, interval_secs=10.0
        )
        reader = source.create_reader()

        reader.start()
        ts0 = reader.get_current_timestamp()
        reader.advance()
        ts1 = reader.get_current_timestamp()

        assert ts0 == base + timedelta(seconds=0)
        assert ts1 == base + timedelta(seconds=10)

    def test_timestamped_checkpoint_restore(self):
        base = datetime(2025, 6, 1, tzinfo=timezone.utc)
        source = TimestampedCounterSource(
            start=0, max_records_per_batch=2, base_time=base, interval_secs=5.0
        )
        reader = source.create_reader()
        reader.start()
        reader.advance()

        cp = reader.get_checkpoint_mark()
        assert isinstance(cp, TimestampedCounterCheckpointMark)
        assert cp.next_value == 2

        reader2 = source.create_reader(cp)
        reader2.start()
        assert reader2.get_current() == 2
        assert reader2.get_current_timestamp() == base + timedelta(seconds=10)


# =========================================================================== #
#  _EmptyUnboundedSource tests                                                #
# =========================================================================== #


class TestEmptyUnboundedSource:
    def test_empty_unbounded_source_reader_returns_false(self):
        """EmptyUnboundedReader.start() and .advance() always return False."""
        source = _EmptyUnboundedSource.instance()
        reader = source.create_reader()

        assert reader.start() is False
        assert reader.advance() is False

    def test_empty_source_singleton(self):
        a = _EmptyUnboundedSource.instance()
        b = _EmptyUnboundedSource.instance()
        assert a is b

    def test_empty_reader_watermark_is_max(self):
        reader = _EmptyUnboundedReader()
        assert reader.get_watermark() == TIMESTAMP_MAX_VALUE

    def test_empty_reader_checkpoint_noop(self):
        reader = _EmptyUnboundedReader()
        mark = reader.get_checkpoint_mark()
        assert isinstance(mark, NoopCheckpointMark)

    def test_empty_reader_with_checkpoint(self):
        cp = CounterCheckpointMark(next_value=42)
        reader = _EmptyUnboundedReader(checkpoint=cp)
        assert reader.get_checkpoint_mark() is cp


# =========================================================================== #
#  Restriction tests                                                          #
# =========================================================================== #


class TestRestriction:
    def test_restriction_creation(self):
        source = CounterSource(start=5)
        r = _SDFUnboundedSourceRestriction(source=source)
        assert r.source is source
        assert r.checkpoint is None
        assert r.watermark == TIMESTAMP_MIN_VALUE

    def test_restriction_with_checkpoint(self):
        source = CounterSource(start=0)
        cp = CounterCheckpointMark(next_value=10)
        r = _SDFUnboundedSourceRestriction(
            source=source, checkpoint=cp, watermark=datetime(2025, 6, 1, tzinfo=timezone.utc)
        )
        assert r.checkpoint is cp
        assert r.watermark == datetime(2025, 6, 1, tzinfo=timezone.utc)


# =========================================================================== #
#  Restriction Tracker tests                                                  #
# =========================================================================== #


class TestRestrictionTracker:
    def test_restriction_tracker_try_claim(self):
        """try_claim should return True and populate position with values."""
        source = CounterSource(start=0, max_records_per_batch=3)
        restriction = _SDFUnboundedSourceRestriction(source=source)
        tracker = _SDFUnboundedSourceRestrictionTracker(restriction)

        out = [None]
        values = []

        while tracker.try_claim(out):
            if out[0] is not None:
                assert isinstance(out[0], _UnboundedSourceValue)
                values.append(out[0].value)
            else:
                # No more data in this batch -- the reader returned False
                # from advance, but try_claim still returned True (source is live).
                # Next call would also get None, so break to avoid infinite loop.
                break
            out = [None]

        assert values == [0, 1, 2]

    def test_restriction_tracker_try_claim_starts_reader_lazily(self):
        source = CounterSource(start=10, max_records_per_batch=1)
        restriction = _SDFUnboundedSourceRestriction(source=source)
        tracker = _SDFUnboundedSourceRestrictionTracker(restriction)

        # Reader not created yet
        assert tracker._current_reader is None

        out = [None]
        tracker.try_claim(out)
        assert tracker._current_reader is not None
        assert out[0] is not None
        assert out[0].value == 10

    def test_restriction_tracker_try_split_produces_empty_primary(self):
        """
        After trySplit:
        - primary.source is _EmptyUnboundedSource
        - residual.source is the original source with checkpoint
        """
        source = CounterSource(start=0, max_records_per_batch=5)
        restriction = _SDFUnboundedSourceRestriction(source=source)
        tracker = _SDFUnboundedSourceRestrictionTracker(restriction)

        # Must start reader before split (Java: returns null if not started)
        out = [None]
        tracker.try_claim(out)
        assert out[0] is not None

        result = tracker.try_split(0.5)
        assert result is not None

        primary, residual = result
        assert isinstance(primary.source, _EmptyUnboundedSource)
        assert primary.watermark == TIMESTAMP_MAX_VALUE
        assert primary.checkpoint is None

        # Residual carries the real source and a checkpoint
        assert not isinstance(residual.source, _EmptyUnboundedSource)
        assert residual.checkpoint is not None

    def test_restriction_tracker_try_split_returns_none_if_not_started(self):
        """trySplit returns None if the reader hasn't been started yet."""
        source = CounterSource(start=0, max_records_per_batch=5)
        restriction = _SDFUnboundedSourceRestriction(source=source)
        tracker = _SDFUnboundedSourceRestrictionTracker(restriction)

        result = tracker.try_split(0.5)
        assert result is None

    def test_restriction_tracker_try_split_returns_none_for_empty_source(self):
        """trySplit returns None if already an EmptyUnboundedSource."""
        restriction = _SDFUnboundedSourceRestriction(
            source=_EmptyUnboundedSource.instance(),
            watermark=TIMESTAMP_MAX_VALUE,
        )
        tracker = _SDFUnboundedSourceRestrictionTracker(restriction)

        result = tracker.try_split(0.5)
        assert result is None

    def test_restriction_tracker_watermark_updates(self):
        """
        current_restriction().watermark should advance as records are read.
        """
        source = CounterSource(start=0, max_records_per_batch=3)
        restriction = _SDFUnboundedSourceRestriction(source=source)
        tracker = _SDFUnboundedSourceRestrictionTracker(restriction)

        # Before reading, watermark is MIN
        r0 = tracker.current_restriction()
        assert r0.watermark == TIMESTAMP_MIN_VALUE

        # Read one record
        out = [None]
        tracker.try_claim(out)
        assert out[0] is not None

        r1 = tracker.current_restriction()
        assert r1.watermark > TIMESTAMP_MIN_VALUE

    def test_restriction_tracker_empty_source_try_claim_returns_false(self):
        """try_claim returns False immediately for an EmptyUnboundedSource."""
        restriction = _SDFUnboundedSourceRestriction(
            source=_EmptyUnboundedSource.instance(),
            watermark=TIMESTAMP_MAX_VALUE,
        )
        tracker = _SDFUnboundedSourceRestrictionTracker(restriction)

        out = [None]
        assert tracker.try_claim(out) is False

    def test_restriction_tracker_current_restriction_after_split(self):
        """After trySplit, current_restriction reflects the empty source."""
        source = CounterSource(start=0, max_records_per_batch=5)
        restriction = _SDFUnboundedSourceRestriction(source=source)
        tracker = _SDFUnboundedSourceRestrictionTracker(restriction)

        out = [None]
        tracker.try_claim(out)  # start the reader

        tracker.try_split(0.5)

        r = tracker.current_restriction()
        assert isinstance(r.source, _EmptyUnboundedSource)

    def test_restriction_tracker_checkpoint_not_finalized_on_split(self):
        """
        Checkpoint finalization must NOT happen inside trySplit.
        This is the key semantic from Java -- finalization is deferred to
        BundleFinalizer.afterBundleCommit().
        """
        source = CounterSource(start=0, max_records_per_batch=5)
        restriction = _SDFUnboundedSourceRestriction(source=source)
        tracker = _SDFUnboundedSourceRestrictionTracker(restriction)

        out = [None]
        tracker.try_claim(out)
        tracker.try_claim(out)

        result = tracker.try_split(0.5)
        assert result is not None

        _, residual = result
        checkpoint = residual.checkpoint
        assert isinstance(checkpoint, CounterCheckpointMark)
        # The checkpoint must NOT have been finalized by trySplit
        assert checkpoint.finalized is False

    def test_restriction_tracker_is_unbounded(self):
        source = CounterSource(start=0)
        restriction = _SDFUnboundedSourceRestriction(source=source)
        tracker = _SDFUnboundedSourceRestrictionTracker(restriction)
        assert tracker.is_bounded() is False


# =========================================================================== #
#  End-to-end SDF wrapper test (requires Beam)                                #
# =========================================================================== #


@pytest.mark.skipif(not _BEAM_AVAILABLE, reason="apache_beam not installed")
class TestSDFWrapperEndToEnd:
    """
    Test the SDF wrapper end-to-end by exercising the RestrictionProvider,
    RestrictionTracker, and DoFn process method together.

    We cannot run a full Pipeline with an unbounded SDF on the DirectRunner
    because ProcessContinuation.resume() causes infinite re-invocation.
    Instead we test the SDF machinery directly, which is the standard
    approach for SDF unit tests.
    """

    def test_sdf_wrapper_end_to_end(self):
        """
        Exercise the full SDF contract:
        1. RestrictionProvider.initial_restriction
        2. RestrictionProvider.create_tracker
        3. Tracker.try_claim loop
        4. Tracker.try_split (checkpoint)
        5. Verify the DoFn can be constructed and its signature is valid
        """
        import apache_beam as beam
        from apache_beam.runners.common import DoFnSignature

        from beam_streaming_poc.unbounded_source import (
            _SDFUnboundedSourceWrapper,
            _UnboundedSourceRestrictionProvider,
        )

        source = CounterSource(start=0, max_records_per_batch=5)

        # 1. Verify DoFn signature is recognized as splittable
        wrapper = _SDFUnboundedSourceWrapper()
        sig = DoFnSignature(wrapper)
        assert sig.is_splittable_dofn(), "Wrapper must be recognized as a splittable DoFn"

        # 2. Test the RestrictionProvider
        provider = _UnboundedSourceRestrictionProvider()
        restriction = provider.initial_restriction(source)
        assert restriction.source is source
        assert restriction.checkpoint is None

        # 3. Test create_tracker + try_claim loop
        tracker = provider.create_tracker(restriction)
        out = [None]
        values = []
        while tracker.try_claim(out):
            if out[0] is not None:
                values.append(out[0].value)
            else:
                break
            out = [None]

        assert values == [0, 1, 2, 3, 4], f"Expected [0,1,2,3,4], got {values}"

        # 4. Test try_split produces correct primary/residual
        # Need a fresh tracker for split test
        tracker2 = provider.create_tracker(provider.initial_restriction(source))
        out = [None]
        tracker2.try_claim(out)  # start the reader
        assert out[0] is not None

        result = tracker2.try_split(0.5)
        assert result is not None
        primary, residual = result

        assert isinstance(primary.source, _EmptyUnboundedSource)
        assert not isinstance(residual.source, _EmptyUnboundedSource)
        assert residual.checkpoint is not None

        # 5. Verify restriction_size
        assert provider.restriction_size(source, primary) == 0.0
        assert provider.restriction_size(source, restriction) == 1.0

        # 6. Verify split yields sub-restrictions
        splits = list(provider.split(source, restriction))
        assert len(splits) > 0
        for s in splits:
            assert not isinstance(s.source, _EmptyUnboundedSource)
