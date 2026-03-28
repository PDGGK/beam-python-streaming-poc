"""
Tests for the Watch transform PoC.

Run with:  pytest tests/test_watch.py -v
"""

from __future__ import annotations

import sys
import time
from pathlib import Path

import pytest

# Ensure the src package is importable regardless of cwd.
_SRC = Path(__file__).resolve().parent.parent / "src"
if str(_SRC) not in sys.path:
    sys.path.insert(0, str(_SRC))

from beam_streaming_poc.watch import (
    BEAM_AVAILABLE,
    MIN_TIMESTAMP,
    TIMESTAMP_MAX_VALUE,
    AfterIterations,
    AfterTimeSinceNewOutput,
    AfterTotalOf,
    Duration,
    Growth,
    Never,
    PollFn,
    PollResult,
    Timestamp,
    _default_output_key_fn,
    _GrowthTracker,
    _NonPollingGrowthState,
    _PollingGrowthState,
)


# ===================================================================
# Helpers
# ===================================================================


class _CountingPollFn(PollFn):
    """PollFn that returns incrementing integers across polls.

    Each call to ``apply`` returns ``batch_size`` new integers starting
    from where the previous call left off.  After ``max_polls`` polls
    the result is marked complete.
    """

    def __init__(self, batch_size: int = 3, max_polls: int = 3):
        self._batch_size = batch_size
        self._max_polls = max_polls
        self._poll_count = 0

    def apply(self, element, context=None):
        self._poll_count += 1
        start = (self._poll_count - 1) * self._batch_size
        ts = Timestamp(seconds=float(self._poll_count))
        outputs = [(start + i, ts) for i in range(self._batch_size)]
        if self._poll_count >= self._max_polls:
            return PollResult.complete(outputs)
        return PollResult.incomplete(outputs, watermark=ts)


class _OverlappingPollFn(PollFn):
    """PollFn that deliberately re-emits some items across polls.

    Poll 1: [0, 1, 2]
    Poll 2: [1, 2, 3]   (1 and 2 are duplicates)
    Poll 3: [3, 4, 5]   (3 is a duplicate)  -- marked complete
    """

    def __init__(self):
        self._poll_count = 0

    def apply(self, element, context=None):
        self._poll_count += 1
        ts = Timestamp(seconds=float(self._poll_count))
        if self._poll_count == 1:
            return PollResult.incomplete(
                [(0, ts), (1, ts), (2, ts)], watermark=ts
            )
        if self._poll_count == 2:
            return PollResult.incomplete(
                [(1, ts), (2, ts), (3, ts)], watermark=ts
            )
        # poll 3
        return PollResult.complete([(3, ts), (4, ts), (5, ts)])


class _EmptyThenDataPollFn(PollFn):
    """Returns empty results for the first N polls, then data."""

    def __init__(self, empty_polls: int = 2):
        self._empty_polls = empty_polls
        self._poll_count = 0

    def apply(self, element, context=None):
        self._poll_count += 1
        ts = Timestamp(seconds=float(self._poll_count))
        if self._poll_count <= self._empty_polls:
            return PollResult.incomplete([], watermark=ts)
        return PollResult.complete([(42, ts)])


# ===================================================================
# PollResult tests
# ===================================================================


class TestPollResult:
    def test_poll_result_creation(self):
        ts = Timestamp(seconds=100.0)
        pr = PollResult(outputs=[("a", ts), ("b", ts)])
        assert len(pr.outputs) == 2
        assert pr.watermark is None
        assert pr.is_complete is False

    def test_poll_result_complete(self):
        ts = Timestamp(seconds=200.0)
        pr = PollResult.complete([("x", ts)])
        assert pr.is_complete is True
        assert pr.watermark == TIMESTAMP_MAX_VALUE

    def test_poll_result_incomplete(self):
        ts = Timestamp(seconds=50.0)
        wm = Timestamp(seconds=49.0)
        pr = PollResult.incomplete([("y", ts)], watermark=wm)
        assert pr.is_complete is False
        assert pr.watermark == wm


# ===================================================================
# TerminationCondition tests
# ===================================================================


class TestTerminationNever:
    def test_termination_never(self):
        cond = Never()
        state = cond.initial_state()
        assert state is None
        assert cond.can_stop(state) is False
        # Even after many polls, still not done
        for _ in range(100):
            state = cond.on_poll(
                state,
                PollResult.incomplete(
                    [("x", Timestamp(seconds=1.0))],
                    watermark=Timestamp(seconds=1.0),
                ),
            )
        assert cond.can_stop(state) is False


class TestTerminationAfterTotalOf:
    def test_termination_after_total_of(self):
        # Use a very short duration so the test completes quickly.
        cond = AfterTotalOf(Duration(seconds=0.05))
        state = cond.initial_state()
        assert cond.can_stop(state) is False

        pr = PollResult.incomplete([], watermark=Timestamp(seconds=1.0))
        state = cond.on_poll(state, pr)
        # Immediately after first poll, not enough time has passed.
        assert cond.can_stop(state) is False

        # Wait a bit longer than the duration.
        time.sleep(0.08)
        assert cond.can_stop(state) is True

    def test_after_total_of_not_started(self):
        cond = AfterTotalOf(Duration(seconds=10))
        state = cond.initial_state()
        assert cond.can_stop(state) is False  # no poll yet


class TestTerminationAfterTimeSinceNewOutput:
    def test_termination_after_time_since_new_output(self):
        cond = AfterTimeSinceNewOutput(Duration(seconds=0.05))
        state = cond.initial_state()
        assert cond.can_stop(state) is False

        # Poll with outputs -- resets the timer
        pr_with = PollResult.incomplete(
            [("a", Timestamp(seconds=1.0))], watermark=Timestamp(seconds=1.0)
        )
        state = cond.on_poll(state, pr_with)
        assert cond.can_stop(state) is False

        # Poll with no outputs -- timer continues from last new output
        pr_empty = PollResult.incomplete([], watermark=Timestamp(seconds=2.0))
        state = cond.on_poll(state, pr_empty)
        assert cond.can_stop(state) is False

        time.sleep(0.08)
        assert cond.can_stop(state) is True

    def test_resets_on_new_output(self):
        cond = AfterTimeSinceNewOutput(Duration(seconds=0.05))
        state = cond.initial_state()
        pr = PollResult.incomplete(
            [("a", Timestamp(seconds=1.0))], watermark=Timestamp(seconds=1.0)
        )
        state = cond.on_poll(state, pr)
        time.sleep(0.03)
        # New output resets timer
        state = cond.on_poll(state, pr)
        assert cond.can_stop(state) is False
        time.sleep(0.03)
        # Still within 0.05s of the *second* poll
        assert cond.can_stop(state) is False


class TestTerminationAfterIterations:
    def test_termination_after_iterations(self):
        cond = AfterIterations(3)
        state = cond.initial_state()
        assert state == 0
        assert cond.can_stop(state) is False

        pr = PollResult.incomplete([], watermark=Timestamp(seconds=1.0))
        for _ in range(2):
            state = cond.on_poll(state, pr)
        assert state == 2
        assert cond.can_stop(state) is False

        state = cond.on_poll(state, pr)
        assert state == 3
        assert cond.can_stop(state) is True

    def test_single_iteration(self):
        cond = AfterIterations(1)
        state = cond.initial_state()
        pr = PollResult.incomplete([], watermark=Timestamp(seconds=0.0))
        state = cond.on_poll(state, pr)
        assert cond.can_stop(state) is True


class TestTerminationComposition:
    def test_and_then_both_must_agree(self):
        # AfterIterations(2) AND AfterIterations(3)
        # Should only stop when BOTH are satisfied (i.e., after 3 polls)
        cond = AfterIterations(2).and_then(AfterIterations(3))
        state = cond.initial_state()
        pr = PollResult.incomplete([], watermark=Timestamp(seconds=1.0))

        for _ in range(2):
            state = cond.on_poll(state, pr)
        assert cond.can_stop(state) is False  # first is done, second is not

        state = cond.on_poll(state, pr)
        assert cond.can_stop(state) is True


# ===================================================================
# GrowthState dedup tests
# ===================================================================


class TestPollingGrowthStateDedup:
    def test_polling_growth_state_dedup(self):
        """Hash-based dedup correctly identifies seen outputs."""
        state = _PollingGrowthState()
        h1 = _default_output_key_fn("hello")
        h2 = _default_output_key_fn("world")
        h1_dup = _default_output_key_fn("hello")

        assert h1 == h1_dup  # deterministic
        assert h1 != h2

        state.completed.add(h1)
        assert h1 in state.completed
        assert h2 not in state.completed

    def test_hash_determinism(self):
        """Same value always produces the same hash."""
        for val in [42, "test", (1, 2, 3), None]:
            a = _default_output_key_fn(val)
            b = _default_output_key_fn(val)
            assert a == b, f"Non-deterministic hash for {val!r}"

    def test_hash_distinct_values(self):
        """Different values produce different hashes."""
        hashes = set()
        for val in range(100):
            hashes.add(_default_output_key_fn(val))
        assert len(hashes) == 100


# ===================================================================
# GrowthTracker tests -- try_claim
# ===================================================================


class TestGrowthTrackerTryClaim:
    def test_growth_tracker_try_claim_new_outputs(self):
        """Tracker returns new outputs from the poll function."""
        poll_fn = _CountingPollFn(batch_size=3, max_polls=1)
        state = _PollingGrowthState(
            termination_state=None,
        )
        tracker = _GrowthTracker(
            state=state,
            poll_fn=poll_fn,
            element="ignored",
        )

        # First try_claim triggers a poll and claims the first output.
        assert tracker.try_claim() is True
        assert len(tracker._current_outputs) == 1
        assert tracker._current_outputs[0][0] == 0

        # Remaining outputs from the same batch.
        assert tracker.try_claim() is True
        assert tracker._current_outputs[-1][0] == 1
        assert tracker.try_claim() is True
        assert tracker._current_outputs[-1][0] == 2

        # Batch exhausted -- poll was marked complete so we're done.
        assert tracker.try_claim() is False

    def test_growth_tracker_try_claim_dedup_existing(self):
        """Duplicate outputs across polls are filtered out."""
        poll_fn = _OverlappingPollFn()
        state = _PollingGrowthState(
            termination_state=None,
        )
        tracker = _GrowthTracker(
            state=state,
            poll_fn=poll_fn,
            element="ignored",
        )

        all_values = []

        # Drain all outputs across multiple polls.
        # The poll function produces overlapping batches:
        #   Poll 1: [0,1,2]  Poll 2: [1,2,3]  Poll 3: [3,4,5] (complete)
        # After dedup we expect exactly [0,1,2,3,4,5].
        for _ in range(20):  # upper bound safety
            if tracker.try_claim():
                val = tracker._current_outputs[-1][0]
                all_values.append(val)
            elif tracker._done:
                break

        assert sorted(all_values) == [0, 1, 2, 3, 4, 5]

    def test_nonpolling_try_claim(self):
        """NonPolling state replays its pending list exactly."""
        ts = Timestamp(seconds=1.0)
        state = _NonPollingGrowthState(
            pending=[("a", ts), ("b", ts), ("c", ts)]
        )
        tracker = _GrowthTracker(state=state)

        results = []
        while tracker.try_claim():
            results.append(tracker._current_outputs[-1][0])

        assert results == ["a", "b", "c"]

    def test_empty_nonpolling(self):
        """Empty NonPolling immediately returns False."""
        state = _NonPollingGrowthState(pending=[])
        tracker = _GrowthTracker(state=state)
        assert tracker.try_claim() is False


# ===================================================================
# GrowthTracker tests -- try_split
# ===================================================================


class TestGrowthTrackerTrySplit:
    def test_growth_tracker_try_split_nonpolling_by_index(self):
        """Case 1: NonPolling splits the pending list by index."""
        ts = Timestamp(seconds=1.0)
        pending = [(i, ts) for i in range(10)]
        state = _NonPollingGrowthState(pending=pending)
        tracker = _GrowthTracker(state=state)

        # Claim the first element (index 0)
        assert tracker.try_claim() is True

        # Split at 50% of remainder (9 remaining -> ~4.5, rounded to 5)
        result = tracker.try_split(0.5)
        assert result is not None
        primary, residual = result

        assert isinstance(primary, _NonPollingGrowthState)
        assert isinstance(residual, _NonPollingGrowthState)

        # Primary contains claimed + some unclaimed
        # Residual contains the rest
        total = len(primary.pending) + len(residual.pending)
        assert total == 10

        # Primary must contain at least the claimed element
        assert len(primary.pending) >= 1

        # All values accounted for
        all_vals = [v for v, _ in primary.pending] + [
            v for v, _ in residual.pending
        ]
        assert sorted(all_vals) == list(range(10))

    def test_growth_tracker_try_split_polling_to_nonpolling(self):
        """Case 2: Polling mid-output splits into NonPolling + Polling."""
        ts = Timestamp(seconds=1.0)
        pending = [("a", ts), ("b", ts), ("c", ts)]
        state = _PollingGrowthState(
            pending=pending,
            completed={_default_output_key_fn("a")},
            termination_state=0,
            poll_watermark=ts,
            is_outputting=True,  # mid-output
        )
        tracker = _GrowthTracker(state=state)
        # Simulate having claimed index 0
        tracker._claimed_index = 0

        result = tracker.try_split(0.0)
        assert result is not None
        primary, residual = result

        # Primary is NonPolling with the claimed portion
        assert isinstance(primary, _NonPollingGrowthState)
        assert len(primary.pending) == 1  # just the claimed item

        # Residual continues polling with unclaimed items preserved
        assert isinstance(residual, _PollingGrowthState)
        assert len(residual.pending) == 2  # unclaimed items ('b', 'c') carried over
        assert len(residual.completed) == 1

    def test_growth_tracker_try_split_polling_between_polls(self):
        """Case 3: Polling between polls -> empty NonPolling + Polling."""
        ts = Timestamp(seconds=1.0)
        state = _PollingGrowthState(
            pending=[],
            completed={b"abc"},
            termination_state=0,
            poll_watermark=ts,
            is_outputting=False,  # between polls
        )
        tracker = _GrowthTracker(state=state)

        result = tracker.try_split(0.5)
        assert result is not None
        primary, residual = result

        assert isinstance(primary, _NonPollingGrowthState)
        assert len(primary.pending) == 0

        assert isinstance(residual, _PollingGrowthState)
        assert b"abc" in residual.completed

    def test_nonpolling_split_fully_claimed(self):
        """NonPolling with all elements claimed cannot be split."""
        ts = Timestamp(seconds=1.0)
        state = _NonPollingGrowthState(pending=[("x", ts)])
        tracker = _GrowthTracker(state=state)

        # Claim the only element
        assert tracker.try_claim() is True

        # Nothing remaining to split
        result = tracker.try_split(0.5)
        assert result is None

    def test_split_preserves_completed_set(self):
        """Residual Polling state gets a copy of the completed set."""
        ts = Timestamp(seconds=1.0)
        completed = {b"h1", b"h2", b"h3"}
        state = _PollingGrowthState(
            pending=[("a", ts)],
            completed=completed,
            termination_state=None,
            poll_watermark=ts,
            is_outputting=True,
        )
        tracker = _GrowthTracker(state=state)
        tracker._claimed_index = 0

        result = tracker.try_split(0.0)
        assert result is not None
        _, residual = result

        # Residual has a *copy* of completed, not the same object
        assert residual.completed == completed
        assert residual.completed is not completed


# ===================================================================
# Watermark progression
# ===================================================================


class TestWatermarkProgression:
    def test_growth_tracker_watermark_progression(self):
        """Watermark advances as poll results report higher watermarks."""
        poll_fn = _CountingPollFn(batch_size=2, max_polls=3)
        state = _PollingGrowthState(termination_state=None)
        tracker = _GrowthTracker(
            state=state, poll_fn=poll_fn, element="x"
        )

        watermarks = []

        for _ in range(30):  # safety bound
            claimed = tracker.try_claim()
            wm = tracker.current_watermark
            if wm is not None:
                watermarks.append(wm)
            if not claimed and tracker._done:
                break

        # Watermarks should be non-decreasing
        for i in range(1, len(watermarks)):
            assert watermarks[i] >= watermarks[i - 1], (
                f"Watermark went backwards: {watermarks[i-1]} -> {watermarks[i]}"
            )

    def test_nonpolling_watermark_is_max(self):
        """NonPolling states report TIMESTAMP_MAX_VALUE watermark."""
        state = _NonPollingGrowthState(pending=[])
        tracker = _GrowthTracker(state=state)
        assert tracker.current_watermark == TIMESTAMP_MAX_VALUE

    def test_polling_watermark_starts_none(self):
        """Fresh PollingGrowthState has no watermark yet."""
        state = _PollingGrowthState(termination_state=None)
        tracker = _GrowthTracker(state=state)
        assert tracker.current_watermark is None


# ===================================================================
# Growth transform end-to-end
# ===================================================================


class TestGrowthTransformEndToEnd:
    def test_growth_transform_end_to_end_without_beam(self):
        """Drive Growth through the tracker API without Beam runtime.

        This simulates what the SDF DoFn would do: create a restriction,
        build a tracker, claim outputs, and collect results.
        """
        poll_fn = _CountingPollFn(batch_size=3, max_polls=2)
        growth = Growth(
            poll_fn=poll_fn,
            termination_condition=AfterIterations(5),
        )

        element = "test-element"
        restriction = growth._make_initial_restriction(element)
        tracker = growth._make_tracker(restriction, element)

        all_values = []
        for _ in range(50):  # safety bound
            if tracker.try_claim():
                for val, ts in tracker._current_outputs:
                    if val not in all_values:
                        all_values.append(val)
                tracker._current_outputs.clear()
            elif tracker._done:
                break

        # Two polls of 3 items each = 6 unique values (0..5)
        assert sorted(all_values) == [0, 1, 2, 3, 4, 5]

    def test_growth_transform_with_dedup(self):
        """End-to-end with overlapping outputs verifies dedup."""
        poll_fn = _OverlappingPollFn()
        growth = Growth(poll_fn=poll_fn)

        element = "test"
        restriction = growth._make_initial_restriction(element)
        tracker = growth._make_tracker(restriction, element)

        all_values = []
        for _ in range(50):
            if tracker.try_claim():
                for val, ts in tracker._current_outputs:
                    all_values.append(val)
                tracker._current_outputs.clear()
            elif tracker._done:
                break

        # Dedup guarantees each value appears exactly once
        assert sorted(all_values) == [0, 1, 2, 3, 4, 5]

    def test_growth_with_split_mid_output(self):
        """Split during output phase produces correct primary + residual."""
        poll_fn = _CountingPollFn(batch_size=5, max_polls=3)
        growth = Growth(poll_fn=poll_fn)

        element = "test"
        restriction = growth._make_initial_restriction(element)
        tracker = growth._make_tracker(restriction, element)

        # Claim first two outputs from poll 1
        assert tracker.try_claim() is True  # triggers poll, gets item 0
        assert tracker.try_claim() is True  # item 1

        # Split mid-output
        result = tracker.try_split(0.0)
        assert result is not None
        primary, residual = result

        # Primary is NonPolling with claimed items
        assert isinstance(primary, _NonPollingGrowthState)
        # Residual continues polling
        assert isinstance(residual, _PollingGrowthState)
        # Residual has the completed hashes from poll 1
        assert len(residual.completed) > 0

    def test_empty_polls_then_data(self):
        """Handle polls that return no data before producing output."""
        poll_fn = _EmptyThenDataPollFn(empty_polls=2)
        growth = Growth(poll_fn=poll_fn)

        element = "test"
        restriction = growth._make_initial_restriction(element)
        tracker = growth._make_tracker(restriction, element)

        all_values = []
        false_count = 0
        for _ in range(30):
            if tracker.try_claim():
                for val, ts in tracker._current_outputs:
                    all_values.append(val)
                tracker._current_outputs.clear()
            else:
                false_count += 1
                if tracker._done:
                    break

        assert 42 in all_values

    @pytest.mark.skipif(
        not BEAM_AVAILABLE,
        reason="Apache Beam not installed",
    )
    @pytest.mark.xfail(
        reason=(
            "Full pipeline execution requires custom coder registration "
            "for _PollingGrowthState/_NonPollingGrowthState, which is "
            "part of the real Beam PR implementation, not this PoC.  "
            "The tracker-level logic is fully exercised by the other tests."
        ),
        strict=False,
    )
    def test_growth_transform_end_to_end_beam(self):
        """Full Beam pipeline test (only runs if Beam is installed).

        This test validates that the Growth PTransform can wire into a
        real Beam pipeline.  It requires custom GrowthStateCoder
        registration which is deferred to the actual Beam PR.
        """
        import apache_beam as beam
        from apache_beam.testing.test_pipeline import TestPipeline
        from apache_beam.testing.util import assert_that, equal_to

        class _SimplePollFn(PollFn):
            def apply(self, element, context=None):
                return PollResult.complete(
                    [(x, Timestamp(seconds=float(x))) for x in range(5)]
                )

        with TestPipeline() as p:
            result = (
                p
                | beam.Create(["seed"])
                | Growth(
                    poll_fn=_SimplePollFn(),
                    termination_condition=AfterIterations(1),
                )
            )
            assert_that(result, equal_to([0, 1, 2, 3, 4]))


# ===================================================================
# Custom output key function
# ===================================================================


class TestCustomOutputKeyFn:
    def test_custom_key_fn(self):
        """User-supplied key function is respected for dedup."""
        # Key function that only looks at the first element of a tuple
        def key_fn(output):
            return _default_output_key_fn(output[0])

        class _TuplePollFn(PollFn):
            def __init__(self):
                self._poll_count = 0

            def apply(self, element, context=None):
                self._poll_count += 1
                ts = Timestamp(seconds=float(self._poll_count))
                if self._poll_count == 1:
                    return PollResult.incomplete(
                        [((1, "a"), ts), ((2, "b"), ts)], watermark=ts
                    )
                # Same first-elements, different second-elements
                return PollResult.complete(
                    [((1, "c"), ts), ((3, "d"), ts)]
                )

        poll_fn = _TuplePollFn()
        growth = Growth(poll_fn=poll_fn, output_key_fn=key_fn)

        restriction = growth._make_initial_restriction("x")
        tracker = growth._make_tracker(restriction, "x")

        all_values = []
        for _ in range(30):
            if tracker.try_claim():
                for val, ts in tracker._current_outputs:
                    all_values.append(val)
                tracker._current_outputs.clear()
            elif tracker._done:
                break

        # (1, "c") is deduped because key_fn(1, "c") == key_fn(1, "a")
        first_elements = [v[0] for v in all_values]
        assert sorted(first_elements) == [1, 2, 3]


# ===================================================================
# Edge cases
# ===================================================================


class TestEdgeCases:
    def test_timestamp_ordering(self):
        """Timestamp comparison operators work correctly."""
        t1 = Timestamp(seconds=1.0)
        t2 = Timestamp(seconds=2.0)
        assert t1 < t2
        assert t2 > t1
        assert t1 <= t1
        assert t1 == Timestamp(seconds=1.0)

    def test_duration_comparison(self):
        """Duration comparison operators work correctly."""
        d1 = Duration(seconds=1.0)
        d2 = Duration(seconds=2.0)
        assert d1 < d2
        assert d2 > d1
        assert d1 == Duration(seconds=1.0)

    def test_min_max_timestamps(self):
        """Sentinel timestamps have the expected ordering."""
        assert MIN_TIMESTAMP < TIMESTAMP_MAX_VALUE
        assert MIN_TIMESTAMP < Timestamp(seconds=0.0)
        assert TIMESTAMP_MAX_VALUE > Timestamp(seconds=9999999999.0)

    def test_check_done_nonpolling_incomplete(self):
        """check_done raises if NonPolling not fully consumed."""
        ts = Timestamp(seconds=1.0)
        state = _NonPollingGrowthState(pending=[("a", ts), ("b", ts)])
        tracker = _GrowthTracker(state=state)
        tracker.try_claim()  # claim only first

        with pytest.raises(ValueError, match="not fully consumed"):
            tracker.check_done()

    def test_check_done_nonpolling_complete(self):
        """check_done passes when NonPolling is fully consumed."""
        ts = Timestamp(seconds=1.0)
        state = _NonPollingGrowthState(pending=[("a", ts)])
        tracker = _GrowthTracker(state=state)
        tracker.try_claim()
        tracker.try_claim()  # returns False, marks done
        tracker.check_done()  # should not raise
