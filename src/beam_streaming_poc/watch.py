"""
Watch transform for Apache Beam Python SDK.

Ports the Java Watch.java (~1,300 lines) to Python: a generic polling
transform that deduplicates outputs across polls using content hashing,
checkpoints dedup state in the restriction, and supports composable
termination conditions.

Design follows the proposal for Apache Beam Issue #21521.

Key concepts:
  - PollFn: user-supplied function that polls an external system
  - PollResult: outputs + watermark + completion flag from one poll
  - TerminationCondition: composable policy for when to stop polling
  - GrowthState hierarchy:
      _PollingGrowthState  -- active polling, unbounded
      _NonPollingGrowthState -- bounded replay after split
  - _GrowthTracker: RestrictionTracker with three-case trySplit()
  - Growth: PTransform that wires the SDF DoFn
"""

from __future__ import annotations

import abc
import copy
import hashlib
import time
from dataclasses import dataclass, field
from typing import (
    Any,
    Callable,
    Generic,
    List,
    Optional,
    Set,
    Tuple,
    TypeVar,
)

# ---------------------------------------------------------------------------
# Minimal Beam shim layer
#
# When running inside an actual Beam environment, these are imported from
# apache_beam.  For standalone PoC testing we provide thin stand-ins so that
# the module is importable and testable without a full Beam install.
# ---------------------------------------------------------------------------

try:
    from apache_beam import DoFn, PTransform
    from apache_beam.io.restriction_trackers import RestrictionTracker
    from apache_beam.transforms.core import ProcessContinuation
    from apache_beam.utils.timestamp import Duration, Timestamp

    BEAM_AVAILABLE = True
except ImportError:
    BEAM_AVAILABLE = False

    # ---- lightweight stand-ins ----

    class Timestamp:  # type: ignore[no-redef]
        """Minimal Beam Timestamp stand-in (microsecond precision)."""

        def __init__(self, seconds: float = 0.0):
            self._micros = int(seconds * 1_000_000)

        @property
        def micros(self) -> int:
            return self._micros

        def __eq__(self, other: object) -> bool:
            if isinstance(other, Timestamp):
                return self._micros == other._micros
            return NotImplemented

        def __lt__(self, other: Timestamp) -> bool:
            return self._micros < other._micros

        def __le__(self, other: Timestamp) -> bool:
            return self._micros <= other._micros

        def __gt__(self, other: Timestamp) -> bool:
            return self._micros > other._micros

        def __ge__(self, other: Timestamp) -> bool:
            return self._micros >= other._micros

        def __sub__(self, other: Timestamp) -> Duration:
            return Duration(micros=self._micros - other._micros)

        def __hash__(self) -> int:
            return hash(self._micros)

        def __repr__(self) -> str:
            return f"Timestamp(seconds={self._micros / 1_000_000})"

        @staticmethod
        def now() -> Timestamp:
            return Timestamp(seconds=time.time())

    class Duration:  # type: ignore[no-redef]
        """Minimal Beam Duration stand-in."""

        def __init__(
            self,
            seconds: float = 0.0,
            micros: Optional[int] = None,
        ):
            if micros is not None:
                self._micros = micros
            else:
                self._micros = int(seconds * 1_000_000)

        @property
        def micros(self) -> int:
            return self._micros

        def __eq__(self, other: object) -> bool:
            if isinstance(other, Duration):
                return self._micros == other._micros
            return NotImplemented

        def __le__(self, other: Duration) -> bool:
            return self._micros <= other._micros

        def __ge__(self, other: Duration) -> bool:
            return self._micros >= other._micros

        def __lt__(self, other: Duration) -> bool:
            return self._micros < other._micros

        def __gt__(self, other: Duration) -> bool:
            return self._micros > other._micros

        def __repr__(self) -> str:
            return f"Duration(seconds={self._micros / 1_000_000})"

    class RestrictionTracker:  # type: ignore[no-redef]
        """Minimal RestrictionTracker stand-in."""

        def current_restriction(self) -> Any:
            raise NotImplementedError

        def try_claim(self, position: Any) -> bool:
            raise NotImplementedError

        def try_split(self, fraction_of_remainder: float) -> Optional[tuple]:
            raise NotImplementedError

        def check_done(self) -> None:
            pass

    class DoFn:  # type: ignore[no-redef]
        pass

    class PTransform:  # type: ignore[no-redef]
        pass

    class ProcessContinuation:  # type: ignore[no-redef]
        @staticmethod
        def resume(resume_delay: Optional[Duration] = None) -> ProcessContinuation:
            return ProcessContinuation()


# Sentinel timestamps matching Beam conventions
MIN_TIMESTAMP = Timestamp(seconds=-62135596800)  # 0001-01-01T00:00:00Z
TIMESTAMP_MAX_VALUE = Timestamp(seconds=253402300799)  # 9999-12-31T23:59:59Z

# ---------------------------------------------------------------------------
# Type variables
# ---------------------------------------------------------------------------
InputT = TypeVar("InputT")
OutputT = TypeVar("OutputT")
StateT = TypeVar("StateT")
KeyT = TypeVar("KeyT")

# ---------------------------------------------------------------------------
# PollResult
# ---------------------------------------------------------------------------


@dataclass
class PollResult(Generic[OutputT]):
    """Result of a single poll invocation.

    Each output is a ``(value, timestamp)`` pair. *watermark* is the
    minimum timestamp guaranteed to have been seen -- the runner uses it
    to advance the output watermark of downstream transforms.

    *is_complete* signals that no further polls are necessary for this
    input element (the source has been fully consumed).
    """

    outputs: List[Tuple[OutputT, Timestamp]]
    watermark: Optional[Timestamp] = None
    is_complete: bool = False

    # -- factory helpers (match Java Watch.PollResult) --

    @staticmethod
    def incomplete(
        outputs: List[Tuple[OutputT, Timestamp]],
        watermark: Optional[Timestamp] = None,
    ) -> PollResult[OutputT]:
        """Create a poll result indicating more data may arrive."""
        return PollResult(
            outputs=outputs,
            watermark=watermark,
            is_complete=False,
        )

    @staticmethod
    def complete(
        outputs: List[Tuple[OutputT, Timestamp]],
    ) -> PollResult[OutputT]:
        """Create a poll result indicating no more data will arrive."""
        return PollResult(
            outputs=outputs,
            watermark=TIMESTAMP_MAX_VALUE,
            is_complete=True,
        )


# ---------------------------------------------------------------------------
# PollFn
# ---------------------------------------------------------------------------


class PollFn(Generic[InputT, OutputT], abc.ABC):
    """User-supplied function that polls an external system.

    Subclass this and implement :meth:`apply`.
    """

    @abc.abstractmethod
    def apply(
        self, element: InputT, context: Any = None
    ) -> PollResult[OutputT]:
        """Poll for new outputs given *element*.

        *context* is reserved for future use (e.g. side inputs).
        """
        ...


# ---------------------------------------------------------------------------
# TerminationCondition hierarchy
# ---------------------------------------------------------------------------


class TerminationCondition(Generic[InputT, StateT], abc.ABC):
    """Policy that decides when polling should stop for a given element.

    A condition is a small state machine:
      1. ``initial_state()`` -> seed state
      2. ``on_poll(state, poll_result)`` -> updated state (called after each poll)
      3. ``can_stop(state)`` -> bool

    Conditions are composable via :meth:`and_then`.
    """

    @abc.abstractmethod
    def initial_state(self) -> StateT:
        ...

    @abc.abstractmethod
    def on_poll(self, state: StateT, poll_result: PollResult) -> StateT:
        ...

    @abc.abstractmethod
    def can_stop(self, state: StateT) -> bool:
        ...

    # -- composition --

    def and_then(
        self, other: TerminationCondition
    ) -> TerminationCondition:
        """Return a condition that requires *both* ``self`` AND ``other``."""
        return _BothTermination(self, other)


class _BothTermination(TerminationCondition):
    """Composed condition: both inner conditions must agree to stop."""

    def __init__(
        self,
        first: TerminationCondition,
        second: TerminationCondition,
    ):
        self._first = first
        self._second = second

    def initial_state(self) -> tuple:
        return (self._first.initial_state(), self._second.initial_state())

    def on_poll(self, state: tuple, poll_result: PollResult) -> tuple:
        s1, s2 = state
        return (
            self._first.on_poll(s1, poll_result),
            self._second.on_poll(s2, poll_result),
        )

    def can_stop(self, state: tuple) -> bool:
        s1, s2 = state
        return self._first.can_stop(s1) and self._second.can_stop(s2)


# ---------------------------------------------------------------------------
# Built-in termination conditions
# ---------------------------------------------------------------------------


class Never(TerminationCondition):
    """Never stop polling (run forever)."""

    def initial_state(self) -> None:
        return None

    def on_poll(self, state: None, poll_result: PollResult) -> None:
        return None

    def can_stop(self, state: None) -> bool:
        return False


class AfterTotalOf(TerminationCondition):
    """Stop after *duration* has elapsed since the first poll.

    State is the wall-clock timestamp of the first poll (or ``None``
    if no poll has happened yet).
    """

    def __init__(self, duration: Duration):
        self._duration = duration

    def initial_state(self) -> Optional[float]:
        return None  # wall-clock seconds of first poll, or None

    def on_poll(
        self, state: Optional[float], poll_result: PollResult
    ) -> float:
        if state is None:
            return time.time()
        return state

    def can_stop(self, state: Optional[float]) -> bool:
        if state is None:
            return False
        elapsed_micros = int((time.time() - state) * 1_000_000)
        return elapsed_micros >= self._duration.micros


class AfterTimeSinceNewOutput(TerminationCondition):
    """Stop if no *new* (previously unseen) output has appeared for *duration*.

    State is the wall-clock time of the last poll that produced at least
    one new output, or ``None`` before the first poll.
    """

    def __init__(self, duration: Duration):
        self._duration = duration

    def initial_state(self) -> Optional[float]:
        return None

    def on_poll(
        self, state: Optional[float], poll_result: PollResult
    ) -> float:
        # The caller is responsible for filtering already-seen outputs
        # before calling on_poll.  If the PollResult has outputs, treat
        # them as "new".
        if poll_result.outputs:
            return time.time()
        if state is None:
            return time.time()
        return state

    def can_stop(self, state: Optional[float]) -> bool:
        if state is None:
            return False
        elapsed_micros = int((time.time() - state) * 1_000_000)
        return elapsed_micros >= self._duration.micros


class AfterIterations(TerminationCondition):
    """Stop after *n* poll iterations."""

    def __init__(self, n: int):
        self._max = n

    def initial_state(self) -> int:
        return 0

    def on_poll(self, state: int, poll_result: PollResult) -> int:
        return state + 1

    def can_stop(self, state: int) -> bool:
        return state >= self._max


# ---------------------------------------------------------------------------
# Output key function (for dedup)
# ---------------------------------------------------------------------------

def _default_output_key_fn(output: Any) -> bytes:
    """Hash an output for dedup.  Uses SHA-256 over the repr.

    In a production Beam port this would use Murmur3-128 via mmh3
    for speed and Java compat, but SHA-256 is stdlib-only.
    """
    # We hash the repr rather than pickle to avoid non-deterministic
    # pickle output across invocations.  For complex objects the user
    # should supply a custom key function.
    return hashlib.sha256(repr(output).encode("utf-8")).digest()


# ---------------------------------------------------------------------------
# GrowthState hierarchy
# ---------------------------------------------------------------------------


@dataclass
class _PollingGrowthState(Generic[OutputT]):
    """Active polling state -- unbounded.

    Fields:
      pending: outputs from the most recent poll that have not yet been
               claimed (already deduplicated against *completed*).
      completed: set of hash digests of all outputs ever emitted.
      termination_state: opaque state managed by the TerminationCondition.
      poll_watermark: watermark from the most recent PollResult.
      is_outputting: True while we are replaying *pending* before the
                     next poll.
    """

    pending: List[Tuple[OutputT, Timestamp]] = field(default_factory=list)
    completed: Set[bytes] = field(default_factory=set)
    termination_state: Any = None
    poll_watermark: Optional[Timestamp] = None
    is_outputting: bool = False


@dataclass
class _NonPollingGrowthState(Generic[OutputT]):
    """Bounded replay state after a split -- finite outputs only.

    After a checkpoint split the primary restriction becomes a
    NonPolling state that simply replays its *pending* list and then
    finishes.
    """

    pending: List[Tuple[OutputT, Timestamp]] = field(default_factory=list)


# ---------------------------------------------------------------------------
# _GrowthTracker
# ---------------------------------------------------------------------------


class _GrowthTracker(RestrictionTracker, Generic[OutputT]):
    """RestrictionTracker for the Watch transform.

    The tracker wraps either a ``_PollingGrowthState`` (unbounded) or a
    ``_NonPollingGrowthState`` (bounded replay).  The three-case
    ``try_split()`` logic follows Java ``Watch.GrowthTracker``.

    *poll_fn* and *element* are needed so that ``try_claim`` can invoke
    the poll function when the state is in polling mode.

    *output_key_fn* converts an output value to a ``bytes`` digest for
    deduplication.  The default hashes via SHA-256.

    *termination_condition* is the optional condition that can end polling.
    """

    def __init__(
        self,
        state: Any,  # _PollingGrowthState | _NonPollingGrowthState
        poll_fn: Optional[PollFn] = None,
        element: Any = None,
        output_key_fn: Callable[[Any], bytes] = _default_output_key_fn,
        termination_condition: Optional[TerminationCondition] = None,
    ):
        self._state = state
        self._poll_fn = poll_fn
        self._element = element
        self._output_key_fn = output_key_fn
        self._termination_condition = termination_condition
        self._claimed_index: int = -1
        # Accumulates new outputs yielded to the caller during the
        # current bundle (used by the DoFn process method).
        self._current_outputs: List[Tuple[OutputT, Timestamp]] = []
        self._done = False
        # Set when the PollFn declares is_complete -- prevents re-polling
        # after the final batch of outputs has been drained.
        self._poll_complete = False

    # ---- properties -------------------------------------------------------

    def current_restriction(self) -> Any:
        return self._state

    @property
    def current_watermark(self) -> Optional[Timestamp]:
        """Return the poll watermark (only meaningful for PollingGrowthState)."""
        if isinstance(self._state, _PollingGrowthState):
            return self._state.poll_watermark
        return TIMESTAMP_MAX_VALUE  # bounded replay is always "done"

    # ---- try_claim --------------------------------------------------------

    def try_claim(self, position: Any = None) -> bool:
        """Claim the next output or trigger a new poll.

        For ``_NonPollingGrowthState``: iterate through *pending* by index.
        For ``_PollingGrowthState``:
          - If *is_outputting*, iterate through *pending* by index.
          - Otherwise, execute a poll via the PollFn, deduplicate, and
            switch to outputting mode.

        Returns True if there is a new output available in
        ``self._current_outputs``.
        """
        if self._done:
            return False

        # --- NonPolling (bounded replay) ---
        if isinstance(self._state, _NonPollingGrowthState):
            next_idx = self._claimed_index + 1
            if next_idx < len(self._state.pending):
                self._claimed_index = next_idx
                output_pair = self._state.pending[next_idx]
                self._current_outputs.append(output_pair)
                return True
            self._done = True
            return False

        # --- PollingGrowthState ---
        polling: _PollingGrowthState = self._state

        if polling.is_outputting:
            next_idx = self._claimed_index + 1
            if next_idx < len(polling.pending):
                self._claimed_index = next_idx
                output_pair = polling.pending[next_idx]
                self._current_outputs.append(output_pair)
                return True
            # Finished outputting the current batch
            polling.is_outputting = False
            self._claimed_index = -1
            # If the PollFn declared complete, we're done
            if self._poll_complete:
                self._done = True
                return False
            # Check termination
            if self._termination_condition and self._termination_condition.can_stop(
                polling.termination_state
            ):
                self._done = True
                return False
            return False  # signal caller to re-invoke for next poll

        # --- Poll phase ---
        if self._poll_fn is None:
            # No poll function -- cannot poll (test-only state).
            self._done = True
            return False

        poll_result = self._poll_fn.apply(self._element)

        # Deduplicate
        new_outputs: List[Tuple[OutputT, Timestamp]] = []
        for value, ts in poll_result.outputs:
            h = self._output_key_fn(value)
            if h not in polling.completed:
                polling.completed.add(h)
                new_outputs.append((value, ts))

        # Update watermark from poll result
        if poll_result.watermark is not None:
            if (
                polling.poll_watermark is None
                or poll_result.watermark > polling.poll_watermark
            ):
                polling.poll_watermark = poll_result.watermark

        # Update termination state (pass only *new* outputs)
        if self._termination_condition:
            filtered_result = PollResult(
                outputs=new_outputs,
                watermark=poll_result.watermark,
                is_complete=poll_result.is_complete,
            )
            polling.termination_state = self._termination_condition.on_poll(
                polling.termination_state, filtered_result
            )

        if poll_result.is_complete:
            # Source declared complete -- output remaining new items then stop.
            self._poll_complete = True
            polling.pending = new_outputs
            polling.is_outputting = True
            self._claimed_index = -1
            if new_outputs:
                self._claimed_index = 0
                self._current_outputs.append(new_outputs[0])
                return True
            self._done = True
            return False

        if new_outputs:
            polling.pending = new_outputs
            polling.is_outputting = True
            self._claimed_index = 0
            self._current_outputs.append(new_outputs[0])
            return True

        # No new outputs this poll -- check termination
        if self._termination_condition and self._termination_condition.can_stop(
            polling.termination_state
        ):
            self._done = True
            return False

        # Nothing new but not done -- caller should resume later
        return False

    # ---- try_split --------------------------------------------------------

    def try_split(
        self, fraction_of_remainder: float
    ) -> Optional[Tuple[Any, Any]]:
        """Three-case split following Java GrowthTracker.trySplit().

        Case 1 -- NonPolling: split the pending list by index.
        Case 2 -- Polling, is_outputting: primary = NonPolling with
                  remaining pending, residual = Polling (continues).
        Case 3 -- Polling, between polls: primary = empty NonPolling,
                  residual = current Polling state.

        Returns ``(primary, residual)`` or ``None`` if unsplittable.
        """

        # ---- Case 1: NonPolling (bounded replay) ----
        if isinstance(self._state, _NonPollingGrowthState):
            total = len(self._state.pending)
            remaining = total - (self._claimed_index + 1)
            if remaining <= 0:
                return None
            split_offset = max(
                1, int(fraction_of_remainder * remaining)
            )
            split_point = self._claimed_index + 1 + split_offset
            split_point = min(split_point, total)

            primary = _NonPollingGrowthState(
                pending=list(self._state.pending[:split_point]),
            )
            residual = _NonPollingGrowthState(
                pending=list(self._state.pending[split_point:]),
            )
            self._state = primary
            return (primary, residual)

        # ---- Polling state ----
        polling: _PollingGrowthState = self._state

        if polling.is_outputting:
            # Case 2: mid-output -- primary gets claimed prefix as
            # NonPolling, residual continues Polling with unclaimed items.
            split_point = self._claimed_index + 1
            primary = _NonPollingGrowthState(
                pending=list(polling.pending[:split_point]),
            )
            residual = _PollingGrowthState(
                pending=list(polling.pending[split_point:]),
                completed=set(polling.completed),  # copy
                termination_state=copy.deepcopy(polling.termination_state),
                poll_watermark=polling.poll_watermark,
                is_outputting=bool(polling.pending[split_point:]),
            )
            self._state = primary
            self._done = (self._claimed_index + 1 >= len(primary.pending))
            return (primary, residual)

        # Case 3: between polls -- primary is empty NonPolling,
        # residual is the full Polling state.
        primary = _NonPollingGrowthState(pending=[])
        residual = _PollingGrowthState(
            pending=list(polling.pending),
            completed=set(polling.completed),
            termination_state=copy.deepcopy(polling.termination_state),
            poll_watermark=polling.poll_watermark,
            is_outputting=polling.is_outputting,
        )
        self._state = primary
        self._done = True
        return (primary, residual)

    # ---- check_done -------------------------------------------------------

    def check_done(self) -> None:
        """Verify the restriction has been fully consumed.

        Only meaningful for NonPolling (bounded).  Polling restrictions
        are unbounded and checked via ProcessContinuation.
        """
        if isinstance(self._state, _NonPollingGrowthState):
            if self._claimed_index + 1 < len(self._state.pending):
                raise ValueError(
                    f"NonPollingGrowthState not fully consumed: "
                    f"claimed {self._claimed_index + 1} of "
                    f"{len(self._state.pending)}"
                )


# ---------------------------------------------------------------------------
# Growth PTransform
# ---------------------------------------------------------------------------


class Growth(PTransform if BEAM_AVAILABLE else object):  # type: ignore[misc]
    """Watch.Growth -- poll an external system with dedup and checkpointing.

    Usage (with real Beam)::

        class MyPollFn(PollFn):
            def apply(self, pattern, context=None):
                items = external_list(pattern)
                return PollResult.incomplete(
                    [(item, Timestamp.now()) for item in items],
                    watermark=Timestamp.now(),
                )

        results = (
            pipeline
            | beam.Create(["my-pattern"])
            | Growth(
                poll_fn=MyPollFn(),
                poll_interval=Duration(seconds=10),
                termination_condition=AfterIterations(100),
            )
        )

    Without Beam installed, you can still use the tracker directly for
    unit testing.
    """

    def __init__(
        self,
        poll_fn: PollFn,
        poll_interval: Duration = Duration(seconds=5),
        termination_condition: Optional[TerminationCondition] = None,
        output_key_fn: Callable[[Any], bytes] = _default_output_key_fn,
    ):
        if BEAM_AVAILABLE:
            super().__init__()
        self._poll_fn = poll_fn
        self._poll_interval = poll_interval
        self._termination_condition = termination_condition or Never()
        self._output_key_fn = output_key_fn

    def _make_initial_restriction(self, element: Any) -> _PollingGrowthState:
        """Build the initial polling restriction for *element*."""
        return _PollingGrowthState(
            pending=[],
            completed=set(),
            termination_state=self._termination_condition.initial_state(),
            poll_watermark=None,
            is_outputting=False,
        )

    def _make_tracker(
        self, restriction: Any, element: Any
    ) -> _GrowthTracker:
        """Build a GrowthTracker for *restriction*."""
        return _GrowthTracker(
            state=restriction,
            poll_fn=self._poll_fn,
            element=element,
            output_key_fn=self._output_key_fn,
            termination_condition=self._termination_condition,
        )

    if BEAM_AVAILABLE:

        def expand(self, pcoll):
            """Wire up the SDF DoFn inside a real Beam pipeline."""
            from apache_beam import ParDo

            return pcoll | ParDo(
                _WatchGrowthDoFn(
                    poll_fn=self._poll_fn,
                    poll_interval=self._poll_interval,
                    termination_condition=self._termination_condition,
                    output_key_fn=self._output_key_fn,
                )
            )


# ---------------------------------------------------------------------------
# SDF DoFn (only defined when Beam is available)
# ---------------------------------------------------------------------------

if BEAM_AVAILABLE:

    class _WatchGrowthDoFn(DoFn):
        """SplittableDoFn that drives the GrowthTracker.

        NOTE: This is a PoC skeleton.  Full Beam SDF integration requires
        proper restriction provider registration, coder registration for
        _PollingGrowthState / _NonPollingGrowthState, and watermark
        estimator wiring.  The tracker-level logic (the core of the
        proposal) is fully exercised by the non-Beam tests.
        """

        def __init__(
            self,
            poll_fn: PollFn,
            poll_interval: Duration,
            termination_condition: TerminationCondition,
            output_key_fn: Callable[[Any], bytes],
        ):
            self._poll_fn = poll_fn
            self._poll_interval = poll_interval
            self._termination_condition = termination_condition
            self._output_key_fn = output_key_fn

        def initial_restriction(self, element):
            return _PollingGrowthState(
                pending=[],
                completed=set(),
                termination_state=self._termination_condition.initial_state(),
                poll_watermark=None,
                is_outputting=False,
            )

        def create_tracker(self, restriction):
            return _GrowthTracker(
                state=restriction,
                poll_fn=self._poll_fn,
                element=None,  # set in process()
                output_key_fn=self._output_key_fn,
                termination_condition=self._termination_condition,
            )

        def restriction_size(self, element, restriction):
            """Return an estimate of remaining work.

            NonPolling: number of pending outputs.
            Polling: 1.0 (unbounded -- always has work).
            """
            if isinstance(restriction, _NonPollingGrowthState):
                return float(len(restriction.pending))
            return 1.0

        def split(self, element, restriction):
            """Yield initial sub-restrictions.  For polling there is only one."""
            yield restriction

        def process(
            self,
            element,
            restriction_tracker=DoFn.RestrictionParam(),
        ):
            tracker: _GrowthTracker = restriction_tracker
            tracker._element = element

            while tracker.try_claim():
                for value, ts in tracker._current_outputs:
                    yield value
                tracker._current_outputs.clear()

            # If the restriction is still polling and not terminated, resume later
            if (isinstance(tracker.current_restriction(), _PollingGrowthState)
                    and not tracker._done):
                return ProcessContinuation.resume(
                    resume_delay=self._poll_interval
                )
            # Otherwise: terminated or NonPolling — stop
