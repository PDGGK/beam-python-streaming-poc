"""
UnboundedSource SDF wrapper for Apache Beam Python SDK.

Mirrors the semantics of Java's Read.UnboundedSourceAsSDFWrapperFn:
- CheckpointMark finalization is deferred to bundle commit (NOT called in trySplit)
- trySplit: primary = EmptyUnboundedSource (done), residual = current with checkpoint
- process() emits (value, record_id, timestamp) tuples, returns stop() for empty source
- ManualWatermarkEstimator for watermark propagation
- ProcessContinuation.resume() for re-invocation on live sources
"""

from __future__ import annotations

import logging
import time
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Generic, List, Optional, Tuple, TypeVar

logger = logging.getLogger(__name__)

# --------------------------------------------------------------------------- #
# Conditional Beam imports -- allow unit tests without Beam installed          #
# --------------------------------------------------------------------------- #
try:
    import apache_beam as beam
    from apache_beam import DoFn
    from apache_beam.io.iobase import RestrictionTracker
    from apache_beam.transforms.core import RestrictionProvider
    from apache_beam.utils.timestamp import Timestamp

    _BEAM_AVAILABLE = True
except ImportError:
    _BEAM_AVAILABLE = False

    # Minimal stubs so the module can be imported and tested in isolation.
    class DoFn:  # type: ignore[no-redef]
        """Stub for apache_beam.DoFn."""

        class RestrictionParam:
            pass

        class WatermarkEstimatorParam:
            pass

        class BundleFinalizerParam:
            pass

    class RestrictionTracker:  # type: ignore[no-redef]
        """Stub for apache_beam RestrictionTracker."""

        def current_restriction(self):
            raise NotImplementedError

        def try_claim(self, position):
            raise NotImplementedError

        def try_split(self, fraction_of_remainder):
            raise NotImplementedError

        def check_done(self):
            raise NotImplementedError

    class Timestamp:  # type: ignore[no-redef]
        """Stub for apache_beam Timestamp."""

        def __init__(self, seconds=0):
            self.seconds = seconds

        @classmethod
        def of(cls, seconds):
            return cls(seconds=seconds)


T = TypeVar("T")
CheckpointT = TypeVar("CheckpointT", bound="CheckpointMark")

# Sentinel timestamps matching Java BoundedWindow constants
TIMESTAMP_MIN_VALUE = datetime(1, 1, 1, tzinfo=timezone.utc)
TIMESTAMP_MAX_VALUE = datetime(9999, 12, 31, 23, 59, 59, tzinfo=timezone.utc)

# =========================================================================== #
#  ABCs: CheckpointMark / UnboundedReader / UnboundedSource                   #
# =========================================================================== #


class CheckpointMark(ABC):
    """
    Marker for the progress/state of an UnboundedReader.

    Semantics (from Java):
    - finalize_checkpoint() is called by the system *after* the checkpoint
      and all associated records have been durably committed.
    - Finalization is best-effort; it may never be called.
    - It may be called from any thread, possibly concurrently with the reader.
    """

    @abstractmethod
    def finalize_checkpoint(self) -> None:
        """Signal that this checkpoint has been committed."""


class NoopCheckpointMark(CheckpointMark):
    """A checkpoint mark that does nothing when finalized."""

    def finalize_checkpoint(self) -> None:
        pass


NOOP_CHECKPOINT_MARK = NoopCheckpointMark()


class UnboundedReader(ABC, Generic[T]):
    """
    Reads an unbounded amount of input from an UnboundedSource.

    Lifecycle: start() is called exactly once, then advance() repeatedly.
    """

    @abstractmethod
    def start(self) -> bool:
        """
        Initialize and advance to the first record.

        Returns True if a record was read, False if no input currently available.
        start() is called exactly once per reader instance.
        """

    @abstractmethod
    def advance(self) -> bool:
        """
        Advance to the next valid record.

        Returns True if a record was read, False if no more input is
        currently available.
        """

    @abstractmethod
    def get_current(self) -> T:
        """Return the current record. Only valid after start()/advance() returned True."""

    @abstractmethod
    def get_current_timestamp(self) -> datetime:
        """Return the timestamp of the current record."""

    def get_current_record_id(self) -> bytes:
        """
        Return a unique identifier for the current record.

        Override if the source requires deduping. Default returns empty bytes.
        """
        return b""

    @abstractmethod
    def get_watermark(self) -> datetime:
        """
        Return a timestamp at or before the timestamps of all future elements.

        May be called after start()/advance() returned False,
        but not before start() has been called.
        """

    @abstractmethod
    def get_checkpoint_mark(self) -> CheckpointMark:
        """
        Return a CheckpointMark representing the reader's progress.

        The mark captures all elements read since the last checkpoint
        (or since the reader was created).
        """

    def close(self) -> None:
        """Release resources. Default is a no-op."""


class UnboundedSource(ABC, Generic[T, CheckpointT]):
    """
    A Source that reads an unbounded amount of input, supporting
    checkpointing, watermarks, and record IDs.
    """

    @abstractmethod
    def split(self, desired_num_splits: int) -> List["UnboundedSource[T, CheckpointT]"]:
        """
        Return a list of sub-sources for parallel reading.

        The list size should be close to desired_num_splits but need not match exactly.
        """

    @abstractmethod
    def create_reader(
        self, checkpoint: Optional[CheckpointT] = None
    ) -> UnboundedReader[T]:
        """Create a new reader, optionally resuming from *checkpoint*."""

    def requires_deduping(self) -> bool:
        """
        Whether this source requires explicit deduplication.

        Override to return True if the underlying data source can return
        the same record multiple times (e.g. pull-ack queuing systems).
        """
        return False


# =========================================================================== #
#  _EmptyUnboundedSource -- sentinel for "done" primary after split           #
# =========================================================================== #


class _EmptyUnboundedReader(UnboundedReader):
    """
    A reader that never produces any elements.

    Used by _EmptyUnboundedSource as the "done" marker after trySplit.
    Mirrors Java's EmptyUnboundedSource.EmptyUnboundedReader.
    """

    def __init__(self, checkpoint: Optional[CheckpointMark] = None) -> None:
        self._checkpoint = checkpoint

    def start(self) -> bool:
        return False

    def advance(self) -> bool:
        return False

    def get_current(self) -> Any:
        raise RuntimeError("get_current is never meant to be invoked on EmptyUnboundedReader")

    def get_current_timestamp(self) -> datetime:
        raise RuntimeError(
            "get_current_timestamp is never meant to be invoked on EmptyUnboundedReader"
        )

    def get_watermark(self) -> datetime:
        return TIMESTAMP_MAX_VALUE

    def get_checkpoint_mark(self) -> CheckpointMark:
        if self._checkpoint is not None:
            return self._checkpoint
        return NOOP_CHECKPOINT_MARK

    def close(self) -> None:
        pass


class _EmptyUnboundedSource(UnboundedSource):
    """
    Marker source representing a finished split.

    - split() raises (should never be called)
    - create_reader() returns an _EmptyUnboundedReader
    - Mirrors Java's EmptyUnboundedSource singleton pattern
    """

    _INSTANCE: Optional["_EmptyUnboundedSource"] = None

    @classmethod
    def instance(cls) -> "_EmptyUnboundedSource":
        if cls._INSTANCE is None:
            cls._INSTANCE = cls()
        return cls._INSTANCE

    def split(self, desired_num_splits: int):
        raise UnsupportedError("split is never meant to be invoked on _EmptyUnboundedSource")

    def create_reader(self, checkpoint=None) -> _EmptyUnboundedReader:
        return _EmptyUnboundedReader(checkpoint)

    def requires_deduping(self) -> bool:
        return False


class UnsupportedError(Exception):
    pass


# =========================================================================== #
#  Restriction dataclass                                                      #
# =========================================================================== #


@dataclass
class _SDFUnboundedSourceRestriction:
    """
    Mirrors Java UnboundedSourceRestriction<OutputT, CheckpointT>.

    Holds the triple (source, checkpoint, watermark) that fully describes
    the remaining work for an UnboundedSource split.
    """

    source: UnboundedSource
    checkpoint: Optional[CheckpointMark] = None
    watermark: datetime = field(default_factory=lambda: TIMESTAMP_MIN_VALUE)


# =========================================================================== #
#  Restriction Tracker                                                        #
# =========================================================================== #


class _SDFUnboundedSourceRestrictionTracker(RestrictionTracker):
    """
    Adapts the UnboundedSource/Reader API to the SDF RestrictionTracker contract.

    Key semantics (mirroring Java):
    - try_claim() lazily creates the reader, calls start() on first claim,
      advance() on subsequent claims. Returns True as long as the source is
      live; the output slot may be None when start()/advance() return False.
    - try_split(): primary becomes _EmptyUnboundedSource (done), residual
      carries the current restriction (source + checkpoint + watermark).
      Checkpoint finalization is NOT called here -- that is deferred to
      bundle commit via BundleFinalizer.
    - current_restriction() builds a fresh restriction from the reader state.
    """

    def __init__(self, restriction: _SDFUnboundedSourceRestriction) -> None:
        self._initial_restriction = restriction
        self._current_reader: Optional[UnboundedReader] = None
        self._reader_started = False
        self._claimed_something = False
        # After trySplit, the reader is replaced by an empty one
        self._is_done = isinstance(restriction.source, _EmptyUnboundedSource)

    # -- lazy reader init --------------------------------------------------- #

    def _ensure_reader(self) -> UnboundedReader:
        if self._current_reader is None:
            self._current_reader = self._initial_restriction.source.create_reader(
                self._initial_restriction.checkpoint
            )
        return self._current_reader

    # -- RestrictionTracker API --------------------------------------------- #

    def try_claim(self, position: Optional[list] = None) -> bool:
        """
        Advance the reader and populate *position* with the current value.

        *position* is a 1-element list used as an out-parameter (mirrors
        Java's ``UnboundedSourceValue<OutputT>[] out``).

        Returns True while the source is live (even if no record is available
        right now -- position[0] will be None in that case). Returns False
        only for _EmptyUnboundedSource readers.
        """
        reader = self._ensure_reader()

        if isinstance(reader, _EmptyUnboundedReader):
            return False

        if not self._reader_started:
            self._reader_started = True
            has_data = reader.start()
        else:
            has_data = reader.advance()

        if not has_data:
            if position is not None:
                position[0] = None
            return True

        # Pack the value + metadata into position[0]
        value_record = _UnboundedSourceValue(
            record_id=reader.get_current_record_id(),
            value=reader.get_current(),
            timestamp=reader.get_current_timestamp(),
            watermark=reader.get_watermark(),
        )
        if position is not None:
            position[0] = value_record
        self._claimed_something = True
        return True

    def current_restriction(self) -> _SDFUnboundedSourceRestriction:
        """
        Build a restriction reflecting the reader's current position.

        If the reader's watermark == TIMESTAMP_MAX_VALUE, the reader is
        treated as done and replaced by an _EmptyUnboundedReader (matching
        the Java semantics).
        """
        if self._current_reader is None or not self._reader_started:
            return self._initial_restriction

        reader = self._current_reader
        watermark = _clamp_timestamp(reader.get_watermark())

        # If watermark signals "done", swap to empty reader (Java lines 985-997)
        if (
            not isinstance(reader, _EmptyUnboundedReader)
            and watermark == TIMESTAMP_MAX_VALUE
        ):
            checkpoint = reader.get_checkpoint_mark()
            try:
                reader.close()
            except Exception:
                logger.warning("Failed to close UnboundedReader.", exc_info=True)
            self._current_reader = _EmptyUnboundedSource.instance().create_reader(checkpoint)
            reader = self._current_reader

        source: UnboundedSource
        if isinstance(reader, _EmptyUnboundedReader):
            source = _EmptyUnboundedSource.instance()
        else:
            source = self._initial_restriction.source

        return _SDFUnboundedSourceRestriction(
            source=source,
            checkpoint=reader.get_checkpoint_mark(),
            watermark=watermark,
        )

    def try_split(self, fraction_of_remainder: float):
        """
        Split: primary = EmptyUnboundedSource, residual = current with checkpoint.

        Returns (primary, residual) or None if we cannot split.

        From Java (lines 1006-1033):
        - Don't split if already an EmptyUnboundedSource
        - Don't split if reader hasn't started
        - Primary gets EmptyUnboundedSource with TIMESTAMP_MAX_VALUE
        - Residual gets current restriction (source + checkpoint + watermark)
        - Checkpoint finalization is NOT called here
        """
        current = self.current_restriction()

        if isinstance(current.source, _EmptyUnboundedSource):
            return None

        if not self._reader_started:
            return None

        primary = _SDFUnboundedSourceRestriction(
            source=_EmptyUnboundedSource.instance(),
            checkpoint=None,
            watermark=TIMESTAMP_MAX_VALUE,
        )
        residual = current

        # Replace current reader with empty (Java lines 1028-1031)
        self._current_reader = _EmptyUnboundedSource.instance().create_reader(
            current.checkpoint
        )

        return (primary, residual)

    def check_done(self) -> None:
        """Verify the tracker has been fully consumed (empty source)."""
        if not isinstance(self._current_reader, _EmptyUnboundedReader):
            raise IllegalStateError(
                "Expected all records to have been claimed but finished processing "
                "unbounded source while some records may have not been read."
            )

    def is_bounded(self) -> bool:
        return False


class IllegalStateError(Exception):
    pass


# =========================================================================== #
#  Value container returned through try_claim                                 #
# =========================================================================== #


@dataclass
class _UnboundedSourceValue:
    """
    POJO carrying the value + metadata from one reader record.

    Mirrors Java's UnboundedSourceValue<T>.
    """

    record_id: bytes
    value: Any
    timestamp: datetime
    watermark: datetime


# =========================================================================== #
#  SDF Wrapper DoFn                                                           #
# =========================================================================== #

# The default delay before resuming after a bundle with no new data
_DEFAULT_RESUME_DELAY_SECS = 1.0
_DEFAULT_BUNDLE_FINALIZATION_LIMIT_MINS = 10


def _clamp_timestamp(ts: datetime) -> datetime:
    """Clamp *ts* to [TIMESTAMP_MIN_VALUE, TIMESTAMP_MAX_VALUE]."""
    if ts < TIMESTAMP_MIN_VALUE:
        return TIMESTAMP_MIN_VALUE
    if ts > TIMESTAMP_MAX_VALUE:
        return TIMESTAMP_MAX_VALUE
    return ts


def _datetime_to_timestamp(dt: datetime):
    """Convert a datetime to a Beam Timestamp (or float seconds if Beam unavailable)."""
    if _BEAM_AVAILABLE:
        from apache_beam.utils.timestamp import Timestamp as _Timestamp

        epoch = datetime(1970, 1, 1, tzinfo=timezone.utc)
        delta = dt - epoch
        return _Timestamp(delta.total_seconds())
    return dt


if _BEAM_AVAILABLE:
    from apache_beam.transforms.core import DoFn as _BeamDoFn
    from apache_beam.transforms.core import ProcessContinuation
    from apache_beam.transforms.core import RestrictionProvider as _RestrictionProvider
    from apache_beam.transforms.core import WatermarkEstimatorProvider as _WatermarkEstimatorProvider
    from apache_beam.io.watermark_estimators import ManualWatermarkEstimator
    from apache_beam.utils.timestamp import Timestamp as _Timestamp

    class _UnboundedSourceRestrictionProvider(_RestrictionProvider):
        """RestrictionProvider for the UnboundedSource SDF wrapper.

        Provides initial_restriction, create_tracker, split, and restriction_size.
        """

        def initial_restriction(self, element: UnboundedSource):
            return _SDFUnboundedSourceRestriction(
                source=element,
                checkpoint=None,
                watermark=TIMESTAMP_MIN_VALUE,
            )

        def create_tracker(self, restriction):
            return _SDFUnboundedSourceRestrictionTracker(restriction)

        def split(self, element, restriction):
            # If empty source, no splits needed
            if isinstance(restriction.source, _EmptyUnboundedSource):
                return
            # If checkpoint is non-trivial, don't re-split
            if (
                restriction.checkpoint is not None
                and not isinstance(restriction.checkpoint, NoopCheckpointMark)
            ):
                yield restriction
                return
            try:
                for split_source in restriction.source.split(20):
                    yield _SDFUnboundedSourceRestriction(
                        source=split_source,
                        checkpoint=None,
                        watermark=restriction.watermark,
                    )
            except Exception:
                logger.warning("Exception while splitting source. Source not split.", exc_info=True)
                yield restriction

        def restriction_size(self, element, restriction):
            # Unbounded sources have unknown remaining work;
            # return 1.0 as a nominal size for the runner.
            if isinstance(restriction.source, _EmptyUnboundedSource):
                return 0.0
            return 1.0

    class _SDFUnboundedSourceWrapper(_BeamDoFn):
        """
        SplittableDoFn that wraps an UnboundedSource, mirroring
        Java Read.UnboundedSourceAsSDFWrapperFn.

        Usage::

            with beam.Pipeline() as p:
                sources = p | beam.Create([my_unbounded_source])
                records = sources | beam.ParDo(
                    _SDFUnboundedSourceWrapper()
                )

        The DoFn uses:
        - _UnboundedSourceRestrictionProvider for restriction management
        - ManualWatermarkEstimator for watermark propagation
        - ProcessContinuation.resume() for re-invocation on live sources
        - BundleFinalizer for deferred checkpoint finalization
        """

        def __init__(self, resume_delay_secs: float = _DEFAULT_RESUME_DELAY_SECS):
            super().__init__()
            self._resume_delay_secs = resume_delay_secs

        @_BeamDoFn.unbounded_per_element()
        def process(
            self,
            element: UnboundedSource,
            restriction_tracker=_BeamDoFn.RestrictionParam(
                _UnboundedSourceRestrictionProvider()
            ),
            watermark_estimator=_BeamDoFn.WatermarkEstimatorParam(
                ManualWatermarkEstimator.default_provider()
            ),
            bundle_finalizer=_BeamDoFn.BundleFinalizerParam(),
        ):
            """
            Main processing loop. Mirrors Java processElement (lines 579-627):

            1. Claim records in a loop via tracker.try_claim
            2. For each record: set watermark, emit (value, record_id) at timestamp
            3. After loop: register checkpoint mark for finalization
            4. If source is now EmptyUnboundedSource: return stop()
            5. Otherwise: advance watermark and return resume()
            """
            from apache_beam.transforms.window import TimestampedValue

            initial_restriction = restriction_tracker.current_restriction()

            out = [None]
            while restriction_tracker.try_claim(out):
                if out[0] is None:
                    # advance() returned False — no data right now.
                    # Break out and return resume() to let the runner re-invoke.
                    break
                val: _UnboundedSourceValue = out[0]
                wm_ts = _datetime_to_timestamp(val.watermark)
                watermark_estimator.set_watermark(wm_ts)
                elem_ts = _datetime_to_timestamp(val.timestamp)
                yield TimestampedValue(
                    (val.value, val.record_id), elem_ts
                )
                out = [None]

            current_restriction = restriction_tracker.current_restriction()

            # Register checkpoint mark for finalization on bundle commit
            # (NOT called eagerly -- deferred, matching Java lines 605-614)
            is_initial = current_restriction is initial_restriction
            checkpoint = current_restriction.checkpoint
            if (
                checkpoint is not None
                and not is_initial
                and not isinstance(checkpoint, NoopCheckpointMark)
            ):
                bundle_finalizer.register(checkpoint.finalize_checkpoint)

            # If we have been split/checkpointed to the empty source, we are done
            if isinstance(current_restriction.source, _EmptyUnboundedSource):
                return

            # Advance watermark even if zero elements were output
            wm_ts = _datetime_to_timestamp(current_restriction.watermark)
            watermark_estimator.set_watermark(wm_ts)
            yield ProcessContinuation.resume(
                resume_delay=self._resume_delay_secs
            )

else:
    # When Beam is not installed, provide a placeholder class so the module
    # can still be imported for unit-testing the non-Beam components.
    class _SDFUnboundedSourceWrapper:  # type: ignore[no-redef]
        """Placeholder -- Beam not available."""

        def __init__(self, *args, **kwargs):
            raise ImportError(
                "_SDFUnboundedSourceWrapper requires apache_beam to be installed"
            )
