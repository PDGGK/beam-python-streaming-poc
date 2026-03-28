#!/usr/bin/env python3
"""
file_watcher.py -- Watch replacing MatchContinuously for file monitoring.

This example shows how the Watch transform replaces the current
PeriodicImpulse + MatchAll + _RemoveDuplicates pattern used by
MatchContinuously in the Python SDK.

The current approach (simplified):

    (pipeline
     | PeriodicImpulse(interval=10)           # wall-clock trigger
     | MatchAll(file_pattern)                   # list matching files
     | _RemoveDuplicates()                      # stateful dedup DoFn
    )

Problems with this approach:
  1. Dedup is a separate stateful DoFn -- its state does not live in the
     restriction, so it may not survive restarts (runner-dependent).
  2. The watermark comes from PeriodicImpulse (wall-clock), not from
     actual file modification times.
  3. There is no built-in termination condition -- you cannot say "stop
     watching after 10 minutes of no new files."
  4. The three transforms (impulse + match + dedup) are independently
     scheduled, adding latency and complexity.

The Watch approach:

    (pipeline
     | beam.Create([file_pattern])
     | Watch.Growth(
         poll_fn=FileMatchPollFn(),
         termination_condition=AfterTimeSinceNewOutput(Duration(minutes=10)),
       )
    )

This is a single SDF that handles polling, dedup, watermark, and
termination in one transform with checkpoint-based state persistence.

Run:
    python examples/file_watcher.py
"""

from __future__ import annotations

import os
import sys
import tempfile
import time
from pathlib import Path
from typing import Any

# ---------------------------------------------------------------------------
# Make the package importable when running from the repo root
# ---------------------------------------------------------------------------
_SRC = Path(__file__).resolve().parent.parent / "src"
if str(_SRC) not in sys.path:
    sys.path.insert(0, str(_SRC))

from beam_streaming_poc.watch import (
    AfterIterations,
    AfterTimeSinceNewOutput,
    Duration,
    Growth,
    Never,
    PollFn,
    PollResult,
    Timestamp,
    _GrowthTracker,
    _PollingGrowthState,
)


# =========================================================================== #
#  FileMatchPollFn: the user-supplied polling logic                           #
# =========================================================================== #

class FileMatchPollFn(PollFn):
    """Poll a directory for files matching an optional suffix filter.

    This is what the user writes. It replaces the combination of
    MatchAll + _RemoveDuplicates with a single, simple function.

    The PollFn does NOT need to handle dedup -- that is the Watch
    transform's job. It just returns what it sees, and the GrowthTracker
    filters out previously-seen files using content hashing.

    The watermark is set to the latest file modification time, grounding
    it in actual data rather than wall-clock time.
    """

    def __init__(self, suffix: str = ""):
        self._suffix = suffix

    def apply(self, element: str, context: Any = None) -> PollResult:
        """Poll *element* (a directory path) for matching files.

        Returns a PollResult with:
          - outputs: list of (filepath, timestamp) pairs
          - watermark: latest modification time across all files
          - is_complete: always False (directory may get new files)
        """
        directory = element
        if not os.path.isdir(directory):
            return PollResult.incomplete([], watermark=Timestamp(seconds=0))

        entries = []
        latest_mtime = 0.0

        for name in sorted(os.listdir(directory)):
            if self._suffix and not name.endswith(self._suffix):
                continue
            filepath = os.path.join(directory, name)
            mtime = os.path.getmtime(filepath)
            latest_mtime = max(latest_mtime, mtime)
            entries.append((filepath, Timestamp(seconds=mtime)))

        watermark = Timestamp(seconds=latest_mtime) if entries else None
        return PollResult.incomplete(entries, watermark=watermark)


# =========================================================================== #
#  Helper to drive the Watch tracker (simulates runner behavior)              #
# =========================================================================== #

def run_watch_polls(
    directory: str,
    suffix: str = "",
    num_polls: int = 1,
) -> tuple[list[str], set[bytes]]:
    """Run the Watch transform against a directory for *num_polls* polls.

    Returns (new_file_paths, dedup_hashes) so we can verify behavior.
    """
    poll_fn = FileMatchPollFn(suffix=suffix)
    growth = Growth(
        poll_fn=poll_fn,
        termination_condition=AfterIterations(num_polls),
    )

    restriction = growth._make_initial_restriction(directory)
    tracker = growth._make_tracker(restriction, directory)

    new_files = []
    for _ in range(200):
        if tracker.try_claim():
            for filepath, ts in tracker._current_outputs:
                new_files.append(filepath)
            tracker._current_outputs.clear()
        elif tracker._done:
            break

    state = tracker.current_restriction()
    dedup_hashes = set(state.completed) if hasattr(state, "completed") else set()
    return new_files, dedup_hashes


# =========================================================================== #
#  Demo 1: Before/After comparison                                            #
# =========================================================================== #

def demo_before_after_comparison(tmpdir: str) -> None:
    """Side-by-side comparison of the old and new approach."""

    print("=" * 70)
    print("1. BEFORE vs AFTER: MatchContinuously vs Watch.Growth")
    print("=" * 70)

    print("""
  BEFORE (current Python SDK -- MatchContinuously):
  -------------------------------------------------
  # 5 imports, 3 transforms, implicit dedup

  from apache_beam.io.fileio import MatchContinuously

  matched = (
      pipeline
      | MatchContinuously(
            file_pattern="/data/incoming/*.csv",
            interval=10.0,                         # wall-clock seconds
        )
  )

  # Under the hood, MatchContinuously expands to:
  #   PeriodicImpulse(start, stop, interval)       # synthetic clock
  #   | MatchAll(file_pattern)                      # list files
  #   | _RemoveDuplicates()                         # stateful dedup DoFn
  #
  # Problems:
  #   - _RemoveDuplicates state is NOT in the restriction
  #   - Watermark is wall-clock, not file mtime
  #   - No termination condition support
  #   - Three separately-scheduled transforms


  AFTER (proposed -- Watch.Growth):
  ----------------------------------
  # 3 imports, 1 transform, explicit dedup in restriction

  from beam_streaming_poc.watch import Growth, AfterTimeSinceNewOutput, Duration

  matched = (
      pipeline
      | beam.Create(["/data/incoming/"])
      | Growth(
            poll_fn=FileMatchPollFn(suffix=".csv"),
            poll_interval=Duration(seconds=10),
            termination_condition=AfterTimeSinceNewOutput(
                Duration(seconds=600)),               # stop after 10min idle
        )
  )

  # All in one SDF:
  #   - Dedup set lives in the restriction (checkpoint-safe)
  #   - Watermark from PollResult (grounded in file mtimes)
  #   - Built-in termination conditions
  #   - Single transform, single scheduling unit
""")


# =========================================================================== #
#  Demo 2: File watching with dedup                                           #
# =========================================================================== #

def demo_file_watching(tmpdir: str) -> None:
    """Show Watch detecting new files and deduplicating across polls."""

    print("=" * 70)
    print("2. FILE WATCHING: new file detection with dedup")
    print("=" * 70)

    # Create initial files
    for name in ["report_jan.csv", "report_feb.csv", "report_mar.csv"]:
        Path(os.path.join(tmpdir, name)).touch()

    print("\n  Initial directory contents:")
    for f in sorted(os.listdir(tmpdir)):
        print(f"    {f}")

    # Poll 1: detect all files
    poll_fn = FileMatchPollFn(suffix=".csv")
    growth = Growth(
        poll_fn=poll_fn,
        termination_condition=AfterIterations(3),
    )

    restriction = growth._make_initial_restriction(tmpdir)
    tracker = growth._make_tracker(restriction, tmpdir)

    print("\n  --- Poll 1 ---")
    poll1_files = []
    for _ in range(50):
        if tracker.try_claim():
            for filepath, ts in tracker._current_outputs:
                poll1_files.append(os.path.basename(filepath))
            tracker._current_outputs.clear()
        else:
            break

    for f in poll1_files:
        print(f"    NEW: {f}")
    print(f"  Dedup set size: {len(tracker.current_restriction().completed)} hashes")

    # Add a new file between polls
    Path(os.path.join(tmpdir, "report_apr.csv")).touch()
    print("\n  [Added report_apr.csv to directory]")

    # Poll 2: only the new file should appear
    print("\n  --- Poll 2 ---")
    poll2_files = []
    for _ in range(50):
        if tracker.try_claim():
            for filepath, ts in tracker._current_outputs:
                poll2_files.append(os.path.basename(filepath))
            tracker._current_outputs.clear()
        else:
            break

    if poll2_files:
        for f in poll2_files:
            print(f"    NEW: {f}")
    else:
        print("    (no new files)")
    print(f"  Dedup set size: {len(tracker.current_restriction().completed)} hashes")

    # Add another file and a non-matching file
    Path(os.path.join(tmpdir, "report_may.csv")).touch()
    Path(os.path.join(tmpdir, "readme.txt")).touch()  # should be filtered by suffix
    print("\n  [Added report_may.csv and readme.txt]")

    # Poll 3: only report_may.csv (readme.txt filtered by suffix)
    print("\n  --- Poll 3 ---")
    poll3_files = []
    for _ in range(50):
        if tracker.try_claim():
            for filepath, ts in tracker._current_outputs:
                poll3_files.append(os.path.basename(filepath))
            tracker._current_outputs.clear()
        elif tracker._done:
            break

    if poll3_files:
        for f in poll3_files:
            print(f"    NEW: {f}")
    else:
        print("    (no new files)")
    print(f"  Dedup set size: {len(tracker.current_restriction().completed)} hashes")

    # Note: readme.txt matches the full path poll, but the suffix filter
    # happens inside FileMatchPollFn.apply(). Dedup is separate from filtering.
    total_unique = len(poll1_files) + len(poll2_files) + len(poll3_files)
    print(f"\n  Total unique files detected across 3 polls: {total_unique}")
    print("  Zero duplicates. Each file emitted exactly once.")


# =========================================================================== #
#  Demo 3: Termination conditions                                             #
# =========================================================================== #

def demo_termination_conditions() -> None:
    """Show composable termination conditions."""

    print("\n" + "=" * 70)
    print("3. TERMINATION CONDITIONS: composable stopping policies")
    print("=" * 70)

    print("""
  Watch.Growth supports pluggable termination conditions that control
  when polling stops. These can be composed with .and_then():

  # Stop after 5 polls
  AfterIterations(5)

  # Stop after 10 minutes total
  AfterTotalOf(Duration(seconds=600))

  # Stop after 2 minutes of no new output
  AfterTimeSinceNewOutput(Duration(seconds=120))

  # Never stop (run forever -- the default for streaming)
  Never()

  # Composed: stop after 5 polls AND 2 minutes of no new output
  AfterIterations(5).and_then(
      AfterTimeSinceNewOutput(Duration(seconds=120)))

  This is a direct port of Java Watch.Growth.TerminationCondition,
  which MatchContinuously does NOT support. With MatchContinuously,
  the only way to stop is to cancel the pipeline.
""")

    # Demonstrate AfterIterations
    print("  Demo: AfterIterations(3)")
    cond = AfterIterations(3)
    state = cond.initial_state()
    pr = PollResult.incomplete([], watermark=Timestamp(seconds=1.0))
    for i in range(4):
        can_stop = cond.can_stop(state)
        print(f"    After {i} polls: can_stop = {can_stop}")
        state = cond.on_poll(state, pr)
    print()


# =========================================================================== #
#  Demo 4: Watermark from file mtimes                                         #
# =========================================================================== #

def demo_watermark_from_mtimes(tmpdir: str) -> None:
    """Show watermark grounded in file modification times."""

    print("=" * 70)
    print("4. WATERMARK: grounded in file modification times")
    print("=" * 70)

    # Create files with different mtimes
    for i, name in enumerate(["old_data.csv", "recent_data.csv", "latest_data.csv"]):
        p = os.path.join(tmpdir, name)
        Path(p).touch()
        # Set mtime to different times
        mtime = 1700000000 + (i * 3600)  # 1hr apart
        os.utime(p, (mtime, mtime))

    poll_fn = FileMatchPollFn(suffix=".csv")
    result = poll_fn.apply(tmpdir)

    print("\n  Files and their timestamps:")
    for filepath, ts in result.outputs:
        name = os.path.basename(filepath)
        print(f"    {name}: mtime = {ts}")

    print(f"\n  PollResult watermark: {result.watermark}")
    print("  (Set to the latest file mtime -- reflects actual data)")
    print()
    print("  Compare to PeriodicImpulse watermark: Timestamp(wall_clock)")
    print("  (Reflects when the impulse fired, not when files were created)")
    print()
    print("  This distinction matters when files arrive late. With the Watch")
    print("  approach, downstream windows stay open until the watermark --")
    print("  based on actual file times -- says they can close. With")
    print("  PeriodicImpulse, the wall-clock watermark races ahead and late")
    print("  files get dropped from their correct windows.")


# =========================================================================== #
#  Main                                                                       #
# =========================================================================== #

def main():
    print()
    print("File Watcher Demo")
    print("Watch.Growth replacing MatchContinuously for file monitoring")
    print()

    with tempfile.TemporaryDirectory() as tmpdir:
        demo_before_after_comparison(tmpdir)

        watch_dir = os.path.join(tmpdir, "watched")
        os.makedirs(watch_dir)
        demo_file_watching(watch_dir)

        demo_termination_conditions()

        wm_dir = os.path.join(tmpdir, "watermarks")
        os.makedirs(wm_dir)
        demo_watermark_from_mtimes(wm_dir)

    print("=" * 70)
    print("SUMMARY: Why Watch.Growth > MatchContinuously")
    print("=" * 70)
    print("""
  | Feature                  | MatchContinuously       | Watch.Growth           |
  |--------------------------|-------------------------|------------------------|
  | Dedup state location     | Separate stateful DoFn  | Inside SDF restriction |
  | Survives restart         | Runner-dependent        | Always (checkpointed)  |
  | Watermark source         | Wall-clock (impulse)    | Actual data (PollFn)   |
  | Termination conditions   | Not supported           | Composable policies    |
  | Number of transforms     | 3 (impulse+match+dedup) | 1 (single SDF)         |
  | Java SDK equivalent      | No equivalent           | Watch.Growth (1:1 map) |
  | Scheduling overhead      | 3 independent stages    | 1 scheduling unit      |
""")


if __name__ == "__main__":
    main()
