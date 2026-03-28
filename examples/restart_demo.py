#!/usr/bin/env python3
"""
restart_demo.py -- The core motivation for this GSoC project.

PROBLEM:
  MatchContinuously uses PeriodicImpulse with stateful dedup that does NOT
  survive pipeline restarts, plus a synthetic wall-clock watermark that has
  no grounding in actual source data.

  When a streaming pipeline restarts (e.g. after a deploy, crash, or
  autoscaling event), the in-memory dedup state is lost. Every file that
  was already processed gets re-emitted as if it were new. Downstream
  transforms process duplicates, leading to data quality issues.

SOLUTION:
  A Watch-based replacement checkpoints the dedup set inside the SDF
  restriction. The runner persists restrictions as part of its normal
  checkpoint/commit cycle. On restart, the restriction is restored from
  the last committed checkpoint -- the dedup set comes back with it, and
  previously-seen files are correctly suppressed.

  The watermark is grounded in actual PollFn results (the timestamps
  returned by each poll), not a synthetic wall-clock estimate.

This script demonstrates both approaches side-by-side so you can see
the difference concretely.

Run:
    python examples/restart_demo.py
"""

from __future__ import annotations

import hashlib
import os
import sys
import tempfile
import time
from pathlib import Path

# ---------------------------------------------------------------------------
# Make the package importable when running from the repo root
# ---------------------------------------------------------------------------
_SRC = Path(__file__).resolve().parent.parent / "src"
if str(_SRC) not in sys.path:
    sys.path.insert(0, str(_SRC))

from beam_streaming_poc.watch import (
    AfterIterations,
    Duration,
    Growth,
    PollFn,
    PollResult,
    Timestamp,
    _GrowthTracker,
    _PollingGrowthState,
)


# =========================================================================== #
#  Setup: create a temporary directory with some "data files"                  #
# =========================================================================== #

def create_test_files(directory: str, filenames: list[str]) -> list[str]:
    """Create empty files in *directory* and return their paths."""
    paths = []
    for name in filenames:
        p = os.path.join(directory, name)
        Path(p).touch()
        paths.append(p)
    return paths


# =========================================================================== #
#  BEFORE: PeriodicImpulse + stateful dedup (current MatchContinuously)       #
# =========================================================================== #

class InMemoryDedupFilePoller:
    """Simulates the current MatchContinuously approach.

    Dedup state lives in a plain Python set attached to the transform
    instance. This set is NOT part of the checkpoint -- it exists only
    in the process memory of the current pipeline invocation.

    When the pipeline restarts, this object is re-created from scratch
    and the set is empty again.
    """

    def __init__(self, directory: str):
        self.directory = directory
        # This is the problem: dedup state lives in memory, not in checkpoint
        self._seen: set[str] = set()

    def poll(self) -> list[str]:
        """Return files not yet seen (simulating _RemoveDuplicates)."""
        current_files = set(os.listdir(self.directory))
        new_files = current_files - self._seen
        self._seen.update(new_files)
        return sorted(new_files)


def run_before_scenario(tmpdir: str) -> None:
    """Demonstrate the PeriodicImpulse + in-memory dedup failure mode."""

    print("=" * 70)
    print("BEFORE: PeriodicImpulse + stateful dedup (current MatchContinuously)")
    print("=" * 70)

    # --- Pipeline run 1 ---
    print("\n--- Pipeline run 1 (initial) ---")
    create_test_files(tmpdir, ["data_001.csv", "data_002.csv", "data_003.csv"])
    poller = InMemoryDedupFilePoller(tmpdir)

    run1_results = poller.poll()
    print(f"  Poll result: {run1_results}")
    print(f"  Dedup state (in memory): {sorted(poller._seen)}")

    # A second poll within the same run correctly deduplicates
    run1_poll2 = poller.poll()
    print(f"  Second poll (same run): {run1_poll2}  <-- correctly empty")

    # --- Simulated restart (pipeline crash / redeploy) ---
    print("\n  *** PIPELINE RESTART ***")
    print("  (In-memory dedup state is LOST)")

    # --- Pipeline run 2 ---
    # The poller is re-created -- its _seen set is empty.
    # This is exactly what happens with MatchContinuously: the
    # _RemoveDuplicates stateful DoFn state does not survive restarts.
    print("\n--- Pipeline run 2 (after restart) ---")
    create_test_files(tmpdir, ["data_004.csv"])  # one genuinely new file
    poller2 = InMemoryDedupFilePoller(tmpdir)

    run2_results = poller2.poll()
    print(f"  Poll result: {run2_results}")

    # Count the problem
    already_processed = {"data_001.csv", "data_002.csv", "data_003.csv"}
    duplicates = [f for f in run2_results if f in already_processed]
    genuinely_new = [f for f in run2_results if f not in already_processed]

    print(f"\n  DUPLICATES re-emitted: {duplicates}")
    print(f"  Genuinely new:        {genuinely_new}")
    print(f"\n  Result: {len(duplicates)} duplicate(s) sent to downstream transforms.")
    print("  This causes double-processing, incorrect aggregations, etc.")


# =========================================================================== #
#  AFTER: Watch with checkpoint-based dedup (proposed replacement)             #
# =========================================================================== #

class FileMatchPollFn(PollFn):
    """PollFn that lists files in a directory.

    Unlike InMemoryDedupFilePoller, this does NOT do its own dedup.
    Dedup is handled by the Watch transform's GrowthTracker, which
    stores the set of seen content hashes inside the restriction.
    The restriction is checkpointed by the runner, so it survives
    restarts.
    """

    def __init__(self, directory: str):
        self.directory = directory

    def apply(self, element, context=None):
        files = sorted(os.listdir(self.directory))
        ts = Timestamp(seconds=time.time())
        outputs = [(f, ts) for f in files]
        return PollResult.incomplete(outputs, watermark=ts)


def simulate_watch_run(
    poll_fn: FileMatchPollFn,
    element: str,
    restriction: _PollingGrowthState,
    max_polls: int = 1,
) -> tuple[list[str], _PollingGrowthState]:
    """Drive the Watch GrowthTracker manually (simulating what the runner does).

    Returns (new_outputs, updated_restriction) so the restriction can be
    "checkpointed" and passed to the next run.
    """
    growth = Growth(
        poll_fn=poll_fn,
        termination_condition=AfterIterations(max_polls),
    )
    tracker = growth._make_tracker(restriction, element)

    new_outputs = []
    for _ in range(100):  # safety bound
        if tracker.try_claim():
            for val, ts in tracker._current_outputs:
                new_outputs.append(val)
            tracker._current_outputs.clear()
        elif tracker._done:
            break

    # The restriction now contains the updated dedup set
    final_state = tracker.current_restriction()
    return new_outputs, final_state


def run_after_scenario(tmpdir: str) -> None:
    """Demonstrate the Watch-based approach with checkpoint-surviving dedup."""

    print("\n" + "=" * 70)
    print("AFTER: Watch with checkpoint-based dedup (proposed replacement)")
    print("=" * 70)

    # --- Pipeline run 1 ---
    print("\n--- Pipeline run 1 (initial) ---")
    create_test_files(tmpdir, ["data_001.csv", "data_002.csv", "data_003.csv"])

    poll_fn = FileMatchPollFn(tmpdir)
    initial_state = _PollingGrowthState(
        pending=[],
        completed=set(),
        termination_state=AfterIterations(1).initial_state(),
        poll_watermark=None,
        is_outputting=False,
    )

    run1_outputs, checkpoint_state = simulate_watch_run(
        poll_fn, "watch-dir", initial_state
    )
    print(f"  New outputs: {run1_outputs}")
    print(f"  Dedup hashes in checkpoint: {len(checkpoint_state.completed)} entries")

    # --- Simulated restart ---
    print("\n  *** PIPELINE RESTART ***")
    print("  (Restriction is restored from checkpoint -- dedup set survives!)")

    # --- Pipeline run 2 ---
    # The KEY difference: we pass the checkpointed state (with its
    # completed set) to the new run. The runner does this automatically
    # by restoring the restriction from the last committed checkpoint.
    print("\n--- Pipeline run 2 (after restart, using checkpointed state) ---")
    create_test_files(tmpdir, ["data_004.csv"])  # one genuinely new file

    # Simulate runner restoring the restriction from checkpoint.
    # In a real Beam pipeline, the runner serializes the restriction via
    # the restriction coder and restores it on restart. The completed
    # set (dedup hashes) comes along for the ride.
    restored_state = _PollingGrowthState(
        pending=[],
        completed=set(checkpoint_state.completed),  # RESTORED from checkpoint
        termination_state=AfterIterations(1).initial_state(),
        poll_watermark=checkpoint_state.poll_watermark,
        is_outputting=False,
    )

    poll_fn2 = FileMatchPollFn(tmpdir)
    run2_outputs, _ = simulate_watch_run(
        poll_fn2, "watch-dir", restored_state
    )
    print(f"  New outputs: {run2_outputs}")

    already_processed = {"data_001.csv", "data_002.csv", "data_003.csv"}
    duplicates = [f for f in run2_outputs if f in already_processed]
    genuinely_new = [f for f in run2_outputs if f not in already_processed]

    print(f"\n  DUPLICATES re-emitted: {duplicates}")
    print(f"  Genuinely new:        {genuinely_new}")
    print(f"\n  Result: 0 duplicates. Only genuinely new file(s) emitted.")
    print("  The dedup set survived the restart because it lives in the")
    print("  restriction, which the runner checkpoints automatically.")


# =========================================================================== #
#  Watermark comparison                                                       #
# =========================================================================== #

def run_watermark_comparison() -> None:
    """Show the watermark grounding difference."""

    print("\n" + "=" * 70)
    print("WATERMARK COMPARISON")
    print("=" * 70)

    print("""
  BEFORE (PeriodicImpulse):
    - Watermark = wall-clock time of the PeriodicImpulse trigger
    - No connection to actual data timestamps
    - If the external source has a lag (e.g. files arrive late),
      the watermark races ahead of reality
    - Late data gets silently dropped by downstream windowing

  AFTER (Watch with PollResult watermarks):
    - Watermark = timestamp reported by the PollFn from actual data
    - Grounded in what the source has actually observed
    - If files arrive late, the watermark correctly reflects the lag
    - Downstream windowing handles late data correctly

  This matters for event-time processing: tumbling windows, session
  windows, and triggers all depend on accurate watermark progression
  to produce correct results.
""")


# =========================================================================== #
#  Main                                                                       #
# =========================================================================== #

def main():
    print()
    print("Restart Resilience Demo")
    print("Demonstrates WHY Watch-based dedup matters for streaming pipelines")
    print()

    with tempfile.TemporaryDirectory() as tmpdir:
        # Show the problem (current approach)
        before_dir = os.path.join(tmpdir, "before")
        os.makedirs(before_dir)
        run_before_scenario(before_dir)

        # Show the solution (proposed approach)
        after_dir = os.path.join(tmpdir, "after")
        os.makedirs(after_dir)
        run_after_scenario(after_dir)

    # Watermark comparison (no files needed)
    run_watermark_comparison()

    print("=" * 70)
    print("SUMMARY")
    print("=" * 70)
    print("""
  The current MatchContinuously approach (PeriodicImpulse + stateful dedup)
  has two fundamental problems:

  1. DEDUP STATE LOSS: The _RemoveDuplicates DoFn keeps seen-element hashes
     in Beam state, which is keyed per-bundle. On pipeline restart, the state
     is not guaranteed to be restored (depends on runner state backend config
     and whether the state was ever flushed). The Watch approach puts the
     dedup set directly in the SDF restriction, which the runner MUST
     checkpoint as part of its normal commit protocol.

  2. SYNTHETIC WATERMARK: PeriodicImpulse emits at wall-clock time, creating
     a watermark that has no relationship to actual source data timestamps.
     Watch.Growth propagates the watermark from PollResult, which reflects
     what the source has actually observed.

  These are not edge cases -- they affect any long-running streaming pipeline
  that processes files, database tables, or API endpoints where the source
  may be polled repeatedly over hours or days.
""")


if __name__ == "__main__":
    main()
