# Apache Beam Python SDK Streaming Transforms PoC

A proof-of-concept implementation validating the design and runtime semantics of two
streaming transforms for the Apache Beam Python SDK:

1. **UnboundedSource SDF Wrapper** -- wraps legacy `UnboundedSource` instances as
   Splittable DoFns, enabling them to run on portable runners.
2. **Watch Transform** -- a polling-based growth detection transform that monitors
   external resources for new elements.

Both transforms correspond to open feature gaps in the Python SDK tracked by
[BEAM-19137](https://github.com/apache/beam/issues/19137) (UnboundedSource SDF migration)
and [BEAM-21521](https://github.com/apache/beam/issues/21521) (Watch / Growth transform).
This PoC was developed as part of a GSoC 2026 proposal targeting those issues.

---

## What This Validates

### UnboundedSource SDF Wrapper

| Aspect | Details |
|--------|---------|
| **Restriction / Tracker / Coder** | Custom `UnboundedSourceRestriction` encapsulating checkpoint state, a `RestrictionTracker` that mediates element-by-element claiming, and a deterministic coder for checkpoint serialization. |
| **Checkpoint Persistence** | Round-trip encoding of checkpoint marks through the restriction coder so that the runner can persist and restore progress across bundle retries. |
| **Watermark Propagation** | The tracker surfaces the source's watermark via `current_watermark()`, allowing the runner to advance the output watermark without out-of-band signaling. |
| **Deferred Resumption** | `process()` yields `ProcessContinuation.resume()` after each bundle to hand control back to the runner, enabling fair scheduling across multiple splits. |
| **Split Semantics** | `EmptyUnboundedSource` sentinel pattern for primary/residual splits -- the primary retains the active checkpoint while the residual is an empty, immediately-done source. |

### Watch Transform

| Aspect | Details |
|--------|---------|
| **PollResult / PollFn API** | Typed `PollResult` container (elements + optional watermark) and a `PollFn` callable protocol that external polling logic implements. |
| **GrowthState Hierarchy** | `GrowthState` base with `Polling` and `Completed` subclasses tracking seen element hashes, pending elements, and termination status. |
| **Three-Case try_split** | Split logic handles three restriction states: (1) pending elements remain in both primary and residual, (2) all pending go to primary with a completed residual, (3) unsplittable when no pending elements exist. |
| **Dedup via Content Hashing** | New poll results are deduplicated against previously seen elements using content hashes (mmh3), avoiding redelivery without requiring the source to provide unique IDs. |
| **Composable TerminationConditions** | Pluggable conditions (`AfterNPolls`, `AfterDuration`, `Never`) that compose to control when polling stops, evaluated on each `process()` invocation. |

### Mapping to Java Reference

Each component mirrors the corresponding Java SDK class:

| Python PoC | Java SDK Reference |
|------------|--------------------|
| `UnboundedSourceRestriction` | `UnboundedSourceRestriction<OutputT, CheckpointT>` |
| `UnboundedSourceRestrictionTracker` | `UnboundedSourceRestrictionTracker<OutputT, CheckpointT>` |
| `ReadFromUnboundedSourceFn` | `Read.Unbounded` via `UnboundedReadFromBoundedSource` |
| `WatchGrowthFn` | `Watch.Growth` / `Watch.GrowthFn` |
| `GrowthState` | `Watch.GrowthState` |
| `PollResult` / `PollFn` | `Watch.Growth.PollResult` / `Watch.Growth.PollFn` |
| `TerminationCondition` | `Watch.Growth.TerminationCondition` |

---

## Project Structure

```
beam-python-streaming-poc/
├── pyproject.toml
├── LICENSE
├── README.md
├── .gitignore
├── src/
│   └── beam_streaming_poc/
│       ├── __init__.py
│       ├── unbounded_source/
│       │   ├── __init__.py
│       │   ├── restriction.py        # Restriction + Coder
│       │   ├── tracker.py            # RestrictionTracker
│       │   ├── wrapper.py            # SDF wrapper DoFn
│       │   └── empty_source.py       # EmptyUnboundedSource sentinel
│       └── watch/
│           ├── __init__.py
│           ├── poll.py               # PollResult, PollFn protocol
│           ├── growth_state.py       # GrowthState hierarchy
│           ├── termination.py        # TerminationCondition implementations
│           └── growth_fn.py          # WatchGrowthFn SDF
└── tests/
    ├── __init__.py
    ├── test_unbounded_source.py
    └── test_watch.py
```

## Quick Start

```bash
# Clone and install
git clone <repo-url>
cd beam-python-streaming-poc
pip install -e ".[dev]"

# Run tests
pytest tests/ -v
```

## Scope

This is **not** a production-ready implementation. It focuses on validating the
execution contract and runtime semantics of each transform -- restriction lifecycle,
split behavior, watermark propagation, dedup correctness, and termination logic.
The goal is to prove out the design before integrating into the Beam Python SDK
source tree during GSoC.
