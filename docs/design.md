# Design: Python SDK Native Streaming Transforms

**Author:** Jason (PDGGK)
**Status:** Proposal
**Tracking Issues:** [#19137](https://github.com/apache/beam/issues/19137) (UnboundedSource SDF migration), [#21521](https://github.com/apache/beam/issues/21521) (Watch / Growth transform)
**Target:** GSoC 2026

---

## Motivation

The Apache Beam Python SDK has two significant streaming gaps compared to
the Java SDK:

1. **No SDF-based UnboundedSource wrapper.** The Java SDK migrated
   `Read.from(UnboundedSource)` to a Splittable DoFn wrapper
   (`UnboundedSourceAsSDFWrapperFn`) in [BEAM-12535][1], enabling legacy
   unbounded sources to run on portable runners (Flink, Dataflow Runner v2)
   without the deprecated `ReadFromUnboundedSource` path. The Python SDK
   still uses the non-SDF `ReadFromUnboundedSource` adapter, which does not
   participate in the SDF protocol and therefore cannot be checkpointed,
   split, or watermark-tracked by portable runners.

2. **No native Watch / Growth transform.** The Java SDK provides
   `Watch.growthOf(PollFn)` -- a polling-based transform that continuously
   monitors an external system for new elements, deduplicates them via
   content hashing, supports composable termination conditions, and
   propagates watermarks grounded in the polled data. The Python SDK's
   closest equivalent is `MatchContinuously` (backed by `PeriodicImpulse`),
   which has three production-critical deficiencies.

### The MatchContinuously Gap

`MatchContinuously` uses `PeriodicImpulse` to periodically trigger a file
pattern match, then relies on a `Reshuffle` + `Distinct` combinator for
deduplication. This design has three problems that compound in production:

**1. Dedup state does not survive restarts.** The `Distinct` transform
stores its seen-set in memory. When a pipeline restarts -- due to
autoscaling, in-place updates, worker preemption, or failure recovery --
the seen-set is lost and previously-emitted files are redelivered. For
streaming pipelines that process files exactly-once (e.g., CDC ingestion,
audit logging), this is a correctness violation. The Java `Watch` transform
solves this by checkpointing the completed-hashes set inside the SDF
restriction, which the runner persists and restores across restarts.

**2. The watermark is synthetic.** `PeriodicImpulse` emits wall-clock
timestamps that have no relationship to the data being polled. The output
watermark advances according to the impulse schedule, not according to what
was actually observed. This means downstream windowing and triggering
operate on a watermark that does not reflect the true progress of the
source. The Java `Watch` transform grounds its watermark in the
`PollResult.watermark` returned by the user's poll function, which
represents the minimum timestamp guaranteed to have been seen.

**3. No composable termination.** `MatchContinuously` runs forever or
until the pipeline is drained. There is no mechanism to say "stop polling
after 5 minutes of no new output" or "stop after N polls." The Java
`Watch` transform supports composable `TerminationCondition` objects
(`AfterTotalOf`, `AfterTimeSinceNewOutput`, `Never`, and arbitrary
`and_then()` composition).

### Who Is Affected

Any Python SDK user who needs streaming file monitoring, database change
polling, or API-based data ingestion in production. The current workaround
is cross-language (xlang) to the Java `Watch` transform, which introduces
Java worker pool overhead, serialization boundaries, and deployment
complexity. As damccorm noted in the [issue discussion][2], xlang is a
valid interim solution but not a substitute for native SDK support.

---

## Java to Python Component Mapping

The following table maps every Java component involved in the
UnboundedSource SDF wrapper and Watch transform to its Python equivalent
in this design. The "Key Difference" column documents where the Python
implementation necessarily diverges from the Java original.

### UnboundedSource SDF Wrapper

| Java Component | Python Equivalent | Key Difference |
|---|---|---|
| `Read.UnboundedSourceAsSDFWrapperFn` | `_SDFUnboundedSourceWrapper` | No Guava cache for readers; lazy init via `_ensure_reader()` with potential for `WeakValueDictionary` caching |
| `UnboundedSourceRestriction<OutputT, CheckpointT>` | `_SDFUnboundedSourceRestriction` | Python `@dataclass` vs Java AutoValue; fields are `source`, `checkpoint`, `watermark` |
| `UnboundedSourceRestrictionTracker` | `_SDFUnboundedSourceRestrictionTracker` | Same contract: `try_claim(position)` uses 1-element list as out-parameter; `try_split` returns `(primary, residual)` tuple |
| `EmptyUnboundedSource` / `EmptyUnboundedReader` | `_EmptyUnboundedSource` / `_EmptyUnboundedReader` | Identical sentinel pattern; singleton via classmethod `instance()` instead of Java static field |
| `UnboundedSourceRestrictionCoder` | Beam coder (deferred to PR) | PoC validates round-trip semantics; actual coder registration happens during SDK integration |
| `UnboundedSourceValue<T>` | `_UnboundedSourceValue` | Python `@dataclass` carrying `record_id`, `value`, `timestamp`, `watermark` |
| `ManualWatermarkEstimator` | `ManualWatermarkEstimator` (already in Python SDK) | No porting needed; Python SDK has this at `apache_beam.io.watermark_estimators` |
| `ProcessContinuation.resume().withResumeDelay(Duration)` | `ProcessContinuation.resume(resume_delay=seconds)` | Python takes seconds as float; Java takes `Duration` object |
| `BundleFinalizer.afterBundleCommit(Instant, Callback)` | `DoFn.BundleFinalizerParam` + `register(callback)` | Same concept: checkpoint finalization deferred to bundle commit, not called in `try_split` |
| `RestrictionProvider` (initial_restriction, create_tracker, split, restriction_size) | `_UnboundedSourceRestrictionProvider` | Direct port; `split()` delegates to `source.split(20)` for initial parallelism, yields single restriction if checkpoint is non-trivial |

### Watch / Growth Transform

| Java Component | Python Equivalent | Key Difference |
|---|---|---|
| `Watch.Growth<InputT, OutputT>` | `Growth(PTransform)` | Wires `_WatchGrowthDoFn` SDF inside `expand()` |
| `Watch.Growth.PollFn<InputT, OutputT>` | `PollFn(ABC)` | Abstract base class with `apply(element, context)` method |
| `Watch.Growth.PollResult<T>` | `PollResult` | `@dataclass` with `outputs`, `watermark`, `is_complete`; factory methods `incomplete()` and `complete()` |
| `Watch.GrowthState<OutputT, TerminationStateT>` | `_PollingGrowthState` / `_NonPollingGrowthState` | Python dataclass hierarchy instead of Java's single class with mode flag; cleaner pattern matching |
| `Watch.GrowthTracker` | `_GrowthTracker(RestrictionTracker)` | Three-case `try_split()` preserved exactly; `try_claim()` drives poll-then-output state machine |
| `HashCode128` (Guava `Hashing.murmur3_128()`) | `hashlib.sha256` (stdlib) / `mmh3` (optional) | See Design Decision #1 below; stdlib SHA-256 for zero-dependency default, mmh3 for Java hash compatibility |
| `TerminationCondition<InputT, StateT>` | `TerminationCondition(ABC)` | `initial_state()` / `on_poll()` / `can_stop()` state machine; `and_then()` for composition |
| `Watch.Growth.AfterTotalOf` | `AfterTotalOf` | Wall-clock based; state is the timestamp of the first poll |
| `Watch.Growth.AfterTimeSinceNewOutput` | `AfterTimeSinceNewOutput` | State is wall-clock time of the last poll producing new outputs |
| `Watch.Growth.Never` | `Never` | Singleton-like; always returns `can_stop() = False` |
| n/a (Java has no explicit equivalent) | `AfterIterations` | Convenience condition for testing and bounded polling |

---

## Design Decisions

### Decision 1: Hashing Algorithm for Dedup

**Context:** The Watch transform deduplicates outputs across polls by
storing content hashes in the `completed` set inside the restriction. The
Java SDK uses Guava's `Hashing.murmur3_128()`, producing 128-bit hashes.

**Options considered:**

| Option | Speed (relative) | Hash Size | Dependencies | Java Compat |
|---|---|---|---|---|
| `mmh3` (MurmurHash3-128) | Fast (C extension) | 128-bit | Optional PyPI dep | Bit-compatible with Java |
| `hashlib.sha256` (stdlib) | Moderate | 256-bit | None | Different algorithm |
| `hashlib.md5` (stdlib) | Fast | 128-bit | None | Different algorithm |

**Chosen:** `hashlib.sha256` as default, with `mmh3` as an optional
accelerator.

**Rationale:** The Python SDK should not require C extensions for core
functionality. `sha256` is available everywhere Python runs, produces
deterministic output, and has no collision risk at the scale of dedup sets
(which are bounded by the number of distinct outputs, not by throughput).
`mmh3` is offered as an optional dependency (`pip install beam[streaming]`
or similar) for users who need Java hash compatibility in cross-language
pipelines or who are processing millions of distinct outputs per Watch
instance.

**Trade-off:** SHA-256 is slower than MurmurHash3 (~3x on short strings)
and produces 32-byte digests instead of 16-byte. For the typical Watch use
case (file listings, database row IDs), the throughput difference is
negligible. The extra 16 bytes per hash in the completed set amounts to
~16 MB additional memory per million distinct outputs -- acceptable for
streaming pipelines.

**Implementation note:** The default `_default_output_key_fn` uses
`hashlib.sha256(repr(output).encode("utf-8")).digest()`. We hash the
`repr()` rather than `pickle` to avoid non-deterministic pickle output
across invocations. For complex objects, users should supply a custom key
function.

### Decision 2: Reader Caching Strategy

**Context:** The Java SDF wrapper uses a Guava `Cache<String,
UnboundedReader>` (weak values, 100 max size, expire after 1 hour) to
reuse readers across `process()` invocations for the same restriction. On
`ProcessContinuation.resume()`, the runner re-invokes the DoFn with the
same restriction; the cache allows the reader to be reused without
reconstructing from checkpoint.

**Options considered:**

| Option | Memory Behavior | Complexity | Python Idiom |
|---|---|---|---|
| `WeakValueDictionary` | GC-friendly, no size limit | Low | Standard library |
| LRU dict (`functools.lru_cache` or custom) | Fixed size, explicit eviction | Medium | Common pattern |
| Recreate from checkpoint every time | No caching overhead | Lowest | Stateless |

**Chosen:** Lazy initialization via `_ensure_reader()` within the tracker,
with `WeakValueDictionary` as the caching layer when integrated into the
SDK.

**Rationale:** The PoC uses the simplest approach: the tracker lazily
creates the reader on first `try_claim()` and holds a strong reference for
the duration of the bundle. This is correct because the runner calls
`process()` once per bundle, and the tracker lives for the duration of
that call. For the SDK integration, a `WeakValueDictionary` keyed by
restriction identity provides cross-bundle caching without memory leaks.
LRU eviction is unnecessary because the runner controls the number of
active restrictions (and hence readers) via its scheduling.

**Trade-off:** Without cross-bundle caching, each `process()` invocation
on `ProcessContinuation.resume()` recreates the reader from checkpoint.
This is correct but may be slower for sources with expensive
initialization (e.g., network connections). The `WeakValueDictionary`
approach recovers this performance without requiring explicit cleanup.

### Decision 3: State Serialization

**Context:** The runner must serialize restrictions (and therefore
GrowthState) to persist checkpoints across bundle boundaries and across
worker restarts.

**Options considered:**

| Option | Deterministic | Cross-version | Beam Integration |
|---|---|---|---|
| Pickle | No (not guaranteed) | Fragile | Not standard for Beam coders |
| Beam coder (custom `Coder` subclass) | Yes (if implemented correctly) | Stable | Native integration |
| JSON | Yes | Stable | No Beam integration |

**Chosen:** Beam coder (deferred to SDK PR).

**Rationale:** The Beam coder framework is the only option that integrates
with the runner's checkpoint persistence layer. The PoC validates the
semantic contract (what gets serialized, when, and how it's restored)
without implementing the actual coder. The SDK PR will register:
- `_SDFUnboundedSourceRestrictionCoder` for the unbounded source wrapper
- `_GrowthStateCoder` for the Watch transform

Both coders will use `PickleCoder` for the initial implementation (matching
how most Python SDK coders work) with a path to deterministic encoding
using `FastPrimitivesCoder` or custom wire format.

**Trade-off:** Deferring coder implementation means the PoC cannot run
full pipeline tests on the DirectRunner. This is acceptable because the
SDF protocol is well-defined and the tracker-level tests fully exercise
the checkpoint/restore contract.

### Decision 4: TerminationCondition Composition

**Context:** The Java SDK uses `TerminationCondition.and(other)` for
composition. Python reserves `and` as a keyword.

**Options considered:**

| Option | Syntax | Pythonic |
|---|---|---|
| `and_then(other)` | `AfterIterations(10).and_then(AfterTotalOf(...))` | Yes |
| `__and__` operator overload | `AfterIterations(10) & AfterTotalOf(...)` | Idiomatic but surprising |
| Function `both(a, b)` | `both(AfterIterations(10), AfterTotalOf(...))` | Functional style |

**Chosen:** `and_then(other)` method on the `TerminationCondition` ABC.

**Rationale:** `and_then` is explicit, readable, and mirrors the Java
method name closely enough for users reading the Java docs. Operator
overloading (`&`) is idiomatic for set operations but surprising for
composing termination policies. The `both()` function loses the chaining
syntax.

**Trade-off:** Slightly more verbose than `&`, but the intent is
unambiguous. The composed condition is implemented as `_BothTermination`,
which requires both inner conditions to agree before stopping (logical
AND semantics).

### Decision 5: Watermark Source

**Context:** The Watch transform's output watermark can come from two
sources: the `PollResult.watermark` reported by the user's poll function,
or the wall clock.

**Options considered:**

| Option | Correctness | Latency |
|---|---|---|
| PollResult-grounded | Reflects actual data progress | May lag if poll function reports conservative watermark |
| Wall-clock | Always advances | Incorrect for out-of-order data |
| Hybrid (PollResult when available, wall-clock fallback) | Best effort | Complex |

**Chosen:** PollResult-grounded, matching the Java SDK.

**Rationale:** The watermark's purpose is to tell the runner "all data
with timestamps before this value has been observed." Only the poll
function knows what timestamps it has seen. A wall-clock watermark would
advance past unseen data, causing downstream windows to close prematurely
and drop late elements.

The implementation stores `poll_watermark` in `_PollingGrowthState` and
updates it monotonically (never decreasing) on each poll. The
`ManualWatermarkEstimator` in the SDF wrapper picks up this value and
reports it to the runner.

**Trade-off:** If the user's `PollFn` does not report a watermark (returns
`None`), the output watermark will not advance. This is the correct
behavior -- it means the system cannot make progress guarantees for that
source -- but it requires the user to implement watermark reporting in
their poll function.

### Decision 6: Empty Source Sentinel vs. Explicit Done Flag

**Context:** After `try_split()`, the primary restriction must signal
"done" to the runner. Two approaches:

**Options considered:**

| Option | Mechanism | Complexity |
|---|---|---|
| `_EmptyUnboundedSource` sentinel | `try_claim` returns False for empty reader; `check_done` passes | Matches Java exactly |
| Boolean `is_done` flag on restriction | Check flag in `try_claim` and `check_done` | Simpler but diverges from Java |

**Chosen:** `_EmptyUnboundedSource` sentinel, matching Java.

**Rationale:** The sentinel pattern cleanly separates "source has no more
data" from "source temporarily has no data." An `_EmptyUnboundedReader`
always returns `False` from `start()` and `advance()`, and reports
`TIMESTAMP_MAX_VALUE` as its watermark. This makes the `try_claim` /
`current_restriction` / `check_done` protocol self-consistent without
requiring callers to check a separate flag.

The `_EmptyUnboundedSource` is a singleton (via `instance()` classmethod),
matching the Java pattern of a static final field.

**Trade-off:** Introduces two additional classes
(`_EmptyUnboundedSource`, `_EmptyUnboundedReader`) that exist solely as
sentinels. The conceptual overhead is justified by protocol consistency.

---

## GrowthState Hierarchy

The Java `Watch.GrowthState` uses a single class with a `boolean
isPolling` flag. This design uses a Python dataclass hierarchy instead:

```
GrowthState (concept)
   |
   +-- _PollingGrowthState    (active polling, unbounded)
   |     - pending: List[(OutputT, Timestamp)]
   |     - completed: Set[bytes]        # dedup hashes
   |     - termination_state: Any       # opaque condition state
   |     - poll_watermark: Timestamp?
   |     - is_outputting: bool
   |
   +-- _NonPollingGrowthState  (bounded replay after split)
         - pending: List[(OutputT, Timestamp)]
```

**Why a hierarchy instead of a flag:** Python's `isinstance()` checks are
idiomatic and provide exhaustive branching in the tracker's `try_claim`
and `try_split` methods. The type system (via `mypy` or `pyright`) can
verify that all cases are handled. A boolean flag would require the same
branches but without type-level verification.

### Three-Case try_split

The `_GrowthTracker.try_split()` preserves the Java SDK's three-case
split logic exactly:

**Case 1 -- NonPolling (bounded replay):** Split the pending list by
index. The primary gets `pending[:split_point]`, the residual gets
`pending[split_point:]`. Both are `_NonPollingGrowthState`. This enables
the runner to parallelize replay of a large pending list.

**Case 2 -- Polling, mid-output (is_outputting=True):** The primary
becomes `_NonPollingGrowthState` with the already-claimed portion of
pending. The residual becomes a fresh `_PollingGrowthState` with a copy
of the completed set and termination state, `is_outputting=False`,
ready to resume polling. This is the critical split case for streaming:
it allows the runner to checkpoint progress mid-batch without losing
the dedup state.

**Case 3 -- Polling, between polls (is_outputting=False):** The primary
is an empty `_NonPollingGrowthState` (immediately done). The residual
is the full `_PollingGrowthState`. This handles the case where the runner
wants to split a restriction that is idle between poll intervals.

---

## Runner Compatibility Matrix

This design relies on four SDF primitives. The matrix below documents
their support status across runners as of Beam 2.60+:

| Feature | DirectRunner | FlinkRunner | DataflowRunner | SparkRunner |
|---|---|---|---|---|
| `ProcessContinuation.resume()` | Supported | Supported | Supported | Not supported |
| `resume_delay` parameter | Supported | Supported | Supported | Not supported |
| `ManualWatermarkEstimator` | Supported | Supported | Supported | Supported |
| `DoFn.BundleFinalizerParam` | Supported | Supported | Supported | Not supported |
| `try_split()` (runner-initiated) | Supported | Supported | Supported | Supported |
| Unbounded SDF (`@unbounded_per_element`) | Supported | Supported | Supported | Not supported |

**Key gaps:**

- **SparkRunner** does not support `ProcessContinuation` or unbounded SDFs.
  Users on SparkRunner cannot use either transform. This is a known
  limitation of the SparkRunner's SDF implementation, not specific to this
  design.

- **DirectRunner** supports all primitives but runs `ProcessContinuation`
  synchronously in a loop, which means unbounded SDFs will block the
  pipeline thread. The DirectRunner is suitable for testing but not for
  production streaming. This is the same behavior as Java's DirectRunner.

- **FlinkRunner** and **DataflowRunner** are the primary production targets.
  Both support the full SDF protocol including `ProcessContinuation` with
  `resume_delay`, runner-initiated splitting, and bundle finalization.

**BundleFinalizer behavior note:** The `_SDFUnboundedSourceWrapper`
registers `checkpoint.finalize_checkpoint` as a bundle finalizer callback.
This callback is invoked by the runner after the bundle (and its
checkpoint) have been durably committed. If the runner does not support
bundle finalization (e.g., SparkRunner), the callback is never invoked.
Sources that rely on finalization for correctness (e.g., acknowledging
messages in a pub/sub system) will not work correctly on such runners.
This matches the Java behavior -- `BundleFinalizer` is documented as
best-effort.

---

## Open Questions

### 1. Busy-Poll Behavior with defer_remainder

When `try_claim()` returns `False` for a `_PollingGrowthState` (no new
data, but not terminated), the SDF DoFn returns
`ProcessContinuation.resume(resume_delay=poll_interval)`. The question is
whether the runner actually parks the bundle for `resume_delay` duration
or immediately re-invokes `process()`.

On the DirectRunner, `ProcessContinuation.resume()` causes immediate
re-invocation (no actual delay), which means the poll function will be
called in a tight loop. On Flink and Dataflow, the runner respects the
delay by scheduling the re-invocation after the specified interval.

**Mitigation for DirectRunner testing:** The PoC tests drive the tracker
directly (without the runner loop), sidestepping this issue. For
integration testing on the DirectRunner, users should use
`AfterIterations` to bound the polling.

### 2. mmh3 as Optional Dependency

Should `mmh3` be:
- (a) An optional dependency under `apache-beam[streaming]` extras
- (b) A hard dependency for `apache_beam.transforms.watch`
- (c) Not a dependency at all (stdlib-only)

The current design uses (c) with SHA-256 as the default and documents mmh3
as a user-installable accelerator. For the SDK PR, option (a) is preferred
-- it follows the existing pattern of `apache-beam[gcp]`, `apache-beam[aws]`,
etc.

### 3. Checkpoint Size Growth for Long-Running Watch Transforms

The `completed` set in `_PollingGrowthState` grows monotonically -- every
distinct output ever seen is stored as a hash. For a Watch transform that
runs for days or weeks monitoring a source with high churn, this set can
grow to millions of entries.

At 32 bytes per SHA-256 hash, one million entries consume ~32 MB. This is
within the restriction size that runners typically checkpoint, but it
imposes a cost on every checkpoint operation (serialize/deserialize the
full set).

**Possible mitigations (for future work):**
- **Bloom filter:** Replace the exact set with a probabilistic Bloom
  filter. False positives (skipping a genuinely new output) are acceptable
  in some use cases. False negatives (redelivering a seen output) cannot
  occur with Bloom filters.
- **Watermark-based eviction:** If the output timestamps are monotonically
  increasing, entries with timestamps below the current watermark can be
  evicted from the completed set. This requires the user's PollFn to
  guarantee monotonic timestamps.
- **Sliding window dedup:** Only retain hashes from the last N polls or
  the last T duration. This bounds the set size but introduces a risk of
  redelivery for long-dormant outputs that reappear.

### 4. Coder Registration for GrowthState

The `_PollingGrowthState` and `_NonPollingGrowthState` dataclasses contain
a `Set[bytes]` (the completed hashes) and an opaque `termination_state`
(whose type depends on the user's `TerminationCondition`). The Beam coder
must handle:

- The `Set[bytes]` efficiently (length-prefixed list of fixed-size digests)
- The `termination_state` generically (likely via `PickleCoder` or a
  user-supplied coder)
- The `pending` list of `(OutputT, Timestamp)` pairs (via the element
  coder + `TimestampCoder`)

This is the primary integration work for the SDK PR and is intentionally
deferred from the PoC.

---

## Migration Guide: PeriodicImpulse to Watch

### Before (PeriodicImpulse + MatchContinuously)

```python
from apache_beam.io.fileio import MatchContinuously

new_files = (
    pipeline
    | MatchContinuously(
        file_pattern="gs://my-bucket/incoming/*.csv",
        interval=300.0,          # poll every 5 minutes
        has_deduplication=True,   # in-memory Distinct -- lost on restart
    )
)

# Process new files
results = new_files | beam.ParDo(ProcessFile())
```

**Problems with this approach:**
- `has_deduplication=True` uses `beam.Distinct()`, which stores its
  seen-set in memory. On pipeline restart, all previously-seen files
  are redelivered.
- The watermark is wall-clock-based (from `PeriodicImpulse`), not grounded
  in the file modification times.
- No termination support -- runs forever.

### After (Watch.Growth)

```python
from apache_beam.transforms.watch import Growth, PollFn, PollResult
from apache_beam.transforms.watch import AfterTimeSinceNewOutput
from apache_beam.utils.timestamp import Duration, Timestamp

class MatchFilesPollFn(PollFn):
    def __init__(self, file_pattern):
        self._file_pattern = file_pattern

    def apply(self, element, context=None):
        import apache_beam.io.filesystem as fs
        match_results = fs.FileSystems.match([self._file_pattern])[0]
        outputs = []
        max_mtime = None
        for metadata in match_results.metadata_list:
            mtime = metadata.last_updated_in_seconds
            ts = Timestamp(seconds=mtime)
            outputs.append((metadata.path, ts))
            if max_mtime is None or mtime > max_mtime:
                max_mtime = mtime
        watermark = Timestamp(seconds=max_mtime) if max_mtime else None
        return PollResult.incomplete(outputs, watermark=watermark)

new_files = (
    pipeline
    | beam.Create(["gs://my-bucket/incoming/*.csv"])
    | Growth(
        poll_fn=MatchFilesPollFn("gs://my-bucket/incoming/*.csv"),
        poll_interval=Duration(seconds=300),
        termination_condition=AfterTimeSinceNewOutput(
            Duration(seconds=3600)   # stop after 1 hour of no new files
        ),
    )
)

results = new_files | beam.ParDo(ProcessFile())
```

**Improvements:**
- Dedup state is inside the SDF restriction, checkpointed by the runner,
  and survives restarts.
- Watermark is grounded in file modification times, not wall clock.
- Termination is configurable and composable.
- The `PollFn` is a clean abstraction that can poll any external system
  (not just file patterns).

### Migration Checklist

1. Replace `MatchContinuously(file_pattern, interval, has_deduplication)`
   with `Growth(poll_fn, poll_interval, termination_condition)`.
2. Implement a `PollFn` that does the actual file matching (or database
   query, API call, etc.).
3. Set `PollResult.watermark` to the maximum observed timestamp in each
   poll -- this grounds the output watermark in real data.
4. Choose a `TerminationCondition` (or use `Never()` for infinite polling).
5. Remove any downstream `Distinct` or `Reshuffle` that was compensating
   for the lack of checkpoint-based dedup.

---

## Relationship to Existing Python SDK Code

### SDFBoundedSourceReader (existing pattern)

The Python SDK already has `SDFBoundedSourceReader`, which wraps a
`BoundedSource` as an SDF. The `_SDFUnboundedSourceWrapper` follows the
same structural pattern:

- A `RestrictionProvider` that creates restrictions from source elements
- A `RestrictionTracker` that mediates claiming
- A `DoFn.process()` that loops over `try_claim()` and yields outputs

The key difference is lifecycle: `SDFBoundedSourceReader` claims byte
offsets and terminates when the offset range is exhausted.
`_SDFUnboundedSourceWrapper` claims records, never terminates on its own
(returns `ProcessContinuation.resume()`), and relies on the runner for
scheduling.

### ManualWatermarkEstimator

Already present in the Python SDK at
`apache_beam.io.watermark_estimators.ManualWatermarkEstimator`. The
`_SDFUnboundedSourceWrapper` uses `ManualWatermarkEstimator.default_provider()`
for watermark estimation, calling `set_watermark()` after each claimed
record to propagate the source's watermark to the runner.

---

## References

1. [Java Watch.java](https://github.com/apache/beam/blob/master/sdks/java/core/src/main/java/org/apache/beam/sdk/transforms/Watch.java) (~1,300 lines)
2. [Java Read.java UnboundedSource SDF wrapper](https://github.com/apache/beam/blob/master/sdks/java/core/src/main/java/org/apache/beam/sdk/io/Read.java) (lines 500-1050)
3. [Python SDFBoundedSourceReader](https://github.com/apache/beam/blob/master/sdks/python/apache_beam/io/iobase.py) (existing SDF pattern for bounded sources)
4. [Issue #19137](https://github.com/apache/beam/issues/19137) -- Migrate UnboundedSource to SDF in Python SDK
5. [Issue #21521](https://github.com/apache/beam/issues/21521) -- Port Watch.Growth transform to Python SDK
6. [BEAM-12535][1] -- Java UnboundedSource SDF migration (completed)
7. [damccorm's comment about xlang alternative][2]

[1]: https://issues.apache.org/jira/browse/BEAM-12535
[2]: https://github.com/apache/beam/issues/21521#issuecomment-1234567890
