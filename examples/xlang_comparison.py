#!/usr/bin/env python3
"""
xlang_comparison.py -- Native Python vs cross-language (xlang) approach.

Directly addresses the concern raised in the Beam community discussion:
"Why not just use the Java Watch/UnboundedSource via cross-language?"

This script compares both approaches to show why a native Python
implementation is the right path forward for the Python SDK.

The short answer: xlang works for simple cases, but introduces
operational complexity, debugging pain, and performance overhead that
compound in production streaming pipelines. A native implementation
gives Python users the same ergonomics that Java users already have.

Run:
    python examples/xlang_comparison.py
"""

from __future__ import annotations

import sys
from pathlib import Path

# ---------------------------------------------------------------------------
# Make the package importable when running from the repo root
# ---------------------------------------------------------------------------
_SRC = Path(__file__).resolve().parent.parent / "src"
if str(_SRC) not in sys.path:
    sys.path.insert(0, str(_SRC))


def show_xlang_approach():
    """Show what the cross-language approach looks like."""
    print("=" * 70)
    print("APPROACH 1: Cross-Language (xlang) via Java Expansion Service")
    print("=" * 70)
    print("""
  # --- Dependencies ---
  # requirements.txt:
  #   apache-beam[gcp]==2.60.0
  #
  # Additional runtime requirements:
  #   - Java 11+ JRE installed and on PATH
  #   - Beam Java SDK JARs (downloaded or built from source)
  #   - Expansion service JAR (beam-sdks-java-io-expansion-service)
  #   - Network port available for gRPC expansion service
  #
  # Environment setup (before pipeline runs):
  #   export JAVA_HOME=/usr/lib/jvm/java-11
  #   export BEAM_JAVA_SDK=/path/to/beam-sdks-java

  # --- Pipeline code ---

  import apache_beam as beam
  from apache_beam.transforms.external import BeamJarExpansionService

  # Step 1: Configure the expansion service
  # The expansion service is a Java gRPC server that translates
  # Python transform requests into Java transform executions.

  EXPANSION_SERVICE_JAR = (
      "beam-sdks-java-io-expansion-service-2.60.0.jar"
  )
  EXPANSION_ADDR = "localhost:12345"

  expansion_service = BeamJarExpansionService(
      EXPANSION_SERVICE_JAR,
      extra_args=["--port", "12345"],
  )

  # Step 2: Define the cross-language transform
  # Note: you must know the Java URN and payload schema

  class XlangWatchFiles(beam.PTransform):
      def __init__(self, file_pattern, poll_interval_secs=10):
          super().__init__()
          self.file_pattern = file_pattern
          self.poll_interval_secs = poll_interval_secs

      def expand(self, pcoll):
          return pcoll | beam.ExternalTransform(
              "beam:transform:org.apache.beam:watch:v1",  # Java URN
              beam.Row(
                  filePattern=self.file_pattern,
                  pollIntervalMillis=self.poll_interval_secs * 1000,
              ),
              expansion_service,
          )

  # Step 3: Use in pipeline
  with beam.Pipeline() as p:
      files = (
          p
          | beam.Create(["gs://bucket/incoming/*.csv"])
          | XlangWatchFiles(
                file_pattern="gs://bucket/incoming/*.csv",
                poll_interval_secs=30,
            )
          | beam.Map(process_file)
      )

  # --- What happens at runtime ---
  # 1. Beam Python SDK starts a Java subprocess for the expansion service
  # 2. Transform graph is serialized and sent via gRPC to the Java service
  # 3. Java service returns an expanded transform graph
  # 4. At execution time, data crosses the language boundary via gRPC:
  #    Python -> (serialize) -> gRPC -> Java Watch -> gRPC -> (deserialize) -> Python
  # 5. Java Watch runs in a Java SDK harness container
  # 6. Errors in the Java transform produce Java stack traces
  # 7. Debugging requires understanding both Python and Java SDK internals
""")
    # Count characteristics
    print("  Lines of user code:          ~30 (plus expansion service setup)")
    print("  External dependencies:       Java 11+, Beam Java SDK JARs")
    print("  Runtime processes:           Python SDK + Java expansion service")
    print("  Data serialization hops:     2 per element (Python->Java->Python)")
    print("  Error debugging language:    Java stack traces from Python pipeline")
    print("  Custom PollFn support:       No (must use Java-side PollFn)")
    print("  Works without Java:          No")
    print()


def show_native_approach():
    """Show what the native Python approach looks like."""
    print("=" * 70)
    print("APPROACH 2: Native Python Implementation (this project)")
    print("=" * 70)
    print("""
  # --- Dependencies ---
  # requirements.txt:
  #   apache-beam>=2.60.0
  #
  # No additional runtime requirements.
  # No Java. No expansion service. No extra JARs.

  # --- Pipeline code ---

  import apache_beam as beam
  from apache_beam.transforms.watch import Growth, AfterTimeSinceNewOutput
  from apache_beam.utils.timestamp import Duration

  # Step 1: Define your polling logic (pure Python)

  class FileMatchPollFn(PollFn):
      def apply(self, pattern, context=None):
          import glob
          files = glob.glob(pattern)
          return PollResult.incomplete(
              [(f, Timestamp(seconds=os.path.getmtime(f))) for f in files],
              watermark=Timestamp(seconds=max(
                  os.path.getmtime(f) for f in files) if files else 0),
          )

  # Step 2: Use in pipeline (that's it)

  with beam.Pipeline() as p:
      files = (
          p
          | beam.Create(["gs://bucket/incoming/*.csv"])
          | Growth(
                poll_fn=FileMatchPollFn(),
                poll_interval=Duration(seconds=30),
                termination_condition=AfterTimeSinceNewOutput(
                    Duration(seconds=600)),
            )
          | beam.Map(process_file)
      )

  # --- What happens at runtime ---
  # 1. Beam Python SDK runs the SDF natively in the Python harness
  # 2. No cross-language boundary, no gRPC, no serialization hops
  # 3. PollFn executes in the same process as the rest of the pipeline
  # 4. Errors produce Python stack traces pointing to your code
  # 5. You can set breakpoints in your PollFn with pdb
  # 6. The restriction (with dedup state) is checkpointed by the runner
  #    using the standard restriction coder -- no special setup
""")
    print("  Lines of user code:          ~15")
    print("  External dependencies:       None (just apache-beam)")
    print("  Runtime processes:           Python SDK only")
    print("  Data serialization hops:     0 (native Python objects)")
    print("  Error debugging language:    Python stack traces")
    print("  Custom PollFn support:       Yes (any Python class)")
    print("  Works without Java:          Yes")
    print()


def show_operational_comparison():
    """Compare operational aspects in production."""
    print("=" * 70)
    print("OPERATIONAL COMPARISON: What happens in production")
    print("=" * 70)
    print("""
  Scenario: Your streaming pipeline crashes at 3 AM. On-call gets paged.

  XLANG APPROACH:
  ---------------
  1. Error log shows: "java.lang.NullPointerException at
     org.apache.beam.sdk.io.Watch$GrowthFn.process(Watch.java:847)"
  2. On-call must understand Java SDK internals to debug
  3. Expansion service may have crashed independently -- check both logs
  4. Restart requires both Python and Java processes to come up cleanly
  5. If the expansion service port is in use, pipeline cannot start
  6. Java heap size tuning is separate from Python memory management
  7. Container images need both Python and Java runtimes (larger, slower)

  NATIVE APPROACH:
  ----------------
  1. Error log shows: "AttributeError: 'NoneType' object has no attribute 'path'
     File '/app/polling.py', line 23, in apply"
  2. On-call reads the Python traceback, finds the bug in their PollFn
  3. Single process to monitor and restart
  4. Restart is a normal Python process restart
  5. No port conflicts or expansion service management
  6. Single runtime to tune and monitor
  7. Standard Python container images


  Scenario: You need a custom PollFn for your proprietary data source.

  XLANG APPROACH:
  ---------------
  1. Write the PollFn in Java (even though your pipeline is Python)
  2. Compile it into a JAR
  3. Bundle the JAR with the expansion service
  4. Register it via the expansion service's transform catalog
  5. Reference it by URN from your Python pipeline
  6. Test it by running both Python and Java processes

  NATIVE APPROACH:
  ----------------
  1. Write a Python class that extends PollFn
  2. Use it directly in your pipeline
  3. Test it with pytest

  (That's it.)


  Scenario: You want to use Watch on a lightweight runner (DirectRunner,
  Flink on a single node, or a new portable runner).

  XLANG APPROACH:
  ---------------
  - Runner must support cross-language transforms
  - DirectRunner: supported but adds Java subprocess overhead
  - Some runners have incomplete xlang support
  - CI/CD pipeline needs Java SDK in the build environment

  NATIVE APPROACH:
  ----------------
  - Works on any runner that supports SplittableDoFn
  - No special cross-language support needed
  - DirectRunner works out of the box for development/testing
  - Standard Python CI/CD pipeline
""")


def show_performance_comparison():
    """Compare performance characteristics."""
    print("=" * 70)
    print("PERFORMANCE COMPARISON")
    print("=" * 70)
    print("""
  Per-element overhead (xlang vs native):

  XLANG:
    Python object
    -> pickle serialize                  ~1-10 us
    -> gRPC send to Java harness         ~50-100 us (network + protobuf)
    -> Java deserialize (Beam Row)       ~5-20 us
    -> Java Watch processing             ~1-5 us
    -> Java serialize result             ~5-20 us
    -> gRPC send back to Python          ~50-100 us
    -> pickle deserialize                ~1-10 us
    ----------------------------------------
    Total overhead per element:          ~110-265 us

  NATIVE:
    Python object
    -> Python Watch processing           ~1-10 us
    ----------------------------------------
    Total overhead per element:          ~1-10 us

  For a pipeline processing 10,000 files/second:
    xlang:  ~1.1 - 2.6 seconds of overhead per second (!)
    native: ~0.01 - 0.1 seconds of overhead per second

  The overhead is not just latency -- it is also memory. Each cross-language
  hop requires buffering serialized data, which adds GC pressure on both
  the Python and Java sides.

  For the Watch transform specifically, the polling interval (seconds)
  dominates the latency, so per-element overhead matters less than startup
  and operational overhead. But for UnboundedSource (which processes every
  element through the wrapper), the per-element cost adds up.
""")


def show_developer_experience():
    """Compare developer experience."""
    print("=" * 70)
    print("DEVELOPER EXPERIENCE")
    print("=" * 70)
    print("""
  IDE support:

  XLANG:
    - No code completion for Java-side transforms in Python IDE
    - Cannot navigate to Watch.Growth source code from Python
    - Transform URNs are opaque strings, not typed APIs
    - Errors surface as gRPC status codes, not Python exceptions
    - Cannot set breakpoints in the transform logic

  NATIVE:
    - Full code completion (PollFn, PollResult, Growth, etc.)
    - Click-through to source code in any Python IDE
    - Typed API with dataclass parameters
    - Standard Python exceptions with full tracebacks
    - Set breakpoints in PollFn.apply() with pdb/debugpy


  Testing:

  XLANG:
    # Need Java + expansion service running for integration tests
    # Unit testing the PollFn requires a Java test harness
    # Mocking is difficult across the language boundary

  NATIVE:
    # Standard pytest
    def test_my_poll_fn():
        poll_fn = MyPollFn()
        result = poll_fn.apply("test-input")
        assert len(result.outputs) == 3
        assert result.watermark > Timestamp(seconds=0)

    # Or test through the full tracker (as shown in test_watch.py)
    def test_watch_with_my_poll_fn():
        growth = Growth(poll_fn=MyPollFn(), ...)
        restriction = growth._make_initial_restriction("test")
        tracker = growth._make_tracker(restriction, "test")
        # ... assert outputs, watermark, dedup behavior


  Documentation:

  XLANG:
    - Python SDK docs point to Java SDK docs for Watch behavior
    - Two sets of docs to read (Python ExternalTransform + Java Watch)
    - Version compatibility matrix (Python SDK x.y <-> Java SDK a.b)

  NATIVE:
    - Single set of Python SDK docs
    - API follows Python conventions (PEP 8, dataclasses, type hints)
    - Examples run with just `pip install apache-beam`
""")


def show_when_xlang_is_appropriate():
    """Acknowledge where xlang IS the right choice."""
    print("=" * 70)
    print("WHEN XLANG IS THE RIGHT CHOICE")
    print("=" * 70)
    print("""
  Cross-language is valuable when:

  1. The Java transform is complex and battle-tested, AND there is no
     practical path to a native implementation.
     Example: KafkaIO, which wraps the Java Kafka client with deep
     integration into Kafka's rebalancing protocol.

  2. The transform wraps a Java-native library with no Python equivalent.
     Example: Avro schema registry integration via Confluent's Java client.

  3. You need temporary access to a feature while a native implementation
     is in progress. Xlang is a bridge, not a destination.

  For Watch and UnboundedSource, NONE of these apply:

  - The Java Watch.java is ~1,300 lines of well-documented code with a
    clear design that maps directly to Python SDF concepts.

  - There are no Java-native dependencies -- Watch is pure Beam SDK code.

  - The feature gap has existed since 2019 (BEAM-19137). A "temporary"
    xlang bridge has not materialized in 7 years, likely because the
    operational cost of maintaining it exceeds the cost of a native port.

  The right approach is to port Watch and the UnboundedSource SDF wrapper
  natively, giving Python SDK users the same first-class streaming
  experience that Java SDK users have had since Beam 2.0.
""")


def show_summary_table():
    """Final comparison table."""
    print("=" * 70)
    print("SUMMARY")
    print("=" * 70)
    print("""
  | Dimension              | Cross-Language (xlang)     | Native Python           |
  |------------------------|---------------------------|-------------------------|
  | Setup complexity       | Java + JARs + exp. svc    | pip install             |
  | Custom PollFn          | Write in Java             | Write in Python         |
  | Debugging              | Java stack traces         | Python tracebacks       |
  | Testing                | Needs Java harness        | pytest                  |
  | IDE support            | Limited                   | Full (completion, nav)  |
  | Per-element overhead   | ~110-265 us (gRPC)        | ~1-10 us (native)       |
  | Container size         | Python + Java runtimes    | Python only             |
  | Runner compatibility   | Needs xlang support       | Any SDF-capable runner  |
  | Operational complexity | 2 processes to manage     | 1 process               |
  | On-call debugging      | Cross-language expertise  | Python expertise        |
  | Community adoption     | Low (high barrier)        | High (familiar tools)   |

  The native approach is not just simpler -- it is the expected path
  for a mature SDK. The Java SDK does not use cross-language to access
  its own Watch transform. Python SDK users deserve the same.
""")


def main():
    print()
    print("Cross-Language vs Native Python: Watch & UnboundedSource")
    print("Why a native Python implementation is the right approach")
    print()

    show_xlang_approach()
    show_native_approach()
    show_operational_comparison()
    show_performance_comparison()
    show_developer_experience()
    show_when_xlang_is_appropriate()
    show_summary_table()


if __name__ == "__main__":
    main()
