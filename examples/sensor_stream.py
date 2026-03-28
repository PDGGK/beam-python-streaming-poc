#!/usr/bin/env python3
"""
sensor_stream.py -- IoT sensor streaming with UnboundedSource SDF wrapper.

Demonstrates a realistic use case: a fleet of temperature/humidity sensors
pushing readings into a streaming pipeline. This connects to real-world
systems like Apache IoTDB, where sensor data arrives continuously and must
be processed with correct watermarks and checkpoint semantics.

The example shows:
  1. Defining a custom UnboundedSource for sensor data
  2. Checkpoint/restore: the pipeline can resume from where it left off
     after a failure, without re-reading already-processed data
  3. Watermark progression: the output watermark tracks actual sensor
     event times, not wall-clock time
  4. Split semantics: the source can be divided across workers for
     parallel processing

This is the kind of source that would feed an IoTDB ingestion pipeline,
a real-time anomaly detection system, or a monitoring dashboard.

Run:
    python examples/sensor_stream.py
"""

from __future__ import annotations

import random
import sys
import time
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import List, Optional

# ---------------------------------------------------------------------------
# Make the package importable when running from the repo root
# ---------------------------------------------------------------------------
_SRC = Path(__file__).resolve().parent.parent / "src"
if str(_SRC) not in sys.path:
    sys.path.insert(0, str(_SRC))

from beam_streaming_poc.unbounded_source import (
    TIMESTAMP_MAX_VALUE,
    TIMESTAMP_MIN_VALUE,
    CheckpointMark,
    UnboundedReader,
    UnboundedSource,
    _EmptyUnboundedSource,
    _SDFUnboundedSourceRestriction,
    _SDFUnboundedSourceRestrictionTracker,
)


# =========================================================================== #
#  Domain model: sensor readings                                              #
# =========================================================================== #

@dataclass
class SensorReading:
    """A single reading from an IoT sensor.

    In a real system (e.g. IoTDB), each reading has a device ID, a
    measurement name, a timestamp, and a value. We model temperature
    and humidity as a combined reading for simplicity.
    """
    device_id: str
    temperature_c: float
    humidity_pct: float
    event_time: datetime

    def __repr__(self) -> str:
        t = self.event_time.strftime("%H:%M:%S.%f")[:-3]
        return (
            f"SensorReading({self.device_id}, "
            f"temp={self.temperature_c:.1f}C, "
            f"hum={self.humidity_pct:.0f}%, "
            f"t={t})"
        )


# =========================================================================== #
#  SensorCheckpointMark                                                       #
# =========================================================================== #

class SensorCheckpointMark(CheckpointMark):
    """Checkpoint that records how many readings have been consumed.

    In a real implementation this might store a Kafka offset, an IoTDB
    session progress marker, or a database cursor position. Here we use
    a simple counter for demonstration.

    The finalize_checkpoint() callback is invoked by the runner AFTER
    the checkpoint has been durably committed. This is where you would
    acknowledge messages to a broker (e.g. Kafka commit, Pub/Sub ack).
    """

    def __init__(self, next_index: int, device_id: str):
        self.next_index = next_index
        self.device_id = device_id
        self.finalized = False

    def finalize_checkpoint(self) -> None:
        """Called after the runner commits this checkpoint.

        In production, this is where you would:
          - Kafka: commit the consumer offset
          - Pub/Sub: acknowledge the messages
          - IoTDB: mark the session progress
          - JDBC: update the high-water mark column
        """
        self.finalized = True

    def __repr__(self) -> str:
        return f"SensorCheckpoint(device={self.device_id}, next={self.next_index})"


# =========================================================================== #
#  SensorReader                                                               #
# =========================================================================== #

class SensorReader(UnboundedReader[SensorReading]):
    """Reads simulated sensor data for a single device.

    Each call to advance() generates a new reading with:
      - Temperature: random walk around a base (simulates real sensor noise)
      - Humidity: random walk around a base
      - Event time: monotonically increasing (simulates real event timestamps)

    The reader respects max_records_per_batch to simulate the "no data
    right now, come back later" pattern that real streaming sources exhibit.
    """

    def __init__(
        self,
        device_id: str,
        start_index: int = 0,
        max_records_per_batch: int = 5,
        base_temp: float = 22.0,
        base_humidity: float = 55.0,
        base_time: Optional[datetime] = None,
        interval: timedelta = timedelta(seconds=1),
    ):
        self._device_id = device_id
        self._index = start_index
        self._max_per_batch = max_records_per_batch
        self._batch_count = 0

        # Sensor simulation state
        self._temp = base_temp
        self._humidity = base_humidity
        self._base_time = base_time or datetime(2026, 1, 1, tzinfo=timezone.utc)
        self._interval = interval

        self._current: Optional[SensorReading] = None
        self._watermark = TIMESTAMP_MIN_VALUE
        self._rng = random.Random(hash(device_id) + start_index)

    def _generate_reading(self) -> SensorReading:
        """Generate a realistic sensor reading with random walk."""
        # Random walk: small perturbations around the current value
        self._temp += self._rng.gauss(0, 0.3)
        self._humidity += self._rng.gauss(0, 1.0)
        self._humidity = max(0, min(100, self._humidity))  # clamp to [0, 100]

        event_time = self._base_time + self._interval * self._index
        self._index += 1

        return SensorReading(
            device_id=self._device_id,
            temperature_c=round(self._temp, 1),
            humidity_pct=round(self._humidity, 0),
            event_time=event_time,
        )

    def start(self) -> bool:
        self._batch_count = 0
        self._current = self._generate_reading()
        self._watermark = self._current.event_time
        self._batch_count += 1
        return True

    def advance(self) -> bool:
        if self._batch_count >= self._max_per_batch:
            return False
        self._current = self._generate_reading()
        self._watermark = self._current.event_time
        self._batch_count += 1
        return True

    def get_current(self) -> SensorReading:
        if self._current is None:
            raise RuntimeError("No current reading -- call start() first")
        return self._current

    def get_current_timestamp(self) -> datetime:
        if self._current is None:
            raise RuntimeError("No current reading -- call start() first")
        return self._current.event_time

    def get_current_record_id(self) -> bytes:
        """Unique ID based on device + index. Enables runner-level dedup."""
        return f"{self._device_id}:{self._index - 1}".encode("utf-8")

    def get_watermark(self) -> datetime:
        """Watermark tracks the latest event time we have emitted.

        This is grounded in actual data: the runner uses this to advance
        the output watermark, which controls when downstream windows close.
        Compare this to PeriodicImpulse which uses wall-clock time --
        if sensor data arrives with a lag, PeriodicImpulse's watermark
        races ahead and late data gets dropped.
        """
        return self._watermark

    def get_checkpoint_mark(self) -> SensorCheckpointMark:
        return SensorCheckpointMark(
            next_index=self._index,
            device_id=self._device_id,
        )


# =========================================================================== #
#  SensorSource                                                               #
# =========================================================================== #

class SensorSource(UnboundedSource[SensorReading, SensorCheckpointMark]):
    """An unbounded source that generates IoT sensor readings.

    In production, this would wrap a connection to a message broker
    (Kafka, Pub/Sub), a database (IoTDB session queries), or a direct
    sensor protocol (MQTT). The interface is the same regardless of
    the backend -- that is the point of UnboundedSource.

    Splits partition by device_id, allowing parallel processing across
    workers. Each split gets its own reader that independently checkpoints.
    """

    def __init__(
        self,
        device_ids: Optional[list[str]] = None,
        max_records_per_batch: int = 5,
        base_temp: float = 22.0,
        base_humidity: float = 55.0,
    ):
        self._device_ids = device_ids or ["sensor-001"]
        self._max_per_batch = max_records_per_batch
        self._base_temp = base_temp
        self._base_humidity = base_humidity
        # When there is only one device, store it for create_reader
        self._device_id = self._device_ids[0] if len(self._device_ids) == 1 else None

    def split(self, desired_num_splits: int) -> list[SensorSource]:
        """Split by device: each sub-source handles a subset of devices.

        This is how Beam parallelizes reading. With 10 sensors and 5
        workers, each worker gets ~2 sensors to read independently.
        """
        if len(self._device_ids) <= 1:
            return [self]

        # Distribute devices across splits
        splits = []
        n = max(1, desired_num_splits)
        for i in range(n):
            subset = [
                d for j, d in enumerate(self._device_ids)
                if j % n == i
            ]
            if subset:
                splits.append(SensorSource(
                    device_ids=subset,
                    max_records_per_batch=self._max_per_batch,
                    base_temp=self._base_temp,
                    base_humidity=self._base_humidity,
                ))
        return splits or [self]

    def create_reader(
        self, checkpoint: Optional[SensorCheckpointMark] = None
    ) -> SensorReader:
        """Create a reader, optionally resuming from a checkpoint.

        When checkpoint is not None, the reader picks up from where it
        left off. No data is re-read, no duplicates are emitted. This
        is the fundamental advantage of checkpoint-based sources over
        the PeriodicImpulse + stateful dedup pattern.
        """
        device_id = self._device_id or self._device_ids[0]
        start_index = 0

        if checkpoint is not None:
            start_index = checkpoint.next_index
            device_id = checkpoint.device_id

        return SensorReader(
            device_id=device_id,
            start_index=start_index,
            max_records_per_batch=self._max_per_batch,
            base_temp=self._base_temp,
            base_humidity=self._base_humidity,
        )


# =========================================================================== #
#  Demo: drive the source through the SDF restriction tracker                 #
# =========================================================================== #

def demo_basic_reading():
    """Show basic sensor reading through the SDF wrapper."""
    print("=" * 70)
    print("1. BASIC READING: SensorSource through the SDF RestrictionTracker")
    print("=" * 70)

    source = SensorSource(
        device_ids=["thermostat-A1"],
        max_records_per_batch=5,
        base_temp=21.5,
        base_humidity=60.0,
    )

    restriction = _SDFUnboundedSourceRestriction(source=source)
    tracker = _SDFUnboundedSourceRestrictionTracker(restriction)

    print("\n  Reading first batch of sensor data:")
    out = [None]
    readings = []
    while tracker.try_claim(out):
        if out[0] is not None:
            reading = out[0].value
            readings.append(reading)
            print(f"    {reading}")
        else:
            break
        out = [None]

    print(f"\n  Read {len(readings)} readings from thermostat-A1")

    # Show watermark
    current = tracker.current_restriction()
    print(f"  Current watermark: {current.watermark}")
    print("  (Watermark tracks actual event times, not wall-clock)")


def demo_checkpoint_restore():
    """Show checkpoint/restore across simulated pipeline restarts."""
    print("\n" + "=" * 70)
    print("2. CHECKPOINT/RESTORE: surviving pipeline restarts")
    print("=" * 70)

    source = SensorSource(
        device_ids=["humidity-B2"],
        max_records_per_batch=3,
        base_temp=25.0,
        base_humidity=70.0,
    )

    # --- Run 1: read some data, take checkpoint ---
    print("\n  --- Pipeline run 1 ---")
    restriction = _SDFUnboundedSourceRestriction(source=source)
    tracker = _SDFUnboundedSourceRestrictionTracker(restriction)

    out = [None]
    run1_readings = []
    while tracker.try_claim(out):
        if out[0] is not None:
            run1_readings.append(out[0].value)
        else:
            break
        out = [None]

    for r in run1_readings:
        print(f"    {r}")

    # Take checkpoint (this is what the runner does at bundle commit)
    current = tracker.current_restriction()
    checkpoint = current.checkpoint
    print(f"\n  Checkpoint taken: {checkpoint}")

    # --- Simulate restart ---
    print("\n  *** PIPELINE RESTART ***")

    # --- Run 2: restore from checkpoint ---
    print("\n  --- Pipeline run 2 (restored from checkpoint) ---")
    restored_restriction = _SDFUnboundedSourceRestriction(
        source=source,
        checkpoint=checkpoint,
        watermark=current.watermark,
    )
    tracker2 = _SDFUnboundedSourceRestrictionTracker(restored_restriction)

    out = [None]
    run2_readings = []
    while tracker2.try_claim(out):
        if out[0] is not None:
            run2_readings.append(out[0].value)
        else:
            break
        out = [None]

    for r in run2_readings:
        print(f"    {r}")

    # Verify no overlap
    run1_ids = {r.event_time for r in run1_readings}
    run2_ids = {r.event_time for r in run2_readings}
    overlap = run1_ids & run2_ids
    print(f"\n  Run 1 readings: {len(run1_readings)}")
    print(f"  Run 2 readings: {len(run2_readings)}")
    print(f"  Overlapping event times: {len(overlap)}")
    print("  Zero overlap = checkpoint restored correctly, no duplicates.")


def demo_watermark_progression():
    """Show how watermarks advance based on actual data, not wall-clock."""
    print("\n" + "=" * 70)
    print("3. WATERMARK PROGRESSION: grounded in actual event times")
    print("=" * 70)

    source = SensorSource(
        device_ids=["pressure-C3"],
        max_records_per_batch=8,
        base_temp=20.0,
        base_humidity=45.0,
    )

    restriction = _SDFUnboundedSourceRestriction(source=source)
    tracker = _SDFUnboundedSourceRestrictionTracker(restriction)

    print("\n  Reading records and tracking watermark:")
    out = [None]
    watermarks = []
    count = 0
    while tracker.try_claim(out):
        if out[0] is not None:
            count += 1
            wm = out[0].watermark
            watermarks.append(wm)
            wm_str = wm.strftime("%H:%M:%S") if wm != TIMESTAMP_MIN_VALUE else "MIN"
            print(f"    Record {count}: event_time={out[0].timestamp.strftime('%H:%M:%S')}, watermark={wm_str}")
        else:
            break
        out = [None]

    # Verify monotonic
    is_monotonic = all(
        watermarks[i] <= watermarks[i + 1]
        for i in range(len(watermarks) - 1)
    )
    print(f"\n  Watermarks monotonically non-decreasing: {is_monotonic}")
    print("  The watermark advances with each reading because it reflects")
    print("  actual sensor event times, not an arbitrary wall-clock pulse.")


def demo_split_parallelism():
    """Show how multiple sensors can be processed in parallel."""
    print("\n" + "=" * 70)
    print("4. SPLIT PARALLELISM: distributing sensors across workers")
    print("=" * 70)

    source = SensorSource(
        device_ids=[
            "factory-floor-1",
            "factory-floor-2",
            "warehouse-A",
            "warehouse-B",
            "outdoor-weather",
        ],
        max_records_per_batch=2,
    )

    splits = source.split(desired_num_splits=3)
    print(f"\n  Source with 5 devices split into {len(splits)} sub-sources:")
    for i, s in enumerate(splits):
        print(f"    Worker {i}: devices = {s._device_ids}")

    print("\n  Each worker independently:")
    print("    - Reads from its assigned devices")
    print("    - Maintains its own checkpoint")
    print("    - Reports its own watermark")
    print("    - Can be restarted without affecting other workers")
    print("\n  This mirrors how the Java UnboundedSource.split() distributes")
    print("  work across Beam workers for parallel processing.")


# =========================================================================== #
#  Pipeline sketch (what the user code would look like with real Beam)         #
# =========================================================================== #

def show_pipeline_sketch():
    """Print what the user-facing pipeline code would look like."""
    print("\n" + "=" * 70)
    print("5. PIPELINE SKETCH: what user code looks like")
    print("=" * 70)
    print("""
  # With the SDF wrapper, user code is clean and Pythonic:

  import apache_beam as beam
  from beam_streaming_poc.unbounded_source import _SDFUnboundedSourceWrapper

  source = SensorSource(
      device_ids=["sensor-001", "sensor-002", "sensor-003"],
      max_records_per_batch=100,
  )

  with beam.Pipeline(options=pipeline_options) as p:
      readings = (
          p
          | "CreateSource" >> beam.Create([source])
          | "ReadSensors" >> beam.ParDo(_SDFUnboundedSourceWrapper())
      )

      # Now 'readings' is an unbounded PCollection of (SensorReading, record_id)
      # tuples with correct watermarks. You can apply any streaming transform:

      windowed = (
          readings
          | "ExtractTemp" >> beam.Map(lambda x: x[0].temperature_c)
          | "Window1Min" >> beam.WindowInto(
              beam.window.FixedWindows(60))
          | "MeanTemp" >> beam.combiners.Mean.Globally().without_defaults()
      )

  # The SDF wrapper handles:
  #   - Checkpoint persistence (survives restarts)
  #   - Watermark propagation (correct event-time processing)
  #   - Split/parallelism (multiple workers)
  #   - ProcessContinuation (fair scheduling)
  #
  # The user never has to think about these -- they just define their source.
""")


def main():
    print()
    print("IoT Sensor Streaming Demo")
    print("UnboundedSource SDF Wrapper for real-time sensor data")
    print()

    demo_basic_reading()
    demo_checkpoint_restore()
    demo_watermark_progression()
    demo_split_parallelism()
    show_pipeline_sketch()

    print("=" * 70)
    print("KEY TAKEAWAY")
    print("=" * 70)
    print("""
  The UnboundedSource SDF wrapper lets Python SDK users write streaming
  sources with the same semantics as the Java SDK:

    - Checkpointing via restriction persistence (not in-memory state)
    - Watermarks grounded in actual data (not wall-clock)
    - Parallel reading via split (not manual sharding)
    - Fair scheduling via ProcessContinuation (not busy-waiting)

  This enables native Python streaming for IoT pipelines, message queue
  consumers, database change streams, and any other unbounded data source
  -- without requiring a Java expansion service or cross-language bridge.
""")


if __name__ == "__main__":
    main()
