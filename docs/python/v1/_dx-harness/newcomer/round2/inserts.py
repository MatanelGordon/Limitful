"""Day one, async: batch sensor readings into SQLite from many concurrent producers.

Written from async-accumulator.md and observability.md. A producer calls
`await writer.submit(reading)` and is acknowledged only after the row's
transaction committed. The queue is bounded; a producer that finds it full waits
in a bounded waiting room instead of being rejected, and a producer the waiting
room cannot hold is told so. Leaving `async with writer` flushes the last partial
batch and waits for it, inside the subscription so its `BatchFinished` is seen.
"""

import asyncio
import sqlite3
from collections.abc import Sequence
from contextlib import closing
from dataclasses import dataclass
from pathlib import Path

from limitful import (
    AsyncAccumulator,
    BatchFinished,
    LimitfulEvent,
    Wait,
    WaitingRoomFullError,
)

DB = Path("readings.db")
PRODUCERS = 48
READINGS_PER_PRODUCER = 25


@dataclass(frozen=True, slots=True)
class Reading:
    sensor: str
    celsius: float


def insert_rows(rows: Sequence[Reading]) -> list[bool | Exception]:
    # closing() closes the connection; `with db` commits, or rolls back on error.
    with closing(sqlite3.connect(DB)) as db, db:
        db.execute("CREATE TABLE IF NOT EXISTS readings (sensor TEXT, celsius REAL)")
        db.executemany("INSERT INTO readings VALUES (?, ?)", [(r.sensor, r.celsius) for r in rows])
    return [True for _ in rows]  # one entry per input, in input order


async def write_batch(rows: Sequence[Reading]) -> list[bool | Exception]:
    return await asyncio.to_thread(insert_rows, rows)  # one transaction per batch, off the loop


async def produce(writer: AsyncAccumulator[Reading, bool], sensor: str) -> int:
    committed = 0
    for n in range(READINGS_PER_PRODUCER):
        try:
            committed += await writer.submit(Reading(sensor, 20.0 + n / 10))
        except WaitingRoomFullError:  # bounded everywhere: announced, never silent
            print(sensor, "dropped a reading: the writer is saturated")
    return committed


def report(event: LimitfulEvent) -> None:
    if isinstance(event, BatchFinished):
        print(f"batch {event.batch_id}: {event.outcome} in {event.duration * 1000:.0f} ms")


async def main() -> None:
    writer = AsyncAccumulator(
        write_batch,
        max_batch_size=200,
        accumulation_interval=0.05,
        max_queued=256,
        overflow=Wait(max_waiting=PRODUCERS),  # backpressure: producers wait, bounded
        max_concurrent_batches=1,  # SQLite: one writer at a time
        name="readings",
    )
    with writer.subscribe(report):
        async with writer:  # exit drains: the last partial batch is written and awaited
            async with asyncio.TaskGroup() as producers:
                tasks = [
                    producers.create_task(produce(writer, f"sensor-{n:02d}"))
                    for n in range(PRODUCERS)
                ]
    total = sum(task.result() for task in tasks)
    print("committed", total, "of", PRODUCERS * READINGS_PER_PRODUCER)


if __name__ == "__main__":
    asyncio.run(main())
