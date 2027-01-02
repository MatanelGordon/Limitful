"""Acknowledge each producer's row only after the SQLite transaction commits."""

import asyncio
import sqlite3
from collections.abc import Sequence
from contextlib import closing
from dataclasses import dataclass

from limitful import AsyncAccumulator


@dataclass(frozen=True, slots=True)
class Reading:
    sensor: int
    sample: int


def insert(rows: Sequence[Reading]) -> list[int | Exception]:
    with closing(sqlite3.connect("readings.db")) as db, db:
        db.execute("CREATE TABLE IF NOT EXISTS readings (sensor INTEGER, sample INTEGER)")
        db.executemany("INSERT INTO readings VALUES (?, ?)", [(r.sensor, r.sample) for r in rows])
    return [1 for _ in rows]


async def batch(rows: Sequence[Reading]) -> list[int | Exception]:
    return await asyncio.to_thread(insert, rows)


async def produce(writer: AsyncAccumulator[Reading, int], sensor: int) -> int:
    committed = 0
    for sample in range(50):
        committed += await writer.submit(Reading(sensor, sample))
    return committed


async def main() -> None:
    # One outstanding row per producer. Join producers before draining the writer.
    async with AsyncAccumulator(
        batch, max_batch_size=16, accumulation_interval=0.05, max_queued=32,
        max_concurrent_batches=1, name="readings",
    ) as writer:
        async with asyncio.TaskGroup() as producers:
            tasks = [producers.create_task(produce(writer, sensor)) for sensor in range(24)]
    print("committed", sum(t.result() for t in tasks))


if __name__ == "__main__":
    asyncio.run(main())
