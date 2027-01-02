"""The order in which queued jobs are selected.

Higher priority first, first in first out within a priority, and every 8th start
goes to the job that has been queued longest, so ordinary work keeps a turn.
D-112 leaves the band count and the aging rule undecided, so this is all in one
replaceable class.
"""

import bisect
from collections import OrderedDict
from collections.abc import Iterator

from ._jobs import Job

FAIR_EVERY = 8


class ReadyQueue:
    """The queued jobs of one scheduler. It holds them; it does not bound them."""

    __slots__ = ("_bands", "_priorities", "_size", "_taken")

    def __init__(self) -> None:
        # One FIFO per priority in use; OrderedDict so the head stays O(1).
        self._bands: dict[int, OrderedDict[Job, None]] = {}
        self._priorities: list[int] = []
        self._size = 0
        self._taken = 0

    def __len__(self) -> int:
        return self._size

    def __iter__(self) -> Iterator[Job]:
        for priority in reversed(self._priorities):
            yield from self._bands[priority]

    def add(self, job: Job) -> None:
        band = self._bands.get(job.priority)
        if band is None:
            band = self._bands[job.priority] = OrderedDict()
            bisect.insort(self._priorities, job.priority)
        band[job] = None
        self._size += 1

    def restore(self, job: Job) -> None:
        """Put back a job that was selected and did not start, in its old place."""
        self._taken -= 1  # it did not use its turn
        self.add(job)
        band = self._bands[job.priority]
        self._bands[job.priority] = OrderedDict.fromkeys(sorted(band, key=lambda j: j.sequence))

    def remove(self, job: Job) -> None:
        band = self._bands[job.priority]
        del band[job]
        self._size -= 1
        if not band:
            del self._bands[job.priority]
            self._priorities.remove(job.priority)

    def peek(self) -> Job | None:
        """The job that starts next, without changing anything."""
        if not self._size:
            return None
        if (self._taken + 1) % FAIR_EVERY == 0:
            return min(
                (next(iter(band)) for band in self._bands.values()), key=lambda j: j.sequence
            )
        return next(iter(self._bands[self._priorities[-1]]))

    def take(self, job: Job) -> None:
        """Remove the job that `peek` returned, counting its turn."""
        self.remove(job)
        self._taken += 1

    def has_ahead(self, priority: int) -> bool:
        """Whether `ahead_of(priority)` is not empty, without building it."""
        return bool(self._priorities) and self._priorities[-1] >= priority

    def ahead_of(self, priority: int) -> list[Job]:
        """The queued jobs that start before a new one of `priority`, in the order
        `peek` will select them while none leaves and none arrives.

        The order matters to a time gate: a fairness turn can pack the jobs tighter
        than priority order would, and a lower-priority job may take one.
        """
        if len(self._bands) < 2:
            return [job for job in self if job.priority >= priority]
        order = list(reversed(self._priorities))
        bands = [iter(self._bands[band]) for band in order]
        heads: list[Job | None] = [next(band) for band in bands]
        left = sum(len(self._bands[band]) for band in order if band >= priority)
        taken, top, ahead = self._taken, 0, list[Job]()
        while left:
            taken += 1
            while heads[top] is None:
                top += 1
            index, job = top, heads[top]
            if taken % FAIR_EVERY == 0:
                index, job = min(
                    ((i, head) for i, head in enumerate(heads) if head is not None),
                    key=lambda entry: entry[1].sequence,
                )
            assert job is not None  # `left` counts jobs that are still at a head or behind one
            heads[index] = next(bands[index], None)
            ahead.append(job)
            left -= job.priority >= priority
        return ahead
