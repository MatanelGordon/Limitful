"""The bounded queue, its waiting room, and the rule that says when a batch is full."""

from collections import OrderedDict, deque
from dataclasses import dataclass
from typing import Generic, Literal, TypeVar

from ._records import DueCause, Item

I = TypeVar("I")  # noqa: E741  # the name the docs and the type stub use for the item type


@dataclass(frozen=True, slots=True)
class Selection(Generic[I]):
    """The head of the queue that forms the next batch.

    `full` names the bound that closed it, or is `None` while it has room.
    `carried` is the first item left out because its weight did not fit.
    """

    count: int
    weight: int
    full: Literal["size", "weight"] | None
    carried: Item[I] | None = None


class Forming(Generic[I]):
    """The queued items in arrival order and the callers waiting to join them."""

    def __init__(self, *, max_size: int | None, max_weight: int | None) -> None:
        self.max_size = max_size
        self.max_weight = max_weight
        # OrderedDict: removal from anywhere and reading the head are both O(1).
        self.queue: OrderedDict[Item[I], None] = OrderedDict()
        self.waiting: OrderedDict[Item[I], None] = OrderedDict()
        self.queued_weight = 0
        # "Everything admitted up to this number must leave with the next free
        # slot, and why", oldest first. Marking a backlog is O(1), not a walk.
        self._due: deque[tuple[int, DueCause]] = deque()

    def mark_due(self, through: int, cause: DueCause) -> None:
        """Make the items admitted up to `through` due; earlier marks keep their cause."""
        if not self._due or through > self._due[-1][0]:
            self._due.append((through, cause))

    def due_cause(self) -> DueCause | None:
        """Why the oldest item must leave now, or `None` while its window runs."""
        head = self.head()
        if head is None:
            return None
        while self._due and self._due[0][0] < head.seq:
            self._due.popleft()
        return self._due[0][1] if self._due else None

    def push(self, item: Item[I]) -> None:
        """Append `item` to the queue."""
        self.queue[item] = None
        self.queued_weight += item.weight

    def remove(self, item: Item[I]) -> None:
        """Take `item` out of the queue, wherever it is."""
        del self.queue[item]
        self.queued_weight -= item.weight

    def head(self) -> Item[I] | None:
        """The oldest queued item."""
        return next(iter(self.queue), None)

    def is_full(self) -> bool:
        """Whether the queue already holds a batch that nothing more can join."""
        if self.max_size is not None and len(self.queue) >= self.max_size:
            return True
        return self.max_weight is not None and self.queued_weight >= self.max_weight

    def select(self) -> Selection[I]:
        """Which items the next batch would take. An over-max item is taken alone."""
        count = 0
        weight = 0
        for item in self.queue:
            if count == self.max_size:
                return Selection(count, weight, "size")
            if self.max_weight is not None and count and weight + item.weight > self.max_weight:
                return Selection(count, weight, "weight", item)
            count += 1
            weight += item.weight
            if self.max_weight is not None and weight >= self.max_weight:
                return Selection(count, weight, "weight")
        return Selection(count, weight, "size" if count == self.max_size else None)

    def take(self) -> tuple[list[Item[I]], Selection[I]]:
        """Remove and return the next batch's items."""
        selection = self.select()
        items: list[Item[I]] = []
        for _ in range(selection.count):
            item = self.queue.popitem(last=False)[0]
            self.queued_weight -= item.weight
            items.append(item)
        return items, selection
