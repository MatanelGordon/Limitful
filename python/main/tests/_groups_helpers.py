"""A fake child and a small harness around `GroupTable`, with explicit times."""

from collections.abc import Callable

from limitful import GroupConfig
from limitful._events import EventHub
from limitful._groups import GroupTable
from limitful.testing import EventRecorder

TTL = 10.0


class FakeChild:
    """A child that is busy while `work` is not zero."""

    def __init__(self, key: str, config: GroupConfig) -> None:
        self.key = key
        self.config = config
        self.work = 0
        self.unused = False
        self.closed = 0
        self.idle_reads = 0
        self.close_error: BaseException | None = None
        self.on_close: Callable[[], None] | None = None

    @property
    def idle(self) -> bool:
        self.idle_reads += 1
        return self.work == 0

    def close(self) -> None:
        assert self.work == 0, "a child with live work was closed"
        self.closed += 1
        if self.on_close is not None:
            self.on_close()
        if self.close_error is not None:
            raise self.close_error


def one_slot(key: str) -> GroupConfig:
    return GroupConfig.rate(1, max_queued=1)


class Harness:
    """One table, what it was asked to configure and build, and its events."""

    def __init__(
        self,
        *,
        max_active_groups: int = 3,
        configure_group: Callable[[str], GroupConfig] = one_slot,
        idle_time_to_live: float = TTL,
    ) -> None:
        self.configured: list[str] = []
        self.built: list[FakeChild] = []
        self.hub = EventHub()
        self.recorder = EventRecorder()
        self.subscription = self.hub.subscribe(self.recorder)

        def configure(key: str) -> GroupConfig:
            self.configured.append(key)
            return configure_group(key)

        def create_child(key: str, config: GroupConfig) -> FakeChild:
            child = FakeChild(key, config)
            self.built.append(child)
            return child

        self.table: GroupTable[FakeChild] = GroupTable(
            configure_group=configure,
            create_child=create_child,
            idle_time_to_live=idle_time_to_live,
            max_active_groups=max_active_groups,
            source="tenants",
            hub=self.hub,
        )

    def start(self, key: str, now: float) -> FakeChild:
        """Submit one piece of work that stays running."""

        def into(child: FakeChild) -> FakeChild:
            child.work += 1
            return child

        return self.table.submit(key, now, into)

    def finish(self, key: str, now: float) -> None:
        """End one piece of work and tell the table, as a controller must."""
        child = self.table.get(key)
        assert child is not None
        child.work -= 1
        self.table.observe(key, now)

    def touch(self, key: str, now: float) -> FakeChild:
        """One piece of work that starts and ends at `now`."""
        child = self.start(key, now)
        self.finish(key, now)
        return child
