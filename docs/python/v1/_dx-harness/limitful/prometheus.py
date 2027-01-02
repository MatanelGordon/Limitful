from collections.abc import Iterable, Sequence
from datetime import timedelta

from prometheus_client.core import Metric

from ._resources import NamedResource, Resource


class LimitfulCollector(Resource):
    """Copies frozen snapshots on the event loop; scrapes read the cached tuple."""

    def __init__(self, targets: Sequence[NamedResource], *, every: float | timedelta = 5.0) -> None:
        raise NotImplementedError

    def collect(self) -> Iterable[Metric]:
        raise NotImplementedError
