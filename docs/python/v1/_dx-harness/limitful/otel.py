from collections.abc import Sequence

from opentelemetry.metrics import Meter
from opentelemetry.trace import Tracer
from opentelemetry.util.types import Attributes

from . import Subscription
from ._resources import Resource


def instrument(target: Resource, *, meter: Meter, tracer: Tracer, attributes: Attributes = None,
               allow_task_names: Sequence[str] = (), allow_group_names: Sequence[str] = ()) -> Subscription:
    raise NotImplementedError
