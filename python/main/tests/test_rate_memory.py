"""What a controller keeps alive, and what a submission costs in a deep queue.

Technical rows, so no case ids.
"""

import gc
import weakref

from _core_helpers import Bench, clean_loop, spawn  # noqa: F401

from limitful import RateController
from limitful.testing import settle


class Payload:
    pass


async def test_a_finished_job_keeps_no_arguments_alive() -> None:
    controller = RateController(100, execution_timeout=3_600)
    bench = Bench()
    long = spawn(controller.run(bench.job, "long"))  # its timer is the earliest
    await settle()
    refs: list[weakref.ref[Payload]] = []

    async def work(payload: Payload) -> None:
        return None

    for _ in range(25):
        payload = Payload()
        refs.append(weakref.ref(payload))
        await controller.run(work, payload)
        del payload
    await settle()
    gc.collect()
    alive = sum(ref() is not None for ref in refs)
    bench.release_all()
    await long
    await controller.aclose()
    assert alive == 0, f"{alive} finished jobs' arguments still reachable"
