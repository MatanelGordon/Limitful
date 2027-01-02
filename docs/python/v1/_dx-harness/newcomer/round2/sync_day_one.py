"""Day one, sync: a plain script whose worker threads share one limit.

Written from sync.md alone. Nothing here is `async def` except the lifespan and
the one function Limitful runs. `limitful.sync.LoopThread` runs one event loop
in a background thread; sixteen worker threads submit to it and each blocks
only itself. At most 5 order lookups are in flight across every thread, and the
lifespan's `async with` order drains the controller before the client closes.
"""

import csv
from collections.abc import AsyncGenerator
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager
from dataclasses import dataclass
from functools import partial
from pathlib import Path

import httpx

from limitful import RateController, RejectedError, TimedOutError
from limitful.sync import LoopThread

WORKERS = 16


@dataclass(frozen=True, slots=True)
class Orders:
    http: httpx.AsyncClient
    limit: RateController


@asynccontextmanager
async def orders_lifespan() -> AsyncGenerator[Orders]:
    async with (
        httpx.AsyncClient(base_url="https://orders.example.com") as http,
        RateController(5, max_queued=200, queue_wait_timeout=10.0, name="orders") as limit,
    ):
        yield Orders(http, limit)


async def fetch_status(http: httpx.AsyncClient, order_id: str) -> str:
    response = await http.get(f"/orders/{order_id}")
    response.raise_for_status()
    return str(response.json()["status"])


def order_status(bridge: LoopThread[Orders], order_id: str) -> str:
    orders = bridge.resources
    try:
        # Blocks this worker thread only; every thread shares the controller's budget.
        return bridge.call(orders.limit.run, fetch_status, orders.http, order_id, timeout=30.0)
    except RejectedError:
        return "busy: queue full"
    except TimedOutError as exc:  # Limitful's own stage timeout; check before TimeoutError
        return f"timed out during {exc.stage}"
    except TimeoutError:
        return "gave up after 30 s (a started lookup still finishes)"
    except httpx.HTTPError as exc:
        return f"error: {exc}"


def main() -> None:
    with Path("orders.csv").open(newline="") as file:
        order_ids = [row["order_id"] for row in csv.DictReader(file)]

    with LoopThread(orders_lifespan, name="orders-bridge") as bridge:
        lookup = partial(order_status, bridge)
        with ThreadPoolExecutor(max_workers=WORKERS) as pool:
            for order_id, status in zip(order_ids, pool.map(lookup, order_ids), strict=True):
                print(order_id, status)


if __name__ == "__main__":
    main()
