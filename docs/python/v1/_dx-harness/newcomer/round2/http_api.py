"""Day one, async: call a flaky inventory API with at most 8 requests in flight.

Written from the docs alone (README, controller.md, rate-controller.md,
retry-decorator.md). Transient failures are retried with jittered backoff; each
attempt is its own job with a latest-start deadline; each request has one
overall budget that cancels queueing and backoff (a started attempt finishes
in the controller, D-182, and its result is discarded).
"""

import asyncio
from dataclasses import dataclass

import httpx

import limitful
from limitful import (
    OutcomeClass,
    RateController,
    RejectedError,
    RetryContext,
    RetryExhaustedError,
    TimedOutError,
    exponential_backoff,
)

RETRYABLE_STATUSES = frozenset({408, 429, 500, 502, 503, 504})
REQUEST_BUDGET = 5.0  # seconds for every attempt and every backoff together
LATEST_START = 0.75  # seconds one attempt may wait for a slot


@dataclass(frozen=True, slots=True)
class StockLevel:
    sku: str
    available: int | None  # None: no trustworthy answer within the budget
    note: str = ""


def http_outcome(error: Exception, context: RetryContext) -> OutcomeClass:
    if isinstance(error, httpx.HTTPStatusError):
        if error.response.status_code in RETRYABLE_STATUSES:
            return "transient-failure"
        return "caller-error"  # 400, 404, 422: the same request fails the same way
    return "transient-failure"  # transport errors, a full queue, a missed start deadline


TRANSIENT = limitful.retry(
    attempts=4,
    backoff=exponential_backoff(base=0.1, maximum=1.0),
    on=(httpx.TransportError, httpx.HTTPStatusError, RejectedError, TimedOutError),
    classify=http_outcome,
)


async def get_stock(http: httpx.AsyncClient, sku: str) -> int:
    response = await http.get(f"/stock/{sku}")
    response.raise_for_status()
    return int(response.json()["available"])


async def stock_level(api: RateController, http: httpx.AsyncClient, sku: str) -> StockLevel:
    @TRANSIENT
    async def attempt() -> int:
        # Retry sits outside the controller: the backoff holds no slot, and every
        # attempt re-enters admission with its own latest-start deadline.
        return await api.run(get_stock, http, sku, deadline=LATEST_START)

    try:
        async with asyncio.timeout(REQUEST_BUDGET):  # cancels a queued attempt or a backoff
            return StockLevel(sku, await attempt())
    except TimedOutError as exc:  # before TimeoutError: it is one (controller.md)
        return StockLevel(sku, None, f"Limitful timeout during {exc.stage}")
    except TimeoutError:
        return StockLevel(sku, None, "gave up: request budget exhausted")
    except RetryExhaustedError as exc:
        return StockLevel(sku, None, f"{exc.attempts} attempts failed; last: {exc.last!r}")
    except httpx.HTTPStatusError as exc:  # a caller error: raised unchanged, never retried
        return StockLevel(sku, None, f"inventory answered {exc.response.status_code}")


async def main() -> None:
    skus = [f"SKU-{n:03d}" for n in range(40)]
    async with (
        httpx.AsyncClient(base_url="https://inventory.example.com", timeout=2.0) as http,
        RateController(8, max_queued=64, name="inventory") as api,  # drains before http closes
        asyncio.TaskGroup() as requests,
    ):
        lookups = [requests.create_task(stock_level(api, http, sku)) for sku in skus]
    for lookup in lookups:
        level = lookup.result()
        print(level.sku, level.available if level.available is not None else level.note)


if __name__ == "__main__":
    asyncio.run(main())
