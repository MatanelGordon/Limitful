"""Limit idempotent GETs. Each caller can cancel its own request, even mid-read."""

import asyncio

import httpx

from limitful import OutcomeClass, RateController, RetryContext, exponential_backoff, retry


def classify(error: Exception, context: RetryContext) -> OutcomeClass:
    if isinstance(error, (httpx.ConnectError, httpx.ConnectTimeout, httpx.ReadTimeout)):
        return "transient-failure"
    if isinstance(error, httpx.HTTPStatusError) and error.response.status_code in {502, 503, 504}:
        return "overloaded"
    return "ignore"


@retry(attempts=3, classify=classify, backoff=exponential_backoff(base=0.1, maximum=1.0))
async def attempt(api: RateController, http: httpx.AsyncClient, sku: str) -> bytes:
    # Admission per attempt, not around the backoff. slot keeps I/O in this task.
    async with api.slot(deadline=0.5):
        response = await http.get(f"/stock/{sku}")
        response.raise_for_status()
        return response.content


async def stock(api: RateController, http: httpx.AsyncClient, sku: str) -> bytes:
    async with asyncio.timeout(4.0):  # the whole request, including waits and retries
        return await attempt(api, http, sku)


async def main() -> None:
    skus = [f"SKU-{n}" for n in range(24)]
    async with (
        httpx.AsyncClient(base_url="https://inventory.example.com", timeout=1.0) as http,
        RateController(8, max_queued=32) as api,
        asyncio.TaskGroup() as requests,
    ):
        jobs = {sku: requests.create_task(stock(api, http, sku)) for sku in skus}
    for sku, job in jobs.items():
        print(sku, job.result())


if __name__ == "__main__":
    asyncio.run(main())
