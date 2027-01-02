# With TanStack Query and SWR

You need no React package for this page. TanStack Query and SWR already cache,
deduplicate, refetch and cancel. They do not limit how much runs at once.
`limitful` does that, one level below them: around the function that fetches.

In these pages, functions such as `getJson` and types such as `User` are yours.

## The problem: a list starts 200 requests

A table shows 200 rows. Every row loads its own data.

```tsx
import { useQuery } from "@tanstack/react-query";

function UserRow({ userId }: { userId: string }) {
  const { data } = useQuery({
    queryKey: ["user", userId],
    queryFn: ({ signal }) => getJson<User>(`/api/users/${userId}`, signal),
  });
  return <li>{data?.name ?? "…"}</li>;
}
```

TanStack Query starts all 200 at once. Its guide on
[parallel queries](https://tanstack.com/query/latest/docs/framework/react/guides/parallel-queries)
says they run "at the same time so as to maximize fetching concurrency", and it
has no option for a limit. Over HTTP/2 all 200 reach the server together. The
API answers some of them with 429. TanStack Query then retries each failed one
up to three times, so the burst comes back.

The usual fix today is a hand-made limiter around `queryFn`. It has no queue
bound, and a row that scrolls away keeps its place in line.

## Simple: limit the fetcher

Create the controller once, next to your API code. Wrap the function. Call the
wrapped function from `queryFn`.

```tsx
// api.ts
import { createRateController } from "limitful";

const api = createRateController({ concurrency: 6 });

export const loadUser = api.wrap(
  ({ userId }: { userId: string }, { signal }) =>
    getJson<User>(`/api/users/${userId}`, signal),
);
```

<!-- dx: continues -->
```tsx
// UserRow.tsx
import { useQuery } from "@tanstack/react-query";

function UserRow({ userId }: { userId: string }) {
  const { data } = useQuery({
    queryKey: ["user", userId],
    queryFn: ({ signal }) => loadUser({ userId }, { signal }).orThrow(),
  });
  return <li>{data?.name ?? "…"}</li>;
}
```

Six requests run at a time. The other 194 wait in the queue. The component did
not change, apart from the function it calls.

Three details matter:

| Detail | Why |
| --- | --- |
| `.orThrow()` | A call resolves with a result and never rejects. TanStack Query and SWR learn about failure from a rejected promise. |
| `{ signal }` as the second argument of the call | TanStack Query aborts this signal when the query is no longer needed. A queued call then leaves the queue and never starts. |
| `{ signal }` as the second parameter of your function | This is the signal of the running task. Pass it to `fetch`, so that a cancelled request really stops and frees its slot. |

TanStack Query cancels only if the signal is used: "if you consume the
`AbortSignal`, the Promise will be cancelled"
([query cancellation](https://tanstack.com/query/latest/docs/framework/react/guides/query-cancellation)).
Passing it to the call counts as using it.

### Where the controller lives

Put it in a module, as above. The limit describes the API, not a component, so
every component that calls the API must share it. A controller that nothing calls
does nothing: it has no timer and needs no cleanup.

See [where controllers live](./README.md#3-where-controllers-live) for the cases
in which a module is the wrong place.

## One owner for retries

TanStack Query retries a failed query three times by default, and waits 1, 2
and 4 seconds
([query retries](https://tanstack.com/query/latest/docs/framework/react/guides/query-retries)).
Each retry calls `queryFn` again, so it goes through the queue again. That
works well. Do not add [`withRetry`](../retry-decorator.md) inside as well.
Three retries are four tries by the query. With `attempts: 3` inside, each try
is up to three requests, so one failure costs up to twelve.

Choose one owner:

| Owner | Use it when |
| --- | --- |
| TanStack Query (the default) | You use it for everything. Its retry state shows in `failureCount`. |
| `withRetry`, with `retry: false` in the query | The function is also called outside TanStack Query, or you need `classify` and `Retry-After` handling. |

A full queue is not a reason to retry. The retry would join the same full
queue a second later. Tell TanStack Query:

<!-- dx: continues -->
```tsx
import { LimitfulException } from "limitful";
import { QueryClient } from "@tanstack/react-query";

const refusals = ["queue-full", "waiting-room-full", "controller-closed"];

const isRefusal = (error: unknown) =>
  error instanceof LimitfulException && refusals.includes(error.error.type);

const queryClient = new QueryClient({
  defaultOptions: {
    queries: { retry: (failures, error) => failures < 3 && !isRefusal(error) },
  },
});
```

The query then shows its error state at once, so the row needs a way to try
again. Better, give the queue enough room. The default bound is 1024 queued
calls. A page that can ask for more at once needs a larger `maxQueued`, or
`overflow: { type: "wait", maxWaiting: 5_000 }`.

## Advanced: what you see first goes first

The page prefetches the next screen while the user reads this one. Prefetches
must not delay what is visible. Give them a lower priority:

<!-- dx: continues -->
```tsx
function prefetchUser(userId: string) {
  return queryClient.prefetchQuery({
    queryKey: ["user", userId],
    queryFn: ({ signal }) =>
      loadUser({ userId }, { signal, priority: -2 }).orThrow(),
  });
}
```

Higher priorities start sooner. Every eighth start goes to the oldest call, so a
prefetch is never starved.

**One trap.** TanStack Query shares a request between everything that asks for
the same key. If the user opens that screen while its prefetch still waits, the
screen's `useQuery` joins the prefetch. What is now visible waits at priority
-2. Cancel the prefetch when the user navigates. Its signal takes the call out
of the queue, and the screen then asks again at the normal priority:

<!-- dx: continues -->
```tsx
/** Call this when the user opens the screen, before it renders. */
function stopPrefetch(userId: string) {
  return queryClient.cancelQueries({ queryKey: ["user", userId] });
}
```

This last step was not run.

## Advanced: an API with a budget per second

The API allows 10 calls per second for your key. More than that returns 429
for everyone who uses the key. A concurrency limit does not express this. A
throughput controller does:

```tsx
import { createThroughputController, seconds } from "limitful";

const api = createThroughputController({
  limit: 10,
  per: seconds(1),
  strategy: { type: "sliding-window" },
});

export const search = api.wrap(({ text }: { text: string }, { signal }) =>
  getJson<User[]>(`/api/search?q=${encodeURIComponent(text)}`, signal),
);
```

This limits how often the API is called. It does not decide which keystroke is
worth a call. For that, debounce the input first. See
[what this package leaves to others](./README.md#what-the-package-leaves-to-others).

## Advanced: many single lookups, one bulk request

The API has `POST /api/users/bulk`, but every row asks for one user. An
accumulator collects the single lookups of one moment into one request, and
gives every row its own result.

```tsx
import { useQuery } from "@tanstack/react-query";
import { createAsyncAccumulator, milliseconds, type Result } from "limitful";

type NotFound = { type: "not-found"; userId: string };

const users = createAsyncAccumulator(
  async (
    lookups: readonly { userId: string }[],
    { signal },
  ): Promise<Result<User, NotFound>[]> => {
    const ids = lookups.map((lookup) => lookup.userId);
    const found = await postJson<User[]>("/api/users/bulk", { ids }, signal);
    return ids.map((userId) => {
      const user = found.find((it) => it.id === userId);
      return user
        ? { ok: true, value: user }
        : { ok: false, error: { type: "not-found", userId } };
    });
  },
  { maxBatchSize: 50, accumulationInterval: milliseconds(10) },
);

function UserRow({ userId }: { userId: string }) {
  const { data } = useQuery({
    queryKey: ["user", userId],
    queryFn: ({ signal }) => users.submit({ userId }, { signal }).orThrow(),
  });
  return <li>{data?.name ?? "…"}</li>;
}
```

200 rows become 4 requests. [batshit](https://github.com/yornaath/batshit) solves
the same problem for TanStack Query. Use the accumulator if you also need a
bound on the queue, weights, or the batches to go through a controller.

## SWR

The same recipe works. Call the wrapped function in the fetcher and unwrap it.

<!-- dx: continues -->
```tsx
import useSWR from "swr";
import { createRateController, seconds, startWithin } from "limitful";

const api = createRateController({ concurrency: 6 });

const loadUser = api.wrap(({ userId }: { userId: string }, { signal }) =>
  getJson<User>(`/api/users/${userId}`, signal),
);

function UserName({ userId }: { userId: string }) {
  const { data } = useSWR(["user", userId], () =>
    loadUser(
      { userId },
      { startDeadline: startWithin(seconds(10)) },
    ).orThrow(),
  );
  return <span>{data?.name ?? "…"}</span>;
}
```

One difference: the [SWR API](https://swr.vercel.app/docs/api) gives the fetcher
no `AbortSignal`. A request that is no longer needed keeps its place in the
queue. `startDeadline` limits the damage: a call that could not start within 10
seconds is removed instead of running late for nobody.

Do not use [`useCancelOnUnmount`](./hooks.md#usecancelonunmount) inside an SWR fetcher.
SWR shares one fetch between all components with the same key. If the component
that started it unmounts, the others would get a cancelled result.

## Suspense and `use`

A call returns a native promise, so `use(promise)` and the Suspense hooks of the
query libraries work. Two things to know:

- The time a call waits in the queue is part of the time the fallback shows.
- TanStack Query does not cancel queries of its Suspense hooks ("Cancellation
  does not work when working with `Suspense` hooks"). Their queued calls stay
  queued when the component goes away. `startDeadline` helps here too.

## On the server

The same `api.ts` works in a server component, a route handler or a loader.
There the module lives once per server process, so the controller limits all
requests of all users together. That is what protects the API behind it.

It is one limit per process, not per deployment. Ten serverless instances with
`concurrency: 6` can run 60 calls. Share the limit with
[`@limitful/redis`](../redis-synchronization.md) if it must hold across them.
