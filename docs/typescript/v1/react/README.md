# `@limitful/react`

**Status: design only.** Nothing here is built. These pages describe the
problems a React developer has with queues and limits, and the smallest package
that solves them. They do not record decisions: every open choice is listed
[below](#open-choices) with a recommendation, for the owner to decide. The
[questions](#questions-for-the-owner) come first.

The core API these pages build on is the one on `origin/feat/typescript-v1`
(commit `8da34d2`). The examples are type-checked against it. See
[how the examples were checked](#how-the-examples-were-checked).

## The short version

1. **Most React apps need no React package.** TanStack Query and SWR already
   cache, deduplicate and cancel. Wrap the function that fetches with the core,
   and call it from their fetcher. That is a recipe, not an API:
   [with TanStack Query and SWR](./query-libraries.md).
2. **The package is four hooks.** Each is for a problem that only React's
   lifecycle creates, and where the obvious code is wrong:
   [the hooks](./hooks.md).
3. **Ship it as its own package**, `@limitful/react`, and not as
   `limitful/react`: [one package or three?](./packaging.md)

## Questions for the owner

1. **Packaging.** Are separate packages (`@limitful/react`, `@limitful/node`)
   right, though you wrote `limitful/react`? `@limitful/node` is already built
   that way. [Choice 1](#1-separate-package-or-subpath-export)
2. **Size.** Is "recipes first, four hooks" the package you want? The other
   directions are no package at all (recipes only), or a larger one with a
   provider and `useProbe`. [Choices 3](#3-where-controllers-live) and
   [6](#6-a-hook-that-creates-a-probe)
3. **Unmount.** Should a resource that a component owns `drain` when the
   component unmounts (recommended), or `cancel-pending`?
   [Choice 4](#4-what-unmounting-does-to-a-resource-by-default)
4. **Core.** May the TypeScript lead be asked for two things in every
   resource: `snapshot()` returns the same object until something changes, and
   every change is followed by an event? The deferred retry queue does not do
   the second today. [Choice 2](#2-who-makes-snapshot-safe-for-react)
5. **React 18.** Support it, or React 19 only?
   [Choice 7](#7-which-react-versions)
6. **A name.** Is `useCancelOnUnmount` right for the hook that cancels a
   component's calls? [Choice 8](#8-names)

## Read in this order

| Page | What it answers |
| --- | --- |
| [query-libraries.md](./query-libraries.md) | What you write today with TanStack Query or SWR, and what changes |
| [hooks.md](./hooks.md) | The four hooks: the problem, the code today, a simple and an advanced example, the rules |
| [rendering.md](./rendering.md) | StrictMode, unmount, `<Activity>`, concurrent rendering, server rendering, Server Components |
| [packaging.md](./packaging.md) | Separate packages or subpath exports |

## Problems, and what solves each

| The developer's problem | What goes wrong today | Solved by |
| --- | --- | --- |
| A list starts 200 requests at once, and the API answers 429 | TanStack Query has no limit on parallel queries | The core, around the fetcher. [Recipe](./query-libraries.md#simple-limit-the-fetcher) |
| Prefetching slows down what the user is looking at | All requests are equal | The core's `priority`. [Recipe](./query-libraries.md#advanced-what-you-see-first-goes-first) |
| The API allows 10 calls per second | A concurrency limit does not express that | The core's throughput controller. [Recipe](./query-libraries.md#advanced-an-api-with-a-budget-per-second) |
| 200 rows each ask for one user, and the API has a bulk endpoint | 200 requests | The core's accumulator. [Recipe](./query-libraries.md#advanced-many-single-lookups-one-bulk-request) |
| Show "3 uploading, 12 waiting" | `useSyncExternalStore(controller.subscribe, controller.snapshot)` loops forever | [`useSnapshot`](./hooks.md#usesnapshot) |
| A dialog has its own queue | StrictMode closes it, and a closed controller never opens again | [`useResource`](./hooks.md#useresource) |
| The user leaves, and the old page's calls still wait in the shared queue | Calls from event handlers have no cleanup. The usual ref breaks in StrictMode. | [`useCancelOnUnmount`](./hooks.md#usecancelonunmount), [`useUnmountSignal`](./hooks.md#useunmountsignal) |

The first four need only `limitful`. The last three are the package.

## What the package leaves to others

A feature is here only if it solves a problem the tools below do not.

| Not in the package | Use instead | Why |
| --- | --- | --- |
| A cache, deduplication by key, refetching, loading and error state | [TanStack Query](https://tanstack.com/query/latest), [SWR](https://swr.vercel.app/) | They do it well, and Limitful works below them without knowing them |
| A hook that fetches, such as `useLimitedQuery` | The same | It would be a second, worse query library |
| Mutation state (`isPending`, `onSuccess`) | TanStack Query's `useMutation` | Its `scope` already runs mutations one after another |
| Debounce and throttle of input events | [TanStack Pacer](https://tanstack.com/pacer/latest/docs/overview), `use-debounce` | Limitful queues every call. For typing you want only the last one. |
| Polling for a component | `refetchInterval` of the query library | A [probe](../probe.md) is for a value your code also uses outside React. Read one you have with `useSnapshot`. |
| A provider and a registry of named controllers | A module, or React's own context | See [choice 3](#3-where-controllers-live) |
| The core, exported again | `limitful` | See [packaging](./packaging.md#a-third-question-should-limitfulreact-export-the-core-too) |

## Open choices

Each choice has its options, what speaks for and against them, and a
recommendation.

### 1. Separate package or subpath export

Argued on [its own page](./packaging.md). **Recommendation: separate packages.**

### 2. Who makes `snapshot()` safe for React

`useSyncExternalStore` needs the same object from `snapshot()` while nothing
changed. A probe already does that. A controller, an accumulator and a deferred
retry queue build a new object on every call. (Checked by calling each twice on
the built core.)

| Option | For | Against |
| --- | --- | --- |
| A. The hook remembers the snapshot between events | No change to the core. Works today. | The obvious code with `useSyncExternalStore` still loops. Every other binding (Vue, Svelte, Solid) must repeat the trick. |
| B. The core returns the same snapshot until an event | The obvious code works. Bindings for other frameworks become three lines. | Work in the core. Fields that change with time (`nextStartIn`, `availableCredits`) must be defined as "at the last event" or read another way. |
| C. Both | The hook works with any core version. The core gets safer to use. | Two places know about it |

**Recommendation: C.** Build the hook with A, and ask the TypeScript lead for B
in the core. The hook needs its own memory for the selector anyway.

Both A and B rest on one more rule: **every change of `snapshot()` is followed
by an event.** Without it, the screen shows old numbers until the next event.
Measured on the built core, by comparing the snapshot at the last event with
the real one every 3 ms:

| Resource | Changes without an event |
| --- | --- |
| Rate controller, throughput controller | None, apart from the fields that change with time |
| Probe | Not measured |
| Accumulator | `totals.batches`, for a moment |
| Deferred retry queue | Most of them. Submitting a job, starting to wait and starting a retry report nothing, and `attempt-failed` arrives before the job's status changes. |

So `useSnapshot` is right for controllers today, and **not yet for a deferred
retry queue**. That needs the events in the core first, and it is part of the
same request to the TypeScript lead.

### 3. Where controllers live

| Option | For | Against |
| --- | --- | --- |
| A. In a module (`api.ts`) | One limit for the whole app, which is what a limit on an API means. No lifecycle, no hook. Works on the server. | Tests share it unless they reset the module. On a server it is shared by all users, so its state must not be rendered. |
| B. In a component, with `useResource` | The right lifetime for a dialog or an editor. A fresh one per test. | Only that subtree can use it |
| C. A `<LimitfulProvider>` with named controllers | Familiar from TanStack Query | Names are strings, so types are lost. It is a registry, which the project avoids. React's context does the same in eight lines with the type kept. |

**Recommendation: A by default, B when the queue belongs to a part of the page,
and no provider in the package.** The [hooks page](./hooks.md#advanced-share-it-with-the-components-below)
shows B with React's own context.

### 4. What unmounting does to a resource by default

| Option | For | Against |
| --- | --- | --- |
| A. `drain`: what waits still runs | Nothing the user started is dropped. Same default as `close()` in the core. | Work may run for a component that is gone |
| B. `cancel-pending` | What React developers expect from a cleanup | A queued save is cancelled when the user leaves the page, and nobody sees the cancelled result |

**Recommendation: A.** The project's rule is that a default must not lose work.
`closeMode: "cancel-pending"` is one option away, and the examples show it for
work nobody needs afterwards.

### 5. What `useSnapshot` returns on the server

| Option | For | Against |
| --- | --- | --- |
| A. The first snapshot it read | No extra argument. Matches on hydration for resources the page owns. | A controller shared by all users of a server would show their activity |
| B. A required `serverSnapshot` argument | Nothing is rendered by accident | Every call needs a value the developer has to invent |
| C. Throw on the server | Safe | React then renders that part in the browser only, which surprises |

**Recommendation: A, with the warning in
[server rendering](./rendering.md#server-rendering).** Queue state is state of
the browser.

### 6. A hook that creates a probe

`useResource` refuses a probe, because a probe starts reading when it is
created, and React may create one and throw it away.

| Option | For | Against |
| --- | --- | --- |
| A. No such hook. Create the probe in a module, read it with `useSnapshot`. | Nothing new. Polling for a component is the query library's `refetchInterval`. | A probe that belongs to one component needs an effect written by hand |
| B. `useProbe(read, options)` that creates the probe in an effect | One line for that case | It is polling for a component again, which the query libraries already do |

**Recommendation: A.** Add B only if a real case appears that `refetchInterval`
cannot serve.

### 7. Which React versions

| Option | For | Against |
| --- | --- | --- |
| A. React 18 and 19 | `useSyncExternalStore` exists since 18. Nothing in the design needs 19. | Two versions to test |
| B. React 19 only | One version | Shuts out apps that have not moved |

**Recommendation: A.** The prototype ran on 19.3 only.

### 8. Names

| Name | Note |
| --- | --- |
| `useSnapshot` | Also the name of a hook in Valtio, which does the same kind of thing |
| `useResource` | New |
| `useCancelOnUnmount` | The first draft said `useControlled`, after the core's "controlled function". To a React developer, "controlled" means an input whose value comes from state, and component libraries have hooks of that name. The review caught it. |
| `useUnmountSignal` | New |

Longer names (`useLimitfulSnapshot`) would never clash.
**Recommendation: short names that say what happens.** An import says where a
name comes from.

## What is assumed and what was tried

The package is not built. To keep the design honest, a throwaway prototype of
the four hooks (about 100 lines, not in the repository) was run with React
19.3.1 and the built core of `8da34d2` in a simulated DOM.

| Claim | Result |
| --- | --- |
| `useSyncExternalStore(controller.subscribe, controller.snapshot)` fails | Confirmed: "The result of getSnapshot should be cached", then "Maximum update depth exceeded" |
| `useSnapshot` shows live counts without a loop, with a real controller | Confirmed |
| With a selector, a component renders only when the selected value changes | Confirmed: 2 renders for a run of 3 jobs, against 6 without |
| `useResource` in StrictMode stays open, and its calls succeed | Confirmed |
| `useResource` closes after a real unmount | Confirmed |
| `useResource` refuses a probe | Confirmed |
| `useCancelOnUnmount` cancels queued and running calls on unmount | Confirmed: the queued calls never ran |
| A call after unmount is cancelled at once | Confirmed |
| Server render, then hydration, without a mismatch | Confirmed for `useSnapshot` |
| The status of a deferred retry job through a selector | **Only the final status.** The states in between arrive late or not at all. See [choice 2](#2-who-makes-snapshot-safe-for-react). |
| The snapshot of a controller never changes without an event | Confirmed for a rate and a throughput controller. Not true for an accumulator and a deferred retry queue. |

Not tried, and therefore assumed: `<Activity>`, Fast Refresh, a change of
`deps`, React 18, a Suspense boundary that hydrates late, and any bundler.
`useCancelOnUnmount` joins two signals with
`AbortSignal.any`, which needs Node.js 20.3 or a browser from 2024. An older
target needs a few lines more.

These pages also assume two things about the core that are true at `8da34d2`
but are not written down as a contract:

- A listener of a controller runs after the state has changed, so a
  `snapshot()` taken inside it is current.
- A controller, an accumulator and a deferred retry queue hold no timer and do
  no work until they are called.

## Prior art

| Source | What it shows |
| --- | --- |
| [TanStack Query: parallel queries](https://tanstack.com/query/latest/docs/framework/react/guides/parallel-queries) | Queries run in parallel "to maximize fetching concurrency". There is no limit to set. |
| [TanStack Query: query cancellation](https://tanstack.com/query/latest/docs/framework/react/guides/query-cancellation) | Every query function gets an `AbortSignal`. It aborts when the query is no longer needed, if the signal was used. |
| [TanStack Query: query retries](https://tanstack.com/query/latest/docs/framework/react/guides/query-retries) | Three retries by default, with a delay that doubles from one second |
| [TanStack Query: mutation scopes](https://tanstack.com/query/latest/docs/framework/react/guides/mutations#mutation-scopes) | "All mutations with the same `scope.id` will run in serial" |
| [SWR: API](https://swr.vercel.app/docs/api) | `dedupingInterval` is 2 seconds. The fetcher gets no signal. |
| [TanStack Pacer](https://tanstack.com/pacer/latest/docs/overview) | Debounce, throttle, rate limit, queue and batch, with a React package of hooks. It is in beta. It is the nearest neighbour, and the reason this package has no debounce. |
| [batshit](https://github.com/yornaath/batshit) | Batches lookups of one moment for TanStack Query. The accumulator recipe covers the same case. |
| [React: `useSyncExternalStore`](https://react.dev/reference/react/useSyncExternalStore) | The contract for `snapshot()` and `subscribe()`, the server snapshot, and the caveat about transitions |
| [React: StrictMode](https://react.dev/reference/react/StrictMode) | The extra render and the extra effect run in development |
| [React: `<Activity>`](https://react.dev/reference/react/Activity) | Hidden parts lose their effects and keep their state |
| [React: `'use client'`](https://react.dev/reference/rsc/use-client) | Hooks are not available in Server Components |
| [Zustand](https://github.com/pmndrs/zustand), [XState](https://stately.ai/docs/xstate), [Nano Stores](https://github.com/nanostores/nanostores) | The two ways to package a React binding. See [packaging](./packaging.md#what-other-libraries-do). |

## How the examples were checked

Every `ts` and `tsx` block of these pages is compiled, except two import
listings on the packaging page.

```sh
docs/typescript/v1/react/_check/check.sh
```

The [script](./_check/check.mjs) takes the core from `origin/feat/typescript-v1`,
builds its declarations, and compiles every block with TypeScript 7.0.2 in
strict mode against:

- the real `limitful` package,
- the proposed declarations in
  [limitful-react.d.ts](./_check/limitful-react.d.ts),
- the real types of React 19, TanStack Query 5 and SWR 2.

Names of your application, such as `getJson` and `User`, are declared in
[app.d.ts](./_check/app.d.ts). The check proves that the examples fit the types.
It does not run them. What was run is in
[the table above](#what-is-assumed-and-what-was-tried).

The core branch moves. The script prints the commit it used. The last run was
against `d5fce7a`, which differs from `8da34d2` only in tests and CI.
