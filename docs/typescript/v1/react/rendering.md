# How the hooks behave under React's rules

Design only. This page states what [the hooks](./hooks.md) promise in each
situation React can put a component in. "Tried" means that a throwaway
prototype of the hooks did this with React 19.3 and the real `limitful` package.
"Not tried" means that it is a design claim, to be tested when the package is
built.

| Situation | `useSnapshot` | `useResource` | `useCancelOnUnmount`, `useUnmountSignal` | Tried |
| --- | --- | --- | --- | --- |
| StrictMode, extra render | Same value | `create` runs twice, one result is dropped | Nothing | Yes |
| StrictMode, extra effect run | Subscribes again | Stays open | Calls made before it are cancelled, later calls work | Yes |
| Unmount | Unsubscribes | Closes with `closeMode` | Cancels its calls | Yes |
| Call after unmount | | | Cancelled at once | Yes |
| Server render and hydration | First snapshot, no mismatch | Created, never called | Nothing | Yes, for `useSnapshot`, with the whole page hydrating at once |
| `<Activity>` hidden, then visible | Unsubscribes, subscribes again | Closes, then a new resource | Cancels, then a new signal | No |
| Fast Refresh | Subscribes again | Stays open | As in StrictMode | No |
| `deps` change | | New resource, old one closes | | No |

## StrictMode

In development, [StrictMode](https://react.dev/reference/react/StrictMode)
runs every effect, its cleanup, and the effect again. That breaks hand-written
code, as shown under [`useResource`](./hooks.md#useresource) and
[`useCancelOnUnmount`](./hooks.md#usecancelonunmount).

The hooks promise:

- **A resource from `useResource` is never closed while its component is
  mounted.** The close is put off until React has really unmounted the
  component. If the effect runs again first, the close is dropped.
- **A signal from `useCancelOnUnmount` or `useUnmountSignal` is renewed.** Calls made
  before the extra cleanup are cancelled, as a `fetch` in an effect would be.
  Calls made after it get a signal that is not aborted.

How `useResource` puts off the close is an implementation choice. The prototype
used a timer of zero milliseconds that the next effect run cancels. The cost is
that a real unmount closes one timer tick later, and a test with fake timers has
to let that timer run.

## Unmount

| You used | On unmount |
| --- | --- |
| A controller in a module, called directly | Nothing. Its calls go on. Right for work that must finish, such as saving. |
| A controller in a module, through `useCancelOnUnmount` | The calls of this component are cancelled. The controller and other components are not affected. |
| `useResource`, default | The resource closes with `drain`. What waits still runs. New calls get `controller-closed`. |
| `useResource` with `closeMode: "cancel-pending"` | What waits is cancelled. The signal of what runs aborts. |
| A query library with `{ signal }` | The library decides. See [the recipes](./query-libraries.md#simple-limit-the-fetcher). |

A cancelled call resolves. It does not reject, and nothing is thrown into a
component that is gone. Code after the `await` still runs, so it must expect
`{ type: "cancelled" }`.

The task keeps its slot until it has really ended. A task that ignores its
signal holds the slot after the unmount too. Pass the signal on.

## Activity

[`<Activity>`](https://react.dev/reference/react/Activity) hides a part of the
page and keeps its state. When it is hidden, React "will also destroy their
Effects". When it is visible again, React will "re-create their Effects".

The hooks treat hidden as unmounted. A hidden page should not hold places in a
shared queue.

- `useCancelOnUnmount` and `useUnmountSignal`: calls are cancelled when the part is
  hidden. Calls made after it is visible again work.
- `useResource`: the resource closes when the part is hidden. When it is
  visible again, the hook returns a **new** resource. Totals start at zero.
  Functions made with `useMemo(..., [resource])` are made again.
- `useSnapshot`: no updates while hidden. When visible again it reads a fresh
  snapshot.

This is not tried. One point needs a test when the package is built: React
runs the effects of child components before those of their parents. A child
effect that calls the resource in the very commit that makes the part visible
could still see the closed one.

## Concurrent rendering

- **Tearing.** `useSnapshot` is built on `useSyncExternalStore`, which exists
  so that all components of one render see the same snapshot. This was not
  tested here.
- **Renders that React throws away.** React may render a component and never
  commit it. Nothing in this package starts work during render. `useResource`
  only creates, and what it creates does nothing until it is called.
- **Never call a controlled function during render.** A call submits a job. Do
  it in an event handler or an effect.
- **Transitions.** "If the store is mutated during a non-blocking Transition
  update, React will fall back to performing that update as blocking"
  ([caveats](https://react.dev/reference/react/useSyncExternalStore#caveats)).
  A busy controller changes often. Select a small value, so that few of its
  events reach React at all.
- **Suspense.** React says: "It's not recommended to suspend a render based on a
  store value returned by `useSyncExternalStore`". Suspend on the promise of a
  call, through your query library or `use`. Do not suspend on a snapshot.

## Server rendering

The package is for client components. Its entry file starts with
`"use client"`.

### `useSnapshot`

`useSyncExternalStore` needs a server snapshot that is "the same between the
client and the server". The hook uses the first snapshot it read from the
source. On the server that is the state during the render. In the browser it is
the state when hydration starts, before any effect has run.

Both are idle if the resource was created for this page: with `useResource`, or
in a module that only the browser loads. Then the HTML and the first client
render match.

They may differ in two cases.

The first is a part of the page that hydrates late, behind a Suspense
boundary, after the browser has already used the controller. The hook must
then still return the snapshot from the start of hydration, so it has to keep
that one per source. This was not tried, and it needs a test when the package
is built.

The second is a controller in a module that the server also loads. That
controller serves every user of the server process. Its snapshot counts other
users' calls.

> Do not render the snapshot of a shared server controller into a page. It shows
> one user the activity of others, and it does not match what the browser
> renders. Show queue state only for resources the browser owns.

### `useResource`

On the server, `create` runs during the render, and the result is never called
and never closed. It holds no timer and no connection, so it needs no cleanup.

### Server Components

Hooks do not exist there: "Server Components cannot use most Hooks"
([`'use client'`](https://react.dev/reference/rsc/use-client#when-to-use-use-client)).
Use the core directly. It works in a Server Component, a route handler and a
server action.

```tsx
import { createRateController } from "limitful";

const crm = createRateController({ concurrency: 4 });

const loadUser = crm.wrap(({ userId }: { userId: string }, { signal }) =>
  getJson<User>(`https://crm.example.com/users/${userId}`, signal),
);

export default async function UserPage({ userId }: { userId: string }) {
  const user = await loadUser({ userId }).orThrow();
  return <h1>{user.name}</h1>;
}
```

React's `cache` removes repeated calls within one request. The controller limits
calls across all requests. They do different jobs, and work together.
