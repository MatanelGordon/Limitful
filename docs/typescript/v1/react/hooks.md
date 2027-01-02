# The hooks of `@limitful/react`

Design only. Nothing on this page is built. The declarations are in
[limitful-react.d.ts](./_check/limitful-react.d.ts), and every example on this
page type-checks against them and against the real `limitful` package.

The package has four hooks. Each exists for one problem that the core cannot
solve, because the answer depends on when React mounts, renders and unmounts.

| Hook | Problem |
| --- | --- |
| [`useSnapshot`](#usesnapshot) | Show the state of a queue. The obvious code loops forever. |
| [`useResource`](#useresource) | A component owns a queue. StrictMode closes it for good. |
| [`useCancelOnUnmount`](#usecancelonunmount) | The user leaves. The calls of the old page still wait in the queue. |
| [`useUnmountSignal`](#useunmountsignal) | The same, for anything that takes a signal. |

If you use TanStack Query or SWR for all your requests, read
[the recipes](./query-libraries.md) first. You may need none of these.

## `useSnapshot`

### The problem

A page uploads files through a controller. It should show "3 uploading, 12
waiting".

Every Limitful resource has `snapshot()` and `subscribe()`. React has
`useSyncExternalStore` for exactly this pair, so the obvious code is:

```tsx
import { useSyncExternalStore } from "react";
import { createRateController } from "limitful";

const uploads = createRateController({ concurrency: 3 });

function UploadStatus() {
  const { inFlight, queued } = useSyncExternalStore(
    uploads.subscribe,
    uploads.snapshot,
  );
  return <p>{inFlight} uploading, {queued} waiting</p>;
}
```

It type-checks, and it fails when it runs: "The result of getSnapshot should be
cached to avoid an infinite loop", then "Maximum update depth exceeded". React
requires that "repeated calls to `getSnapshot` must return the same value"
while nothing changed
([useSyncExternalStore](https://react.dev/reference/react/useSyncExternalStore#parameters)).
A controller's `snapshot()` builds a new object on every call.

The usual repair is a counter in state that an effect increases on every event.
It renders once more than needed, and it misses an event that happens between
the first render and the effect.

### Simple

<!-- dx: continues -->
```tsx
import { useSnapshot } from "@limitful/react";

function UploadStatusFixed() {
  const { inFlight, queued } = useSnapshot(uploads);
  return <p>{inFlight} uploading, {queued} waiting</p>;
}
```

The component renders again whenever the controller reports an event. It works
with every controller and with a probe. An accumulator fits too. A deferred
retry queue does not yet: [see below](#not-yet-a-deferred-retry-queue).

### Advanced: render only when your value changes

A busy controller reports several events per job. A component that needs one
fact should not render for all of them. Pass a function that picks the fact:

<!-- dx: continues -->
```tsx
import { shallowEqual } from "@limitful/react";

function UploadSpinner() {
  const isBusy = useSnapshot(uploads, (it) => it.inFlight + it.queued > 0);
  return isBusy ? <progress /> : null;
}

function UploadCounts() {
  const { succeeded, failed } = useSnapshot(
    uploads,
    (it) => ({ succeeded: it.totals.succeeded, failed: it.totals.failed }),
    shallowEqual,
  );
  return <p>{succeeded} done, {failed} failed</p>;
}
```

`UploadSpinner` renders twice for a whole run of uploads: when it starts and
when it ends. A selector that returns a new object needs `shallowEqual`, or it
renders on every event like the simple form.

### Advanced: a probe

A probe you already have can be shown with its freshness:

```tsx
import { createProbe, seconds } from "limitful";
import { useSnapshot } from "@limitful/react";

const quota = createProbe(
  ({ signal }) => getJson<{ remaining: number }>("/api/quota", signal),
  { every: seconds(30) },
);

function QuotaBadge() {
  const current = useSnapshot(quota, (it) => it.current);
  if (current.type === "empty") return null;
  return (
    <span className={current.isFresh ? "fresh" : "stale"}>
      {current.value.remaining} calls left
    </span>
  );
}
```

### Not yet: a deferred retry queue

The natural next example is "saved", "retrying soon", "failed" for a job of a
[deferred retry queue](../retry-decorator.md). It does not work with the core
as it is. Measured on the built core:

- The queue reports nothing when a job is submitted, when it starts to wait,
  and when a retry starts.
- It reports `attempt-failed` while the job's status is still `running`. The
  status becomes `waiting` afterwards.

A component would show "running" during the whole wait. Only the final status
arrives in time. The hook cannot repair that, because it reads when an event
tells it to. The missing events are a request to the core, in
[choice 2](./README.md#2-who-makes-snapshot-safe-for-react).

### Rules

- The hook reads `snapshot()` when React subscribes and after every event, not
  on every render. In between it returns the same object. The read at
  subscription matters: without it, an event between the first render and the
  subscription is lost.
- The hook can only be as current as the events. It relies on the source to
  report an event after every change.
- `select` runs again when the source reports an event and when you pass a
  different function. It must be fast and must not change anything.
- Some fields change with time and not with an event: `nextStartIn` and
  `availableCredits` of a throughput controller, `overclockEndsIn` of an
  adaptive one. The hook shows them as they were at the last event. Do not draw
  a countdown from them.
- A store update during a transition makes React finish that update without
  interruption. This is how `useSyncExternalStore` works. It is one more reason
  to select a small value.
- On the server, and while hydrating, the hook returns the first snapshot it
  read from that source. See
  [server rendering](./rendering.md#server-rendering).

## `useResource`

### The problem

An upload dialog has its own queue: three uploads at a time. When the dialog
closes, uploads that still wait must be cancelled. The queue belongs to the
dialog, so the dialog creates and closes it:

```tsx
import { useEffect, useMemo, useState } from "react";
import { createRateController } from "limitful";

function UploadDialog({ files }: { files: readonly File[] }) {
  const [uploads] = useState(() => createRateController({ concurrency: 3 }));
  useEffect(
    () => () => void uploads.close({ mode: "cancel-pending" }),
    [uploads],
  );
  const upload = useMemo(
    () =>
      uploads.wrap(({ file }: { file: File }, { signal }) =>
        uploadFile(file, signal),
      ),
    [uploads],
  );
  return (
    <button onClick={() => upload.map(files.map((file) => ({ file })))}>
      Upload
    </button>
  );
}
```

This works in production. In development it is broken. With
[StrictMode](https://react.dev/reference/react/StrictMode), "your components
will re-run Effects an extra time". The extra cleanup closes the controller.
The state still holds it. A closed controller never opens again, so every
upload returns `controller-closed`.

The next attempt creates the controller inside the effect and keeps it in a
ref. Then it is `null` during the first render, `wrap` has nothing to wrap, and
every use needs a check.

### Simple

```tsx
import { useMemo } from "react";
import { createRateController } from "limitful";
import { useResource } from "@limitful/react";

function UploadDialog({ files }: { files: readonly File[] }) {
  const uploads = useResource(() => createRateController({ concurrency: 3 }));
  const upload = useMemo(
    () =>
      uploads.wrap(({ file }: { file: File }, { signal }) =>
        uploadFile(file, signal),
      ),
    [uploads],
  );
  return (
    <button onClick={() => upload.map(files.map((file) => ({ file })))}>
      Upload
    </button>
  );
}
```

The controller exists from the first render. It stays open while the dialog is
mounted, in StrictMode too. When the dialog unmounts, the controller closes.

`wrap` returns a new function on every call. `useMemo` keeps one per
controller, so that `upload` can be used in dependency lists.

By default it closes with `drain`: uploads that wait still run. That is the
safe default, because nothing the user started is dropped.

### Advanced: cancel on unmount, a new owner, show progress

<!-- dx: continues -->
```tsx
import { shallowEqual, useSnapshot } from "@limitful/react";

function UploadPanel(props: { files: readonly File[]; accountId: string }) {
  const uploads = useResource(
    () => createRateController({ concurrency: 3 }),
    [props.accountId],
    { closeMode: "cancel-pending" },
  );
  const upload = useMemo(
    () =>
      uploads.wrap(({ file }: { file: File }, { signal }) =>
        uploadFile(file, signal),
      ),
    [uploads],
  );
  const { succeeded, failed } = useSnapshot(
    uploads,
    (it) => ({ succeeded: it.totals.succeeded, failed: it.totals.failed }),
    shallowEqual,
  );
  return (
    <>
      <button onClick={() => upload.map(props.files.map((file) => ({ file })))}>
        Upload {props.files.length} files
      </button>
      <p>
        {succeeded} uploaded, {failed} failed
      </p>
    </>
  );
}
```

- `closeMode: "cancel-pending"` cancels what waits and aborts the signal of what
  runs. Use it for work that nobody needs after the component is gone. A
  controller created with its own `gracefulShutdownPeriod` aborts running work
  only when that period has ended.
- `[props.accountId]` works like the dependencies of `useMemo`. When it
  changes, the hook creates a new controller and closes the old one with the
  same mode.
- **A new dependency is a new owner.** Here the uploads of the old account are
  aborted and the totals start at zero, which is wanted. Do not put a setting
  such as the number of parallel uploads there: changing it would abort the
  uploads that run.

### Advanced: share it with the components below

The package has no provider. React's context is enough, and it keeps the type:

<!-- dx: continues -->
```tsx
import { createContext, useContext, type ReactNode } from "react";
import type { RateController } from "limitful";

const UploadsContext = createContext<RateController | null>(null);

function UploadsProvider({ children }: { children: ReactNode }) {
  const uploads = useResource(() => createRateController({ concurrency: 3 }));
  return (
    <UploadsContext.Provider value={uploads}>{children}</UploadsContext.Provider>
  );
}

function useUploads(): RateController {
  const uploads = useContext(UploadsContext);
  if (uploads === null) throw new Error("useUploads needs an UploadsProvider.");
  return uploads;
}
```

### Rules

- `create` runs during render. It must only create the resource. A controller,
  an accumulator and a deferred retry queue do nothing until they are called,
  so React may call `create` twice and throw one result away.
- A probe is different. It starts reading when it is created, so a copy that
  React throws away would read forever. `useResource` throws for a probe and
  says what to do: create it outside the component and read it with
  `useSnapshot`.
- The returned resource is the same object on every render while the component
  is mounted and `deps` are the same. It is safe in dependency lists.
- While the component is mounted, the resource is never closed. The extra
  cleanup of StrictMode and of Fast Refresh does not close it.
- On unmount the resource is closed with `closeMode`. The hook does not wait
  for the close, and ignores its result.
- [`<Activity>`](./rendering.md#activity) counts as unmounting while it is
  hidden.

## `useCancelOnUnmount`

### The problem

The controller is shared and lives in a module, as it should. A page shows 200
thumbnails and loads each through it. After a second the user goes to another
page. 190 calls of the old page still wait in the queue. The new page's calls
wait behind them.

Calls made inside an effect are easy to cancel with the core alone: create an
`AbortController` in the effect and abort it in the cleanup. Calls made from an
event handler have no cleanup. The usual code keeps one controller for the
whole mount:

```tsx
import { useEffect, useRef } from "react";
import { createRateController } from "limitful";

const api = createRateController({ concurrency: 6 });
const exportOrder = api.wrap(
  ({ orderId }: { orderId: string }, { signal }) =>
    postJson<void>(`/api/orders/${orderId}/export`, {}, signal),
);

function ExportButton({ orderIds }: { orderIds: readonly string[] }) {
  const unmount = useRef(new AbortController());
  useEffect(() => () => unmount.current.abort(), []);
  const exportAll = () =>
    exportOrder.map(
      orderIds.map((orderId) => ({ orderId })),
      { signal: unmount.current.signal },
    );
  return <button onClick={exportAll}>Export</button>;
}
```

Again it works in production and breaks in development. The extra cleanup of
StrictMode aborts the signal. The ref keeps the aborted one. Every click then
cancels all its calls at once.

### Simple

<!-- dx: continues -->
```tsx
import { useCancelOnUnmount } from "@limitful/react";

function ExportButtonFixed({ orderIds }: { orderIds: readonly string[] }) {
  const exportOne = useCancelOnUnmount(exportOrder);
  const exportAll = () => exportOne.map(orderIds.map((orderId) => ({ orderId })));
  return <button onClick={exportAll}>Export</button>;
}
```

`exportOne` is `exportOrder` with one change: its calls are cancelled when this
component unmounts. A call that waits never starts. A call that runs sees the
signal of its task abort.

### Advanced: a Cancel button as well

A signal you pass to a call still works. The call ends when either signal
aborts.

<!-- dx: continues -->
```tsx
import { useState } from "react";

function ExportWithCancel({ orderIds }: { orderIds: readonly string[] }) {
  const exportOne = useCancelOnUnmount(exportOrder);
  const [cancel, setCancel] = useState<AbortController>();
  const [summary, setSummary] = useState("");

  const exportAll = async () => {
    const mine = new AbortController();
    setCancel(mine);
    const results = await Promise.all(
      exportOne.map(
        orderIds.map((orderId) => ({ orderId })),
        { signal: mine.signal },
      ),
    );
    const cancelled = results.filter(
      (it) => !it.ok && it.error.type === "cancelled",
    ).length;
    const failed = results.filter((it) => !it.ok).length - cancelled;
    setSummary(`${results.length - failed - cancelled} exported, ${failed} failed`);
    setCancel(undefined);
  };

  return (
    <>
      <button onClick={exportAll} disabled={cancel !== undefined}>
        Export
      </button>
      <button onClick={() => cancel?.abort()} disabled={cancel === undefined}>
        Cancel
      </button>
      <p>{summary}</p>
    </>
  );
}
```

### Rules

- A cancelled call resolves with `{ type: "cancelled", reason: "caller" }`. It
  is not an error to show to the user.
- A call made after the component has unmounted is cancelled at once.
- In StrictMode the extra cleanup cancels the calls made before it, as it does
  for a `fetch` in an effect. Calls made after it work.
- The returned function is the same one until you pass a different function. It
  is safe in dependency lists.
- Do not use it for work that must finish after the component is gone, such as
  saving what the user typed. Call the controlled function itself.
- Do not use it inside a fetcher that a cache shares between components. See
  [SWR](./query-libraries.md#swr).

## `useUnmountSignal`

`useCancelOnUnmount` covers functions made by `wrap`. Accumulators, retry queues and
your own functions take a signal too. `useUnmountSignal` gives the same signal
for them.

### Simple

```tsx
import { useUnmountSignal } from "@limitful/react";

function Thumbnail({ photoId }: { photoId: string }) {
  const unmountSignal = useUnmountSignal();
  const reload = () =>
    getJson<Photo>(`/api/photos/${photoId}`, unmountSignal());
  return <button onClick={reload}>Reload</button>;
}
```

### Advanced: an accumulator

A mention shows the user's name when the pointer is over it. Many mentions ask
at the same moment, so the lookups go through an accumulator. A mention that is
gone by then should not be part of the next request.

```tsx
import { useState } from "react";
import { createAsyncAccumulator, milliseconds, type Result } from "limitful";
import { useUnmountSignal } from "@limitful/react";

const names = createAsyncAccumulator(
  async (
    lookups: readonly { userId: string }[],
    { signal },
  ): Promise<Result<User, { type: "not-found" }>[]> => {
    const ids = lookups.map((lookup) => lookup.userId);
    const found = await postJson<User[]>("/api/users/bulk", { ids }, signal);
    // By id, not by position: the answer may come in another order.
    return ids.map((userId) => {
      const user = found.find((it) => it.id === userId);
      return user
        ? { ok: true, value: user }
        : { ok: false, error: { type: "not-found" } };
    });
  },
  { maxBatchSize: 100, accumulationInterval: milliseconds(50) },
);

function Mention({ userId }: { userId: string }) {
  const unmountSignal = useUnmountSignal();
  const [name, setName] = useState<string>();
  const lookUp = async () => {
    const result = await names.submit({ userId }, { signal: unmountSignal() });
    if (result.ok) setName(result.value.name);
  };
  return <span onMouseEnter={lookUp}>@{name ?? userId}</span>;
}
```

### Rules

- The hook returns a function. Call it when you submit, not during render. A
  mount after the extra cleanup of StrictMode has a new signal, and only the
  function knows the current one.
- After the component has unmounted, the function returns a signal that is
  already aborted.
