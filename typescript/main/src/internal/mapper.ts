import type { AbortCallbacks } from "./shared-signals.js";

/** The queue an item is going to, and how to hear about room in it. */
export type RoomSource = Readonly<{
  hasRoom: () => boolean;
  /** Calls `listener` once, when there may be room. Returns an unsubscribe function. */
  onRoom: (listener: () => void) => () => void;
}>;

/** Items of one `map` call that may sit in the queue at the same time. */
const MAX_QUEUED_PER_MAP = 16;

/**
 * Submits items in order, whenever there is room, so that a long list neither
 * overflows the queue nor fills it for everyone else.
 *
 * `submit` is given a callback for when its item leaves the queue. `abandon`
 * settles an item that was never submitted.
 */
export function submitGradually<Item>(
  items: readonly Item[],
  work: Readonly<{
    onClosing: (listener: () => void) => () => void;
    roomFor: (item: Item) => RoomSource | undefined;
    submit: (item: Item, onLeftQueue: () => void) => void;
    abandon: (item: Item, reason: "caller" | "shutdown") => void;
  }>,
  signal: AbortSignal | undefined,
  aborts: AbortCallbacks,
): void {
  let next = 0;
  let queued = 0;
  let advancing = false;
  let stopWaiting: (() => void) | undefined;

  const finish = (): void => {
    stopWaiting?.();
    stopWaiting = undefined;
    aborts.remove(signal, onAbort);
    stopWatching();
  };
  const abandonRest = (reason: "caller" | "shutdown"): void => {
    const rest = items.slice(next);
    next = items.length;
    for (const item of rest) work.abandon(item, reason);
  };
  const onAbort = (): void => {
    abandonRest("caller");
    finish();
  };
  const onClosing = (): void => {
    abandonRest("shutdown");
    finish();
  };
  const leaveOnce = (): (() => void) => {
    let left = false;
    return () => {
      if (left) return;
      left = true;
      queued--;
      advance();
    };
  };

  function advance(): void {
    if (advancing) return;
    advancing = true;
    stopWaiting?.();
    stopWaiting = undefined;
    while (next < items.length && queued < MAX_QUEUED_PER_MAP) {
      if (signal?.aborted) {
        abandonRest("caller");
        break;
      }
      const item = items[next] as Item;
      const room = work.roomFor(item);
      if (room !== undefined && !room.hasRoom()) {
        stopWaiting = room.onRoom(advance);
        break;
      }
      next++;
      queued++;
      work.submit(item, leaveOnce());
    }
    advancing = false;
    if (next >= items.length) finish();
  }

  if (!signal?.aborted) aborts.add(signal, onAbort);
  const stopWatching = work.onClosing(onClosing);
  advance();
}
