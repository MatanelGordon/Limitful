// The proposed public surface of `@limitful/react`. Nothing here is built.
//
// The examples of the pages in this folder are type-checked against this file
// and against the real `limitful` package. See check.sh.
import type {
  CloseOptions,
  ConcurrencyCallOptions,
  ControlledFunction,
  ControllerState,
} from "limitful";
import type { DependencyList } from "react";

/**
 * Anything whose state can be read and watched. Every controller, accumulator,
 * deferred retry queue and probe of `limitful` has this shape.
 */
export type SnapshotSource<Snapshot> = Readonly<{
  snapshot(): Snapshot;
  subscribe(listener: () => void): () => void;
}>;

/**
 * Returns the current snapshot and renders again when the source reports an
 * event.
 */
export function useSnapshot<Snapshot>(
  source: SnapshotSource<Snapshot>,
): Snapshot;
/**
 * Returns `select(snapshot)` and renders again only when that value changes.
 * `isEqual` defaults to `Object.is`.
 */
export function useSnapshot<Snapshot, Selected>(
  source: SnapshotSource<Snapshot>,
  select: (snapshot: Snapshot) => Selected,
  isEqual?: (previous: Selected, next: Selected) => boolean,
): Selected;

/** Compares the own properties of two values with `Object.is`. For `isEqual`. */
export function shallowEqual<Value>(previous: Value, next: Value): boolean;

/**
 * A resource a component may own: it does nothing until it is called, and it
 * can be closed. Controllers, accumulators and deferred retry queues qualify.
 * A probe does not, because it starts reading when it is created.
 */
export type OwnedResource = Readonly<{
  snapshot(): Readonly<{ state: ControllerState }>;
  close(options?: CloseOptions): PromiseLike<unknown>;
}>;

export type UseResourceOptions = Readonly<{
  /**
   * How the resource is closed when the component unmounts or `deps` change.
   * Defaults to `"drain"`.
   */
  closeMode?: "drain" | "cancel-pending" | undefined;
}>;

/**
 * Creates a resource that belongs to this component, and closes it when the
 * component unmounts. While the component is mounted, the returned resource is
 * never closed. `deps` defaults to `[]`.
 */
export function useResource<Resource extends OwnedResource>(
  create: () => Resource,
  deps?: DependencyList,
  options?: UseResourceOptions,
): Resource;

/**
 * Returns `controlled` with one change: every call is cancelled when this
 * component unmounts. A signal given to a call still works. The returned
 * function is the same one until `controlled` changes.
 */
export function useCancelOnUnmount<
  Input extends object,
  Value,
  Failure extends object,
  Options extends ConcurrencyCallOptions,
>(
  controlled: ControlledFunction<Input, Value, Failure, Options>,
): ControlledFunction<Input, Value, Failure, Options>;

/**
 * Returns a function that gives the signal of the current mount. The signal
 * aborts when the component unmounts. Call the function when you submit, not
 * during render.
 */
export function useUnmountSignal(): () => AbortSignal;
