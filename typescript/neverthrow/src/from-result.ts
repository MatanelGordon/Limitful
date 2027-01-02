import type { Result, ResultTask, TaskContext } from "limitful";

/** Holds an error that is not an object, such as the text in `err("not found")`. */
export type PrimitiveError<Value> = Readonly<{
  type: "primitive-error";
  value: Value;
}>;

type Primitive = string | number | bigint | boolean | symbol | null | undefined;

/**
 * The error type after conversion. Limitful errors are always objects, so an
 * object stays as it is and anything else becomes a {@link PrimitiveError}.
 */
// Primitives come first, because a branded one also extends `object`.
export type ObjectError<E> = unknown extends E
  ? object
  : E extends Primitive
    ? PrimitiveError<E>
    : E extends object
      ? E
      : PrimitiveError<E>;

// Only what the conversion reads. neverthrow's own types would refuse a result
// from another installed version of neverthrow.
type OkLike<T> = Readonly<{ value: T; isOk(): boolean; isErr(): boolean }>;
type ErrLike<E> = Readonly<{ error: E; isOk(): boolean; isErr(): boolean }>;
type ResultLike = OkLike<unknown> | ErrLike<unknown>;
/** A `ResultAsync`, or a promise of a `Result`. */
type ResultAsyncLike = Readonly<{
  then(onFulfilled: (result: ResultLike) => unknown): unknown;
}>;

// A result is inferred whole and then taken apart, because several `ok(...)` and
// `err(...)` branches make a union.
type ValueOf<R> = R extends OkLike<infer T> ? T : never;
type ErrorOf<R> = R extends ErrLike<infer E> ? E : never;

/** Converts a neverthrow `Result` to a plain Limitful result. */
export function fromResult<R extends ResultLike>(
  result: R,
): Result<ValueOf<R>, ObjectError<ErrorOf<R>>>;
/**
 * Converts a `ResultAsync` to a promise of a plain Limitful result. The promise
 * rejects only if the promise inside the `ResultAsync` rejects.
 */
export function fromResult<R extends ResultAsyncLike>(
  result: R,
): Promise<Result<ValueOf<Awaited<R>>, ObjectError<ErrorOf<Awaited<R>>>>>;
/**
 * Adapts a task that returns a neverthrow `Result` or `ResultAsync`, so that
 * `wrapResult` can control it.
 */
// Stays last: TypeScript explains a refused argument with the last overload.
export function fromResult<
  Input extends object,
  Returned extends ResultLike | ResultAsyncLike,
>(
  task: (input: Readonly<Input>, context: TaskContext) => Returned,
): ResultTask<
  Input,
  ValueOf<Awaited<Returned>>,
  ObjectError<ErrorOf<Awaited<Returned>>>
>;
export function fromResult(
  source:
    | ResultLike
    | ResultAsyncLike
    | ((input: object, context: TaskContext) => ResultLike | ResultAsyncLike),
):
  | Result<unknown, object>
  | Promise<Result<unknown, object>>
  | ResultTask<object, unknown, object> {
  if (typeof source === "function") {
    return async (input, context) => toPlain(await source(input, context));
  }
  return "then" in source ? readLater(source) : toPlain(source);
}

const readLater = async (
  result: ResultAsyncLike,
): Promise<Result<unknown, object>> => toPlain(await result);

const toPlain = (result: ResultLike): Result<unknown, object> =>
  isOk(result)
    ? { ok: true, value: result.value }
    : { ok: false, error: toObject(result.error) };

const isOk = (result: ResultLike): result is OkLike<unknown> => result.isOk();

const toObject = (error: unknown): object =>
  (typeof error === "object" && error !== null) || typeof error === "function"
    ? error
    : { type: "primitive-error", value: error };
