import type { Result, ResultTask, TaskContext } from "limitful";
import type { Result as NeverthrowResult, ResultAsync } from "neverthrow";

/** Holds an error that is not an object, such as the text in `err("not found")`. */
export type PrimitiveError<Value> = Readonly<{
  type: "primitive-error";
  value: Value;
}>;

/**
 * The error type after conversion. Limitful errors are always objects, so an
 * object stays as it is and anything else becomes a {@link PrimitiveError}.
 */
export type ObjectError<E> = unknown extends E
  ? object
  : E extends object
    ? E
    : PrimitiveError<E>;

type AnyResult = NeverthrowResult<unknown, unknown>;
type AnyResultAsync = ResultAsync<unknown, unknown>;
// TypeScript does not see a `ResultAsync` as a `PromiseLike`, so it is named here.
type AnyReturned = AnyResult | AnyResultAsync | PromiseLike<AnyResult>;

type ValueOf<R> = R extends NeverthrowResult<infer T, unknown> ? T : never;
type ErrorOf<R> = R extends NeverthrowResult<unknown, infer E> ? E : never;

/**
 * Adapts a task that returns a neverthrow `Result` or `ResultAsync`, so that
 * `wrapResult` can control it.
 */
// `Returned` is inferred whole and then taken apart, because a task with several
// `return ok(...)` and `return err(...)` statements returns a union.
export function fromResult<Input extends object, Returned extends AnyReturned>(
  task: (input: Readonly<Input>, context: TaskContext) => Returned,
): ResultTask<
  Input,
  ValueOf<Awaited<Returned>>,
  ObjectError<ErrorOf<Awaited<Returned>>>
>;
/**
 * Converts a `ResultAsync` to a promise of a plain Limitful result. The promise
 * rejects only if the promise inside the `ResultAsync` rejects.
 */
export function fromResult<T, E>(
  result: ResultAsync<T, E>,
): Promise<Result<T, ObjectError<E>>>;
/** Converts a neverthrow `Result` to a plain Limitful result. */
export function fromResult<T, E>(
  result: NeverthrowResult<T, E>,
): Result<T, ObjectError<E>>;
export function fromResult(
  source:
    | ((input: object, context: TaskContext) => AnyReturned)
    | AnyResultAsync
    | AnyResult,
):
  | ResultTask<object, unknown, object>
  | Promise<Result<unknown, object>>
  | Result<unknown, object> {
  if (typeof source === "function") {
    return async (input, context) => toPlain(await source(input, context));
  }
  return "then" in source ? readLater(source) : toPlain(source);
}

const readLater = async (
  result: AnyResultAsync,
): Promise<Result<unknown, object>> => toPlain(await result);

const toPlain = (result: AnyResult): Result<unknown, object> =>
  result.isOk()
    ? { ok: true, value: result.value }
    : { ok: false, error: toObject(result.error) };

const toObject = (error: unknown): object =>
  (typeof error === "object" && error !== null) || typeof error === "function"
    ? error
    : { type: "primitive-error", value: error };
