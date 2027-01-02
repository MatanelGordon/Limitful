# @limitful/neverthrow

Use [Limitful](https://github.com/MatanelGordon/Limitful) with the `Result` and
`ResultAsync` types of [neverthrow](https://github.com/supermacro/neverthrow).

```sh
npm install limitful neverthrow @limitful/neverthrow
```

`fromResult` lets a controller run a task that returns a neverthrow result.
`asResultAsync` makes the controlled function return a `ResultAsync`.

<!-- smoke -->
```ts
import { asResultAsync, fromResult } from "@limitful/neverthrow";
import { createRateController } from "limitful";
import { err, ok } from "neverthrow";

const users = new Map([["42", { name: "Ada" }]]);

const findUser = async ({ userId }: { userId: string }) => {
  const user = users.get(userId);
  return user ? ok(user) : err({ type: "not-found", userId } as const);
};

const controller = createRateController({ concurrency: 2 });
const lookup = asResultAsync(controller.wrapResult(fromResult(findUser)));

const describeUser = (userId: string) =>
  lookup({ userId })
    .map((user) => user.name)
    .match(
      (name) => `found ${name}`,
      (error) =>
        error.type === "task-failed"
          ? `no user ${error.cause.userId}`
          : `not looked up: ${error.type}`,
    );

console.log(await describeUser("42")); // found Ada
console.log(await describeUser("7")); // no user 7
```

Either function works alone: use `asResultAsync` on any function made by `wrap`,
and `fromResult` when only the task uses neverthrow.

## Conversions

| From | To | Call |
| --- | --- | --- |
| A controlled function | A function returning `ResultAsync` | `asResultAsync(load)` |
| A pending call, or `controller.close()` | `ResultAsync` | `asResultAsync(load(input))` |
| A settled Limitful result | `Result` | `asResult(result)` |
| A task returning `Result` or `ResultAsync` | A task for `wrapResult` | `fromResult(task)` |
| `ResultAsync` | A promise of a plain Limitful result | `fromResult(resultAsync)` |
| `Result` | A plain Limitful result | `fromResult(result)` |

- A call is submitted once, however often you read its `ResultAsync`.
- An error your task returned is at `error.cause` of a `task-failed` error.
  Limitful's own errors, such as `queue-full`, stay as they are.
- Limitful errors are objects. An error that is not, as in `err("not found")`,
  becomes `{ type: "primitive-error", value: "not found" }`.
- The function that `asResultAsync` returns has no `map` for many inputs. Use
  `load.map(items).map((call) => asResultAsync(call))`. Keep the arrow function:
  with `.map(asResultAsync)` TypeScript loses the value and error types.
