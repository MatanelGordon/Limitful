import { createRateController, type Result } from "limitful";
import { err, ok } from "neverthrow";
import { setFlagsFromString } from "node:v8";
import { runInNewContext } from "node:vm";
import { describe, expect, it } from "vitest";
import { asResultAsync, fromResult } from "../src/index.js";

setFlagsFromString("--expose-gc");
const gc = runInNewContext("gc") as () => void;

type Input = Readonly<{ id: number; payload: number[] }>;

// JO-021: an ended call leaves nothing behind.
describe("the neverthrow adapter", () => {
  it("keeps nothing of ended calls", async () => {
    const refs: WeakRef<object>[] = [];
    const watched = <Value extends object>(value: Value): Value => {
      refs.push(new WeakRef(value));
      return value;
    };
    const controller = createRateController({ concurrency: 2 });
    const run = asResultAsync(
      controller.wrapResult(
        fromResult(({ id }: Input) =>
          id % 3 === 0 ? err(watched({ type: "no", id })) : ok(watched({ id })),
        ),
      ),
    );
    const round = async (from: number) => {
      const results = Array.from({ length: 100 }, (_, index) =>
        watched(
          run(
            watched({
              id: from + index,
              payload: Array.from({ length: 64 }, () => index),
            }),
          ),
        ),
      );
      await Promise.all(results);
      const plain: Result<number, object> = { ok: true, value: from };
      const pending = Promise.resolve(plain) as unknown as Parameters<
        typeof asResultAsync<number, object>
      >[0];
      await watched(asResultAsync(pending));
    };
    for (let from = 0; from < 2_000; from += 100) await round(from);
    for (let turn = 0; turn < 3; turn++) {
      await new Promise<void>((resolve) => setTimeout(resolve, 0));
      gc();
    }
    expect(refs.length).toBeGreaterThan(4_000);
    expect(refs.filter((it) => it.deref() !== undefined).length).toBe(0);
    await controller.close();
  });
});
