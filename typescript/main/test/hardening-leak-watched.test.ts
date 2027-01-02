import { describe, expect, it } from "vitest";
import { Watched } from "./support/hardening-leak.js";

/* The other leak tests mean something only if this check can fail. */
describe("the collectability check", () => {
  // JO-021
  it("reports what is still referred to, however long it collects", async () => {
    const watched = new Watched();
    const holder = new Set<object>();
    holder.add(watched.add("held", { id: 1 }));
    watched.add("dropped", { id: 2 });

    const alive = await watched.survivors(undefined, 300);

    expect(alive).toEqual({ held: 1 });
    expect(holder.size).toBe(1);
    holder.clear();
    expect(await watched.survivors()).toEqual({});
  });
});
