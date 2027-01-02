import { describe, expect, it } from "vitest";
import { SharedSignals } from "../src/internal/shared-signals.js";
import { countedSignal } from "./support/counted-signal.js";

/** Collects the members it is given, and lets a test act on each of them. */
function setup(onMember: (member: string) => void = () => {}) {
  const seen: string[] = [];
  const reasons: unknown[] = [];
  const signals = new SharedSignals<string>((members, reason) => {
    reasons.push(reason);
    for (const member of members) {
      seen.push(member);
      onMember(member);
    }
  });
  return { seen, reasons, signals };
}

describe("signals shared by many members", () => {
  it("hands over the members that are left, oldest first, with the reason", () => {
    const { reasons, seen, signals } = setup();
    const shared = countedSignal();
    for (const member of ["a", "b", "c"]) signals.add(shared.signal, member);
    signals.remove(shared.signal, "b");
    signals.add(undefined, "d");
    signals.remove(undefined, "d");
    const reason = new Error("enough");
    shared.abort.abort(reason);
    expect(seen).toEqual(["a", "c"]);
    expect(reasons).toEqual([reason]);
    expect([shared.added(), shared.removed()]).toEqual([1, 0]);
  });

  it("skips a member that is removed before its turn", () => {
    const shared = countedSignal();
    const { seen, signals } = setup((member) => {
      signals.remove(shared.signal, member);
      signals.remove(shared.signal, "b");
    });
    for (const member of ["a", "b", "c"]) signals.add(shared.signal, member);
    shared.abort.abort();
    expect(seen).toEqual(["a", "c"]);
    expect(shared.removedAfterAbort()).toBe(0);
  });

  it("accepts a member for another signal meanwhile", () => {
    const [shared, other] = [countedSignal(), countedSignal()];
    const { seen, signals } = setup((member) => {
      if (member === "a") signals.add(other.signal, "x");
      if (member === "b") signals.add(other.signal, "y");
    });
    signals.add(shared.signal, "a");
    signals.add(shared.signal, "b");
    shared.abort.abort();
    expect(seen).toEqual(["a", "b"]);
    expect(other.added()).toBe(1);
    other.abort.abort();
    expect(seen).toEqual(["a", "b", "x", "y"]);
  });

  it("copes with another signal that aborts meanwhile", () => {
    const [shared, other] = [countedSignal(), countedSignal()];
    const { seen, signals } = setup((member) => {
      if (member === "a") other.abort.abort();
    });
    signals.add(shared.signal, "a");
    signals.add(shared.signal, "b");
    signals.add(other.signal, "x");
    shared.abort.abort();
    expect(seen).toEqual(["a", "x", "b"]);
  });

  it("does not call back when everyone left before its listener ran", () => {
    const shared = countedSignal();
    const { reasons, signals } = setup();
    shared.signal.addEventListener("abort", () => {
      signals.remove(shared.signal, "a");
    });
    signals.add(shared.signal, "a");
    shared.abort.abort();
    expect(reasons).toEqual([]);
    expect(shared.removedAfterAbort()).toBe(0);
  });
});
