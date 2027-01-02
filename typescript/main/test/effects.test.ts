import { describe, expect, it } from "vitest";
import { Effects } from "../src/internal/effects.js";

describe("Effects", () => {
  it("runs what a change committed before it threw", () => {
    const effects = new Effects();
    const log: string[] = [];
    expect(() =>
      effects.change(() => {
        effects.push(() => log.push("effect"));
        throw new Error("change");
      }),
    ).toThrow("change");
    expect(log).toEqual(["effect"]);
  });

  it("runs every effect, and then reports the first one that threw", () => {
    const effects = new Effects();
    const log: string[] = [];
    expect(() =>
      effects.change(() => {
        effects.push(() => {
          effects.push(() => log.push("caused"));
          throw new Error("first");
        });
        effects.push(() => {
          log.push("second");
          throw new Error("second");
        });
        effects.push(() => log.push("third"));
      }),
    ).toThrow("first");
    expect(log).toEqual(["second", "third", "caused"]);
    effects.change(() => effects.push(() => log.push("later")));
    expect(log.at(-1)).toBe("later");
  });
});
