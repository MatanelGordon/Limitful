import { createHash } from "node:crypto";
import { describe, expect, it } from "vitest";
import { CLAIM, HOLD, RELEASE } from "../src/internal/scripts/claims.js";
import { HEARTBEAT, LEAVE } from "../src/internal/scripts/membership.js";
import { RATE } from "../src/internal/scripts/rate.js";

const scripts = [HEARTBEAT, LEAVE, CLAIM, HOLD, RELEASE, RATE];

describe("Lua scripts", () => {
  it.each(scripts)("$name carries the digest of its source", (script) => {
    const digest = createHash("sha1").update(script.source).digest("hex");
    expect(script.sha1).toBe(digest);
  });

  // RDS-004, RDS-020
  it.each(scripts)("$name never increments or reads a local time", (script) => {
    expect(script.source).not.toMatch(/['"](INCR|DECR|HINCR|ZINCR)/i);
    expect(script.source).not.toMatch(/os\.(time|clock|date)/);
  });
});
