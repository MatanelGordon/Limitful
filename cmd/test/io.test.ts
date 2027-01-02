import { afterEach, describe, expect, it, vi } from "vitest";
import { processIo } from "../src/io.js";

describe("processIo", () => {
  afterEach(() => {
    vi.restoreAllMocks();
  });

  it("writes stdout text to the process stdout and nothing else", () => {
    const out = vi.spyOn(process.stdout, "write").mockReturnValue(true);
    const err = vi.spyOn(process.stderr, "write").mockReturnValue(true);

    processIo().stdout.write("hello\n");

    expect(out).toHaveBeenCalledExactlyOnceWith("hello\n");
    expect(err).not.toHaveBeenCalled();
  });

  it("writes stderr text to the process stderr and nothing else", () => {
    const out = vi.spyOn(process.stdout, "write").mockReturnValue(true);
    const err = vi.spyOn(process.stderr, "write").mockReturnValue(true);

    processIo().stderr.write("oops\n");

    expect(err).toHaveBeenCalledExactlyOnceWith("oops\n");
    expect(out).not.toHaveBeenCalled();
  });
});
