import type { Io } from "../../src/io.js";

export interface CapturedIo {
  readonly io: Io;
  readonly stdout: () => string;
  readonly stderr: () => string;
}

/** An `Io` that keeps everything written to it, so tests can read it back. */
export const captureIo = (): CapturedIo => {
  const out: string[] = [];
  const err: string[] = [];
  return {
    io: {
      stdout: { write: (text) => void out.push(text) },
      stderr: { write: (text) => void err.push(text) },
    },
    stdout: () => out.join(""),
    stderr: () => err.join(""),
  };
};
