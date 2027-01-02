// A byte buffer with a cap, so a command that prints gigabytes cannot exhaust memory silently.

export interface Capture {
  /** Keep what fits under the cap and discard the rest; always safe to call. */
  push(chunk: Buffer): void;
  result(): { readonly data: Buffer; readonly truncated: boolean };
}

export const DEFAULT_MAX_CAPTURE_BYTES = 64 * 1024 * 1024;

export function createCapture(maxBytes: number): Capture {
  const chunks: Buffer[] = [];
  let size = 0;
  let truncated = false;
  return {
    push(chunk) {
      const room = maxBytes - size;
      if (chunk.length > room) truncated = true;
      if (room <= 0) return;
      const kept = chunk.length > room ? chunk.subarray(0, room) : chunk;
      chunks.push(kept);
      size += kept.length;
    },
    result: () => ({ data: Buffer.concat(chunks, size), truncated }),
  };
}
