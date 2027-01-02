// Printing a captured result whole. Output of parallel jobs must never interleave, so every
// print for one pair of sinks goes through a single queue: a print starts only when the previous
// one has finished writing.

import type { Captured, OutputSinks, Sink } from './types.js';

export interface PrintMeta {
  /** The job's label (its input); used in the attempt header. */
  readonly label?: string;
  /** For a failed attempt that will be retried, such as `attempt 2/3`. Printed on stderr first. */
  readonly attemptLabel?: string;
}

const queues = new WeakMap<object, Promise<void>>();

function writeTo(sink: Sink, text: string | Uint8Array): Promise<void> {
  return new Promise((resolve, reject) => {
    sink.write(text, (error) => {
      if (error === undefined || error === null) resolve();
      else reject(error);
    });
  });
}

async function writeStream(
  sink: Sink,
  data: Buffer,
  truncated: boolean,
  limit: number,
): Promise<void> {
  if (data.length > 0) await writeTo(sink, data);
  if (!truncated) return;
  const lead = data.length > 0 && data[data.length - 1] !== 0x0a ? '\n' : '';
  await writeTo(
    sink,
    `${lead}limitful: output truncated after ${String(limit)} bytes (capture limit)\n`,
  );
}

async function printNow(result: Captured, meta: PrintMeta, sinks: OutputSinks): Promise<void> {
  if (meta.attemptLabel !== undefined) {
    const header =
      meta.label === undefined ? meta.attemptLabel : `[${meta.label}] ${meta.attemptLabel}`;
    await writeTo(sinks.stderr, `${header}\n`);
  }
  await writeStream(sinks.stdout, result.stdout, result.stdoutTruncated, result.captureLimitBytes);
  await writeStream(sinks.stderr, result.stderr, result.stderrTruncated, result.captureLimitBytes);
}

/**
 * Write a captured result: the optional attempt header, then stdout, then stderr, each whole.
 * Resolves when everything is written; rejects (for this call only) if a sink fails.
 */
export function printCaptured(
  result: Captured,
  meta: PrintMeta,
  sinks: OutputSinks,
): Promise<void> {
  const previous = queues.get(sinks.stdout) ?? Promise.resolve();
  const mine = previous.then(() => printNow(result, meta, sinks));
  // The next print waits for this one but is not poisoned by its failure.
  queues.set(
    sinks.stdout,
    mine.catch(() => undefined),
  );
  return mine;
}
