import { readFileSync } from 'node:fs';

// The generated glue lives in cmd/wasm/ (built by `npm run build:wasm`, not committed).
// Both src/engine/ and dist/engine/ are two levels below cmd/, so one relative URL serves both.
const glueUrl = new URL('../../wasm/limitful_cmd_engine.js', import.meta.url);
const wasmUrl = new URL('../../wasm/limitful_cmd_engine_bg.wasm', import.meta.url);

/**
 * The raw job scheduler the glue exports. Every method returns a JSON string: an
 * array of actions, or `{"kind":"error","message":...}`. Use `createScheduler`
 * from `scheduler.ts` rather than this directly.
 */
export interface WasmSchedulerHandle {
  submit(now: number, job: number, group: number, retryPolicy: number): string;
  job_finished(now: number, job: number, outcomeJson: string): string;
  permit_granted(now: number, job: number): string;
  permit_denied(now: number, job: number, retryAfterMs: number): string;
  set_limits(now: number, limitsJson: string): string;
  tick(now: number): string;
  close_input(now: number): string;
  cancel_all(now: number): string;
  stats(): string;
  free(): void;
}

/** The raw batch accumulator the glue exports (same conventions as the scheduler). */
export interface WasmAccumulatorHandle {
  add(now: number, item: string): string;
  tick(now: number): string;
  close_input(now: number): string;
  batch_finished(now: number, batch: number, outcomeJson: string): string;
  permit_granted(now: number, batch: number): string;
  permit_denied(now: number, batch: number, retryAfterMs: number): string;
  cancel(now: number): string;
  stats(): string;
  free(): void;
}

/** The functions the generated glue exports. */
export interface EngineModule {
  initSync(input: { module: Uint8Array }): unknown;
  engine_version(): string;
  WasmScheduler: new (configJson: string) => WasmSchedulerHandle;
  WasmAccumulator: new (configJson: string) => WasmAccumulatorHandle;
}

/**
 * Wraps a loader so concurrent callers share one load, and a failed load is
 * forgotten: the next call tries again instead of replaying the rejection.
 */
export function createEngineLoader(load: () => Promise<EngineModule>): () => Promise<EngineModule> {
  let loading: Promise<EngineModule> | undefined;
  return () => {
    if (loading) return loading;
    const attempt = (async () => load())();
    loading = attempt;
    attempt.catch(() => {
      if (loading === attempt) loading = undefined;
    });
    return attempt;
  };
}

async function loadFromDisk(): Promise<EngineModule> {
  const glue = (await import(glueUrl.href)) as EngineModule;
  glue.initSync({ module: readFileSync(wasmUrl) });
  return glue;
}

/** Loads and initialises the WebAssembly engine once per process. */
export const loadEngine = createEngineLoader(loadFromDisk);
