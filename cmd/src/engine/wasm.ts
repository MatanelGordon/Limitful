import { readFileSync } from 'node:fs';

// The generated glue lives in cmd/wasm/ (built by `npm run build:wasm`, not committed).
// Both src/engine/ and dist/engine/ are two levels below cmd/, so one relative URL serves both.
const glueUrl = new URL('../../wasm/limitful_cmd_engine.js', import.meta.url);
const wasmUrl = new URL('../../wasm/limitful_cmd_engine_bg.wasm', import.meta.url);

/** The functions the generated glue exports; grows as the engine grows. */
export interface EngineModule {
  initSync(input: { module: Uint8Array }): unknown;
  engine_version(): string;
}

let loading: Promise<EngineModule> | undefined;

/** Loads and initialises the WebAssembly engine once per process. */
export function loadEngine(): Promise<EngineModule> {
  loading ??= (async () => {
    const glue = (await import(glueUrl.href)) as EngineModule;
    glue.initSync({ module: readFileSync(wasmUrl) });
    return glue;
  })();
  return loading;
}
