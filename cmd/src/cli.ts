#!/usr/bin/env node
import { loadEngine } from './engine/wasm.js';

// Placeholder entry point; the real command parser lands with the process-host ticket.
const engine = await loadEngine();
process.stdout.write(`limitful (engine ${engine.engine_version()})\n`);
