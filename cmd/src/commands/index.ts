// The registry that maps command names to handlers. A handler returns its exit code; a
// `ConfigError` or any other error it throws is reported by `main`, which picks the exit code in one
// place (`toolErrorExitCode`). The types and helpers handlers use live in `context.ts`.

import { runBatch } from './batch.js';
import { runConfig } from './config.js';
import type { CommandRegistry } from './context.js';
import { runEach } from './each.js';
import { runRetry } from './retry.js';
import { runStatus } from './status.js';

export {
  EXIT,
  loadConfigFor,
  toolErrorExitCode,
  type CliIo,
  type CommandContext,
  type CommandHandler,
  type CommandInput,
  type CommandName,
  type CommandRegistry,
  type Output,
} from './context.js';

export const COMMAND_HANDLERS: CommandRegistry = {
  each: runEach,
  batch: runBatch,
  retry: runRetry,
  config: runConfig,
  status: runStatus,
};
