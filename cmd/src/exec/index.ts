// The process host: start commands without a shell (or with an opt-in one), capture or stream
// their output, and end the whole process tree on timeout or Ctrl+C.

export { createCapture, DEFAULT_MAX_CAPTURE_BYTES } from './capture.js';
export { mergeEnv } from './env.js';
export type { Env } from './env.js';
export { escapeForShell, ShellEscapeError } from './escape.js';
export type { EscapableShell } from './escape.js';
export { planProcess, planShellCommand } from './plan.js';
export { printCaptured } from './print.js';
export type { PrintMeta } from './print.js';
export { runProcess } from './run.js';
export { resolveAutoShell, locateShell } from './shells.js';
export type {
  Captured,
  ConcreteShell,
  OutputMode,
  OutputSinks,
  PlanContext,
  PlanFailure,
  ProcessPlan,
  ProcessResult,
  ProcessSpec,
  RunOptions,
  Sink,
  SpawnPlan,
  Timers,
} from './types.js';
