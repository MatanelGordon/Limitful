// The configuration loader's public surface. Commands call `resolveConfig` once at start-up and
// `selectRetry` / `paramsForGroup` per run; `config` prints with `renderConfig`.

export { formatDuration, parseDuration } from '../duration.js';
export {
  ConfigError,
  formatProblem,
  makeWarning,
  type ConfigWarning,
  type Where,
} from './errors.js';
export { CONFIG_FILE_NAME, findConfigFiles, userConfigPath, type ConfigFiles } from './files.js';
export { nodeIo, type ConfigIo } from './io.js';
export { paramsForGroup } from './params.js';
export { renderConfig } from './render.js';
export {
  resolveConfig,
  type RawConfigLayer,
  type ResolveOptions,
  type Resolution,
} from './resolve.js';
export { selectRetry, type RetryFlags, type SelectRetryOptions } from './retry.js';
export { RESERVED_PARAM_NAMES } from './schema.js';
export type {
  AsyncAccumulatorConfig,
  ConfigSources,
  GroupConfig,
  RateControllerConfig,
  RateLimit,
  ResolvedConfig,
  RetryPolicy,
  ShellName,
  SourceInfo,
  SyncConfig,
  ValueSource,
} from './types.js';
