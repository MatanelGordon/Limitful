// Parameter precedence for one job (README "params"), highest first:
//   --param, LIMITFUL_PARAM_<NAME>, the job's group `params`, the profile's `params`, the
//   top-level `params`. Profile over top-level is already merged into `config.params`.

import { ConfigError } from './errors.js';
import { RESERVED_PARAM_NAMES } from './schema.js';
import type { ResolvedConfig } from './types.js';

/**
 * The parameters one job sees. `groupName` is the group the host matched the input to, if any;
 * `cliParams` are the `--param name=value` pairs.
 */
export function paramsForGroup(
  config: ResolvedConfig,
  groupName: string | undefined,
  cliParams: Readonly<Record<string, string>>,
): Record<string, string> {
  const group =
    groupName === undefined
      ? undefined
      : config.rateController.groups.find((candidate) => candidate.name === groupName);
  if (groupName !== undefined && group === undefined) {
    const known = config.rateController.groups.map((g) => `"${g.name}"`).join(', ');
    throw new ConfigError(
      `unknown group "${groupName}" (${known === '' ? 'no groups are defined' : `known: ${known}`})`,
    );
  }
  const reserved = Object.keys(cliParams).find((name) => RESERVED_PARAM_NAMES.includes(name));
  if (reserved !== undefined) {
    throw new ConfigError(
      `"${reserved}" is reserved: {name} and {1}...{9} are the input and its fields, so it cannot be a parameter name`,
      { flag: true, key: '--param' },
    );
  }
  return {
    ...config.params,
    ...group?.params,
    ...config.envParams,
    ...cliParams,
  };
}
