// Choosing a profile and following its `extends` chain.
//
// Profiles of both files are visible (README open question 4). When a name exists in both, the
// project file's profile wins as a whole; it is not merged with the per-user one.

import { ConfigError, type Where } from './errors.js';
import type { LoadedFile, LoadedProfile } from './load.js';

export interface ProfileSources {
  readonly project?: LoadedFile;
  readonly user?: LoadedFile;
}

function lookup(name: string, files: ProfileSources): LoadedProfile | undefined {
  return files.project?.profiles.get(name) ?? files.user?.profiles.get(name);
}

function knownNames(files: ProfileSources): string[] {
  return [
    ...new Set([...(files.project?.profiles.keys() ?? []), ...(files.user?.profiles.keys() ?? [])]),
  ].sort();
}

function describeKnown(files: ProfileSources): string {
  const names = knownNames(files);
  return names.length === 0
    ? 'no profiles are defined'
    : `available: ${names.map((n) => `"${n}"`).join(', ')}`;
}

/** The profile and its ancestors, base first. Throws when a name is unknown or a cycle exists. */
export function resolveProfileChain(
  name: string,
  files: ProfileSources,
  requestedFrom: Where,
): LoadedProfile[] {
  const chain: LoadedProfile[] = [];
  const visited: string[] = [];
  let current = lookup(name, files);
  if (current === undefined) {
    throw new ConfigError(`unknown profile "${name}" (${describeKnown(files)})`, requestedFrom);
  }
  for (;;) {
    visited.push(current.name);
    chain.unshift(current);
    const parent = current.extends;
    if (parent === undefined) return chain;
    const where: Where = {
      file: current.file,
      ...(parent.line !== undefined ? { line: parent.line } : {}),
      key: `profiles.${current.name}.extends`,
    };
    if (visited.includes(parent.name)) {
      const loop = [...visited, parent.name].join(' -> ');
      throw new ConfigError(`profiles extend each other in a cycle: ${loop}`, where);
    }
    const next = lookup(parent.name, files);
    if (next === undefined) {
      throw new ConfigError(
        `profile "${current.name}" extends unknown profile "${parent.name}" (${describeKnown(files)})`,
        where,
      );
    }
    current = next;
  }
}
