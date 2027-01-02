// The file-system access the loader needs, as an injectable seam so tests (and Windows path
// tests on a POSIX machine) do not need real files.

import { readFileSync } from 'node:fs';
import { ConfigError } from './errors.js';
import { isFile } from './files.js';

export interface ConfigIo {
  exists(path: string): boolean;
  readFile(path: string): string;
}

export const nodeIo: ConfigIo = {
  exists: isFile,
  readFile: (path) => {
    try {
      return readFileSync(path, 'utf8');
    } catch (error) {
      const code = (error as NodeJS.ErrnoException).code ?? 'unknown error';
      throw new ConfigError(`cannot read file (${code})`, { file: path });
    }
  },
};
