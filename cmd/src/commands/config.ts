// `limitful config`: print the resolved configuration and where each value came from.

import { renderConfig } from '../config/index.js';
import { EXIT, loadConfigFor, type CommandHandler } from './context.js';

export const runConfig: CommandHandler = (input) => {
  const { config, sources } = loadConfigFor(input.parsed, input);
  input.io.stdout.write(renderConfig(config, sources));
  return Promise.resolve(EXIT.ok);
};
