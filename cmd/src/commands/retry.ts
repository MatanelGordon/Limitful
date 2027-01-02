import { EXIT, type CommandHandler } from './context.js';

export const runRetry: CommandHandler = (input) => {
  input.io.stderr.write('limitful retry: not implemented yet\n');
  return Promise.resolve(EXIT.usage);
};
