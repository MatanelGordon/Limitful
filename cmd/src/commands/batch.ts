import { EXIT, type CommandHandler } from './context.js';

export const runBatch: CommandHandler = (input) => {
  input.io.stderr.write('limitful batch: not implemented yet\n');
  return Promise.resolve(EXIT.usage);
};
