import { EXIT, type CommandHandler } from './context.js';

export const runEach: CommandHandler = (input) => {
  input.io.stderr.write('limitful each: not implemented yet\n');
  return Promise.resolve(EXIT.usage);
};
