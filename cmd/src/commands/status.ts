import { EXIT, type CommandHandler } from './context.js';

export const runStatus: CommandHandler = (input) => {
  input.io.stderr.write('limitful status: not implemented yet\n');
  return Promise.resolve(EXIT.usage);
};
