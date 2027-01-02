// `--help` text comes from the same spec table that drives parsing.

import { describe, expect, it } from 'vitest';
import { COMMANDS, flagsForCommand } from '../../src/args/flags.js';
import { renderHelp } from '../../src/args/help.js';

describe('command help', () => {
  it.each(COMMANDS)(
    '%s names every flag it takes, with its alias, default and meaning',
    (command) => {
      const text = renderHelp(command);
      for (const flag of flagsForCommand(command)) {
        for (const name of flag.names)
          expect(text, `${command} help lacks ${name}`).toContain(name);
        expect(text).toContain(flag.help);
        if (flag.placeholder !== undefined) expect(text).toContain(flag.placeholder);
        if (flag.id !== 'help' && flag.id !== 'version') {
          const shown = flag.defaults?.[command] ?? flag.defaultText;
          expect(text).toContain(`default: ${shown}`);
        }
      }
    },
  );

  it('does not list a flag the command does not take', () => {
    expect(renderHelp('each')).not.toContain('--watch');
    expect(renderHelp('batch')).not.toContain('--keep-going');
    expect(renderHelp('retry')).not.toContain('--concurrency');
    expect(renderHelp('config')).not.toContain('--attempts');
  });

  it('shows the usage line of the command', () => {
    expect(renderHelp('each')).toContain(
      'Usage: limitful each [flags] [-- command...] [::: inputs...]',
    );
    expect(renderHelp('batch')).toContain('Usage: limitful batch [flags] [-- command...]');
    expect(renderHelp('retry')).toContain('Usage: limitful retry [flags] -- command...');
    expect(renderHelp('config')).toContain('Usage: limitful config [--profile <name>]');
    expect(renderHelp('status')).toContain('Usage: limitful status [--profile <name>]');
  });

  it('retry defaults --attempts to 3, because retrying is the point', () => {
    const line = renderHelp('retry')
      .split('\n')
      .find((text) => text.includes('--attempts'));
    expect(line).toContain('default: 3');
    const eachLine = renderHelp('each')
      .split('\n')
      .find((text) => text.includes('--attempts'));
    expect(eachLine).toContain('default: 1');
  });

  it('is LF text that ends in a newline', () => {
    for (const command of COMMANDS) {
      const text = renderHelp(command);
      expect(text.endsWith('\n')).toBe(true);
      expect(text).not.toContain('\r');
    }
  });
});

describe('top-level help', () => {
  const text = renderHelp(undefined);

  it('lists the five commands and what each does', () => {
    for (const command of COMMANDS) expect(text).toContain(`  ${command}`);
    expect(text).toContain('Run one command per input');
    expect(text).toContain('Usage: limitful [flags] <command>');
  });

  it('lists the global flags', () => {
    for (const name of ['--profile', '-h, --help', '--version']) expect(text).toContain(name);
  });

  it('points at the command help', () => {
    expect(text).toContain('limitful <command> --help');
  });
});
