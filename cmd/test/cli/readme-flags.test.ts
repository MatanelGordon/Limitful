// The docs test: the flag tables in cmd/README.md and the flag spec must say the same thing.
// A flag in the README that the parser lacks fails, and so does a flag in the spec that the README
// does not document. Aliases that share one table cell must all parse to the same value.

import { readFileSync } from 'node:fs';
import { describe, expect, it } from 'vitest';
import { COMMANDS, FLAGS, flagsForCommand, type ValueKind } from '../../src/args/flags.js';
import { parseArgs, type ParsedArgs } from '../../src/args/parse.js';

const README = readFileSync(new URL('../../README.md', import.meta.url), 'utf8');

interface Row {
  readonly names: readonly string[];
  readonly placeholder: string | undefined;
  readonly defaultText: string;
  readonly meaning: string;
}

function section(heading: string): string {
  const start = README.indexOf(`\n${heading}\n`);
  if (start < 0) throw new Error(`README has no section ${heading}`);
  const rest = README.slice(start + heading.length + 2);
  const end = rest.search(/\n#{2,3} /);
  return end < 0 ? rest : rest.slice(0, end);
}

function cells(line: string): string[] {
  return line
    .replace(/^\|\s*/, '')
    .replace(/\s*\|\s*$/, '')
    .split(/(?<!\\)\|/)
    .map((cell) => cell.trim().replaceAll('\\|', '|'));
}

function parseRows(text: string): Row[] {
  const rows: Row[] = [];
  for (const line of text.split('\n')) {
    if (!line.startsWith('| `-')) continue;
    const [first = '', second = '', third = ''] = cells(line);
    const inner = first.replace(/^`/, '').replace(/`$/, '');
    const aliases = inner.split(', ').map((alias) => {
      const space = alias.indexOf(' ');
      return space < 0
        ? { name: alias, placeholder: undefined }
        : { name: alias.slice(0, space), placeholder: alias.slice(space + 1) };
    });
    rows.push({
      names: aliases.map((alias) => alias.name),
      placeholder: aliases.find((alias) => alias.placeholder !== undefined)?.placeholder,
      defaultText: second.replaceAll('`', ''),
      meaning: third,
    });
  }
  return rows;
}

function longFlagsIn(text: string): string[] {
  return [...text.matchAll(/`(--[a-z][a-z-]*)(?: <[^`]*>)?`/g)].map((match) => match[1] ?? '');
}

/** The five retry quick-override flags: the README names them in the `--attempts` row. */
function retryFlagNames(eachRows: readonly Row[]): string[] {
  const row = eachRows.find((candidate) => candidate.names.includes('--attempts'));
  if (row === undefined) throw new Error('README each table has no --attempts row');
  const also = /\(also ([^)]*)\)/.exec(row.meaning)?.[1] ?? '';
  return ['--attempts', ...longFlagsIn(also)];
}

const eachRows = parseRows(section('### `limitful each`'));
const batchRows = parseRows(section('### `limitful batch`'));
const globalRows = parseRows(section('### Flags every command takes'));
const RETRY_FLAGS = retryFlagNames(eachRows);

/** Flags that a paragraph such as "It takes ..." or "`batch` also accepts ..." adds to a command. */
function proseFlags(commandSection: string, lead: RegExp): string[] {
  const paragraph = commandSection.split(/\n\s*\n/).find((block) => lead.test(block.trim()));
  if (paragraph === undefined) throw new Error(`no paragraph matching ${String(lead)}`);
  const text = paragraph.replaceAll('\n', ' ');
  return [...longFlagsIn(text), ...(/retry flags/.test(text) ? RETRY_FLAGS : [])];
}

const documented: Readonly<Record<string, ReadonlySet<string>>> = (() => {
  const fromRows = (rows: readonly Row[]): string[] => rows.flatMap((row) => row.names);
  const global = fromRows(globalRows);
  const retrySection = section('### `limitful retry`');
  const batchSection = section('### `limitful batch`');
  return {
    each: new Set([...fromRows(eachRows), ...RETRY_FLAGS, ...global]),
    batch: new Set([
      ...fromRows(batchRows),
      ...proseFlags(batchSection, /^`batch` also accepts/),
      ...global,
    ]),
    retry: new Set([...proseFlags(retrySection, /^It takes/), ...global]),
    config: new Set(global),
    status: new Set(global),
  };
})();

const EXEMPT = new Set(['-h', '--help', '--version']);

const SAMPLE: Readonly<Record<ValueKind, string>> = {
  int: '4',
  duration: '30s',
  'duration-or-off': '2s',
  rate: '10/s',
  text: 'x',
  path: 'f.txt',
  shell: 'pwsh',
  backoff: 'fixed',
  'exit-codes': '1,75',
  param: 'a=b',
  delimiter: ',',
  separator: 'words',
  glob: 'src/**',
  id: 'x',
};

describe('README flag tables', () => {
  it('were found', () => {
    expect(eachRows.length).toBeGreaterThanOrEqual(14);
    expect(batchRows.length).toBe(3);
    expect(globalRows.length).toBeGreaterThanOrEqual(3);
    expect(RETRY_FLAGS).toEqual([
      '--attempts',
      '--delay',
      '--backoff',
      '--max-delay',
      '--retry-on',
    ]);
  });

  it.each(COMMANDS)('%s: the README and the spec document the same flags', (command) => {
    const inSpec = new Set(
      flagsForCommand(command)
        .flatMap((flag) => flag.names)
        .filter((name) => !EXEMPT.has(name)),
    );
    const inReadme = new Set([...(documented[command] ?? [])].filter((name) => !EXEMPT.has(name)));
    const missingFromSpec = [...inReadme].filter((name) => !inSpec.has(name));
    const missingFromReadme = [...inSpec].filter((name) => !inReadme.has(name));
    expect({ missingFromSpec, missingFromReadme }).toEqual({
      missingFromSpec: [],
      missingFromReadme: [],
    });
  });

  it('documents -h, --help and --version in the global table', () => {
    const names = globalRows.flatMap((row) => row.names);
    expect(names).toEqual(expect.arrayContaining(['-h', '--help', '--version', '--profile']));
  });

  it('documents --shell and --stream in the each table', () => {
    const names = eachRows.flatMap((row) => row.names);
    expect(names).toEqual(expect.arrayContaining(['--shell', '--stream']));
  });
});

describe('each table row agrees with the spec', () => {
  const tables: readonly (readonly [string, readonly Row[], string])[] = [
    ['each', eachRows, 'each'],
    ['batch', batchRows, 'batch'],
    ['global', globalRows, 'each'],
  ];
  for (const [label, rows, command] of tables) {
    for (const row of rows) {
      const first = row.names[0] ?? '';
      it(`${label}: ${row.names.join(', ')}`, () => {
        const spec = FLAGS.find((flag) => flag.names.includes(first));
        expect(spec, `the spec has no flag ${first}`).toBeDefined();
        if (spec === undefined) return;
        // The same aliases, in the same order.
        expect(spec.names).toEqual(row.names);
        expect(spec.placeholder).toBe(row.placeholder);
        if (!EXEMPT.has(first)) expect(spec.defaultText).toBe(row.defaultText);

        // Every alias parses, to the same value as the first.
        if (EXEMPT.has(first)) return;
        const outcomes: ParsedArgs[] = row.names.map((name) => {
          const argv = [command, name, ...(spec.kind === undefined ? [] : [SAMPLE[spec.kind]])];
          const outcome = parseArgs(argv);
          if (outcome.kind !== 'run') {
            throw new Error(
              `${argv.join(' ')} did not parse: ${outcome.kind === 'usage-error' ? outcome.message : outcome.kind}`,
            );
          }
          return outcome.parsed;
        });
        for (const parsed of outcomes) expect(parsed).toEqual(outcomes[0]);
        // And the flag did something.
        expect(outcomes[0]).not.toEqual(
          (() => {
            const blank = parseArgs([command]);
            return blank.kind === 'run' ? blank.parsed : undefined;
          })(),
        );
      });
    }
  }

  it('the retry flags named in the README all parse on each, batch and retry', () => {
    for (const command of ['each', 'batch', 'retry']) {
      for (const name of RETRY_FLAGS) {
        const spec = FLAGS.find((flag) => flag.names.includes(name));
        const kind = spec?.kind;
        const argv = [
          command,
          name,
          ...(kind === undefined ? [] : [SAMPLE[kind]]),
          ...(command === 'retry' ? ['--', 'x'] : []),
        ];
        expect(parseArgs(argv).kind, argv.join(' ')).toBe('run');
      }
    }
  });
});
