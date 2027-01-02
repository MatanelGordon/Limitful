// smol-toml reports no positions, so this scans the TOML source for table headers and keys and
// remembers the line each one starts on. It is best effort and exact for ordinary files.
//
// A path is a list of key names, with a number wherever it passes through an array of tables
// (`['sync', 1, 'url']` is the `url` of the second `[[sync]]`). The answer for a path nobody
// wrote down (a key inside an inline table, say) is the line of its closest known ancestor.

export type LocatorPath = readonly (string | number)[];
export type Locator = (path: LocatorPath) => number | undefined;

const SEPARATOR = '\u0000';

function keyOf(path: LocatorPath): string {
  return path.map(String).join(SEPARATOR);
}

const BARE = /^[A-Za-z0-9_-]+/;

/** Read a possibly dotted, possibly quoted key starting at `start`. */
function readKey(text: string, start: number): { segments: string[]; end: number } | undefined {
  const segments: string[] = [];
  let index = start;
  for (;;) {
    while (text[index] === ' ' || text[index] === '\t') index += 1;
    const quote = text[index];
    if (quote === '"' || quote === "'") {
      let end = index + 1;
      while (end < text.length && text[end] !== quote) {
        end += quote === '"' && text[end] === '\\' ? 2 : 1;
      }
      if (end >= text.length) return undefined;
      segments.push(text.slice(index + 1, end));
      index = end + 1;
    } else {
      const bare = BARE.exec(text.slice(index));
      if (bare === null) return undefined;
      segments.push(bare[0]);
      index += bare[0].length;
    }
    while (text[index] === ' ' || text[index] === '\t') index += 1;
    if (text[index] === '.') {
      index += 1;
      continue;
    }
    return { segments, end: index };
  }
}

interface ValueState {
  readonly depth: number;
  readonly multiline: '"""' | "'''" | undefined;
}

/** Advance over one line of a value, tracking brackets and multi-line strings. */
function scanValue(line: string, from: number, state: ValueState): ValueState {
  let depth = state.depth;
  let multiline = state.multiline;
  let index = from;
  while (index < line.length) {
    if (multiline !== undefined) {
      const close = line.indexOf(multiline, index);
      if (close === -1) return { depth, multiline };
      index = close + 3;
      multiline = undefined;
      continue;
    }
    const char = line[index];
    if (char === '#') break;
    if (char === '"' || char === "'") {
      if (line.startsWith(char.repeat(3), index)) {
        multiline = char === '"' ? '"""' : "'''";
        index += 3;
        continue;
      }
      let end = index + 1;
      while (end < line.length && line[end] !== char) {
        end += char === '"' && line[end] === '\\' ? 2 : 1;
      }
      index = end + 1;
      continue;
    }
    if (char === '[' || char === '{') depth += 1;
    if (char === ']' || char === '}') depth -= 1;
    index += 1;
  }
  return { depth, multiline };
}

/** Build a lookup of source lines for the keys and tables of one TOML document. */
export function buildLocator(source: string): Locator {
  const lines = new Map<string, number>();
  const arrayCounts = new Map<string, number>();
  let context: (string | number)[] = [];
  let state: ValueState = { depth: 0, multiline: undefined };

  /** Path of a header or key, inserting the index of the latest element of any array of tables. */
  function withIndices(segments: readonly string[], isArrayHeader = false): (string | number)[] {
    const result: (string | number)[] = [];
    segments.forEach((segment, position) => {
      result.push(segment);
      if (isArrayHeader && position === segments.length - 1) return;
      const count = arrayCounts.get(keyOf(result));
      if (count !== undefined) result.push(count - 1);
    });
    return result;
  }

  source.split(/\r?\n/).forEach((rawLine, index) => {
    const lineNumber = index + 1;
    if (state.depth > 0 || state.multiline !== undefined) {
      state = scanValue(rawLine, 0, state);
      return;
    }
    const line = rawLine.trimStart();
    if (line === '' || line.startsWith('#')) return;

    if (line.startsWith('[')) {
      const isArray = line.startsWith('[[');
      const key = readKey(line, isArray ? 2 : 1);
      if (key === undefined) return;
      if (isArray) {
        const base = withIndices(key.segments, true);
        const counterKey = keyOf(base);
        const count = arrayCounts.get(counterKey) ?? 0;
        arrayCounts.set(counterKey, count + 1);
        context = [...base, count];
      } else {
        context = withIndices(key.segments);
      }
      lines.set(keyOf(context), lineNumber);
      return;
    }

    const key = readKey(line, 0);
    if (key === undefined || line[key.end] !== '=') return;
    const offset = rawLine.length - line.length;
    lines.set(keyOf([...context, ...key.segments]), lineNumber);
    state = scanValue(rawLine, offset + key.end + 1, { depth: 0, multiline: undefined });
  });

  return (path) => {
    for (let length = path.length; length > 0; length -= 1) {
      const found = lines.get(keyOf(path.slice(0, length)));
      if (found !== undefined) return found;
    }
    return undefined;
  };
}
