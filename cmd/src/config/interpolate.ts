// `${NAME}` injection for string values (see README "Environment injection").
//
//   ${NAME}            value of NAME; error if unset
//   ${NAME:-fallback}  value of NAME, or the literal fallback if unset or empty
//   ${NAME:?message}   error with message if unset or empty
//   $$                 a literal $
//
// A `$` followed by anything else stays as it is. The result is never expanded again, and a
// fallback is literal text up to the first `}`.

export class InterpolationError extends Error {
  readonly variable: string;

  constructor(message: string, variable: string) {
    super(message);
    this.name = 'InterpolationError';
    this.variable = variable;
  }
}

export interface Expansion {
  readonly value: string;
  /** True when at least one `${...}` or `$$` was replaced. */
  readonly changed: boolean;
}

const NAME = /^[A-Za-z_][A-Za-z0-9_]*/;

export function expandString(
  input: string,
  lookup: (name: string) => string | undefined,
): Expansion {
  let output = '';
  let changed = false;
  let index = 0;
  while (index < input.length) {
    const char = input.charAt(index);
    if (char !== '$') {
      output += char;
      index += 1;
      continue;
    }
    const next = input[index + 1];
    if (next === '$') {
      output += '$';
      changed = true;
      index += 2;
      continue;
    }
    if (next !== '{') {
      output += '$';
      index += 1;
      continue;
    }
    const close = input.indexOf('}', index + 2);
    if (close === -1) {
      throw new InterpolationError(`unterminated \${ in ${JSON.stringify(input)}`, '');
    }
    const body = input.slice(index + 2, close);
    output += expandReference(body, lookup);
    changed = true;
    index = close + 1;
  }
  return { value: output, changed };
}

function expandReference(body: string, lookup: (name: string) => string | undefined): string {
  const nameMatch = NAME.exec(body);
  if (nameMatch === null) {
    throw new InterpolationError(
      `invalid variable reference \${${body}}: a name starts with a letter or underscore`,
      '',
    );
  }
  const name = nameMatch[0];
  const rest = body.slice(name.length);
  const value = lookup(name);
  if (rest === '') {
    if (value === undefined) {
      throw new InterpolationError(`environment variable ${name} is not set`, name);
    }
    return value;
  }
  if (rest.startsWith(':-')) {
    return value === undefined || value === '' ? rest.slice(2) : value;
  }
  if (rest.startsWith(':?')) {
    if (value === undefined || value === '') {
      const message = rest.slice(2);
      throw new InterpolationError(
        message === ''
          ? `environment variable ${name} is not set or empty`
          : `environment variable ${name}: ${message}`,
        name,
      );
    }
    return value;
  }
  throw new InterpolationError(
    `invalid variable reference \${${body}}: use \${NAME}, \${NAME:-fallback} or \${NAME:?message}`,
    name,
  );
}
