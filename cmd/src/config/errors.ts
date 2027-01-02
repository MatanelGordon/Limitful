// Typed configuration errors and warnings. The CLI prints `error.message` and exits 2
// (125 for `retry`); a warning is printed and the run continues.

export interface Where {
  readonly file?: string;
  readonly line?: number;
  /** Dotted key path, for example `rate-controller.concurrency`. */
  readonly key?: string;
  /** The environment variable the value came from. */
  readonly variable?: string;
  /** True when the value came from a command-line flag. */
  readonly flag?: boolean;
}

function locationPrefix(where: Where): string {
  if (where.file !== undefined) {
    return where.line === undefined ? where.file : `${where.file}:${String(where.line)}`;
  }
  if (where.variable !== undefined) return `environment variable ${where.variable}`;
  if (where.flag === true) return 'command line';
  return '';
}

/** `file:line: key: detail`, leaving out whatever is not known. */
export function formatProblem(detail: string, where: Where): string {
  const parts = [locationPrefix(where), where.key ?? '', detail].filter((part) => part !== '');
  return parts.join(': ');
}

export class ConfigError extends Error {
  /** The message without the location prefix. */
  readonly detail: string;
  readonly file?: string;
  readonly line?: number;
  readonly key?: string;
  readonly variable?: string;

  constructor(detail: string, where: Where = {}) {
    super(formatProblem(detail, where));
    this.name = 'ConfigError';
    this.detail = detail;
    if (where.file !== undefined) this.file = where.file;
    if (where.line !== undefined) this.line = where.line;
    if (where.key !== undefined) this.key = where.key;
    if (where.variable !== undefined) this.variable = where.variable;
  }
}

export interface ConfigWarning {
  /** Location prefix and message, ready to print. */
  readonly message: string;
  readonly detail: string;
  readonly file?: string;
  readonly line?: number;
  readonly key?: string;
}

export function makeWarning(detail: string, where: Where = {}): ConfigWarning {
  return {
    message: formatProblem(detail, where),
    detail,
    ...(where.file !== undefined ? { file: where.file } : {}),
    ...(where.line !== undefined ? { line: where.line } : {}),
    ...(where.key !== undefined ? { key: where.key } : {}),
  };
}
