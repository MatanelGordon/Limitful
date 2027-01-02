/** Where the tool writes. Injected so tests can capture what a run prints. */
export interface Writer {
  readonly write: (text: string) => void;
}

export interface Io {
  readonly stdout: Writer;
  readonly stderr: Writer;
}

/** The real terminal. The only place in `src` that touches the process streams. */
export const processIo = (): Io => ({
  stdout: { write: (text) => void process.stdout.write(text) },
  stderr: { write: (text) => void process.stderr.write(text) },
});
