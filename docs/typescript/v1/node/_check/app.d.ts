// Names that belong to the reader's application in the examples of the Node
// pages. They exist so that the examples type-check.
export {};

declare global {
  type Order = Readonly<{ id: string; total: number }>;
  type Row = Readonly<{ id: string; email: string }>;

  /** The reader's own work. */
  function renderReport(id: string, signal: AbortSignal): Promise<Uint8Array>;
  function sendEmail(row: Row, signal: AbortSignal): Promise<void>;
  function chargeOrder(order: Order, signal: AbortSignal): Promise<string>;

  /** A worker pool, such as Piscina. */
  const pool: Readonly<{
    run(task: unknown, options?: { signal?: AbortSignal }): Promise<unknown>;
  }>;

  /** The reader's own infrastructure. */
  const database: Readonly<{ end(): Promise<void> }>;
  const redis: Readonly<{ quit(): Promise<unknown> }>;
  const logger: Readonly<{
    info(message: string, fields?: object): void;
    error(message: string, fields?: object): void;
  }>;
}
