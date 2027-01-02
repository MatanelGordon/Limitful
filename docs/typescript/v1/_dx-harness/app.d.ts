// The reader's own application, as the examples use it. No Limitful names here:
// a missing one in an example has to stay an error.
type User = Readonly<{ id: string; name: string }>;
type Message = Readonly<{ to: string; text: string }>;
type Row = Readonly<{ id: string }>;
type Payment = Readonly<{ paymentId: string }>;
type Settings = Readonly<{ theme: string }>;
type Webhook = Readonly<{ url: string }>;
type Order = Readonly<{ orderId: string }>;
type Health = Readonly<{ isUp: boolean }>;
type Outcome<Value> =
  | Readonly<{ ok: true; value: Value }>
  | Readonly<{ ok: false; error: Readonly<{ type: "refused" }> }>;

declare function fetchUser(
  input: Readonly<{ userId: string }>,
  context?: Readonly<{ signal: AbortSignal }>,
): Promise<User>;
declare function readRecord(input: Row): Promise<Row>;
declare function writeRecord(input: Row): Promise<void>;
declare function chargeCard(
  input: Payment & Readonly<{ idempotencyKey: string }>,
): Promise<Payment>;
declare function refundCard(input: Payment): Promise<Payment>;
declare function issueInvoice(
  input: Readonly<{ idempotencyKey: string }>,
): Promise<void>;
declare function fetchSettings(
  input: Readonly<{ tenantId: string }>,
): Promise<Settings>;
declare function uploadFile(input: File): Promise<string>;
declare function uploadAsset(
  input: Readonly<{ asset: Readonly<{ estimatedCredits: number }> }>,
): Promise<void>;
declare function processRequest(
  input: Readonly<{ tenantId: string }>,
): Promise<string>;
declare function processWebhook(
  input: Readonly<{ webhook: Webhook }>,
): Promise<void>;
declare function saveFailedWebhook(
  jobId: string,
  input: Readonly<{ webhook: Webhook }>,
  error: unknown,
): void;
declare function writeLines(
  lines: readonly Readonly<{ line: string }>[],
): Promise<Outcome<void>[]>;
declare function placeOrders(
  orders: readonly Order[],
): Promise<Outcome<string>[]>;
declare function cancelOrder(orderId: string): Promise<void>;
declare function countTokens(text: string): number;
declare function readVendorQuota(
  context: Readonly<{ signal: AbortSignal }>,
): Promise<number>;
declare function readDatabaseHealth(
  context: Readonly<{ signal: AbortSignal }>,
): Promise<Health>;
/** From 0, no pressure, to 1. */
declare function readDatabasePressure(
  context: Readonly<{ signal: AbortSignal }>,
): Promise<number>;
declare function isTooManyRequests(cause: unknown): boolean;
declare function planOf(tenantId: string): "free" | "paid";

declare function render(user: User): void;
declare function report(error: unknown): void;
declare function showMissing(id: string): void;
declare function showFreeCapacity(): void;
declare function showHealth(health: Health): void;
declare function requestCount(): number;

declare const request: Readonly<{ signal: AbortSignal }>;
declare const files: readonly File[];
declare const message: Message;
declare const asset: Readonly<{ estimatedCredits: number }>;
declare const webhook: Webhook;
declare const workerFile: string;
declare const repository: {
  load(userId: string): Promise<User>;
  find(userId: string): Promise<User | undefined>;
  loadMany(userIds: readonly string[]): Promise<User[]>;
  findMany(lookups: readonly Readonly<{ userId: string }>[]): Promise<
    (
      | Readonly<{ ok: true; value: User }>
      | Readonly<{
          ok: false;
          error: Readonly<{ type: "not-found"; userId: string }>;
        }>
    )[]
  >;
};
declare const database: {
  insertMany(
    rows: readonly Row[],
  ): Promise<readonly Readonly<{ id: string; problem?: string }>[]>;
};
declare const vendor: {
  readHealth(options: Readonly<{ signal: AbortSignal }>): Promise<Health>;
};
declare const provider: {
  send(message: Message): Promise<string>;
  embed(texts: readonly string[]): Promise<number[][]>;
};
declare const metrics: {
  observe(event: unknown): void;
  observe(name: string, value: number): void;
  increment(name: string, labels: Readonly<Record<string, string>>): void;
};
declare const meter: {
  createCounter(name: string): {
    add(value: number, attributes: Readonly<Record<string, string>>): void;
  };
};

/** The examples must not need a dependency that the workspace does not have. */
declare module "piscina" {
  export default class Piscina {
    constructor(options: { filename: string; maxThreads?: number });
    run(task: unknown, options: { signal: AbortSignal }): Promise<unknown>;
  }
}

declare module "redis" {
  type Client = {
    on(event: "error", listener: (error: unknown) => void): void;
    connect(): Promise<unknown>;
    close(): Promise<void>;
    sendCommand(args: string[]): Promise<unknown>;
  };
  export function createClient(options?: { url: string }): Client;
}

/** The part of Node.js that the examples use. */
declare const process: {
  on(signal: "SIGINT" | "SIGTERM", listener: () => void): void;
  exit(): never;
};
