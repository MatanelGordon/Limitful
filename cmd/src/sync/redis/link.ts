// One Redis connection for one sync, with the failure handling a provider needs: no offline queue
// (a command while disconnected fails at once), no automatic reconnect (the provider decides when to
// try again, with its own bounded backoff), and every error stripped of the url's password.

import { createClient } from 'redis';
import { redactMessage } from './redact.js';
import type { Script } from './scripts.js';

/** The few things used of the client; a narrow type keeps the library's deep generics out of our code. */
interface Client {
  readonly isReady: boolean;
  connect(): Promise<unknown>;
  destroy(): void;
  on(event: 'error', listener: (error: unknown) => void): unknown;
  sendCommand(args: readonly string[]): Promise<unknown>;
}

export interface LinkConfig {
  /** Contains a secret. */
  readonly url: string;
  readonly connectTimeoutMs: number;
}

export function describeError(error: unknown, url: string): string {
  if (error instanceof AggregateError && error.errors.length > 0) {
    return describeError(error.errors[0], url);
  }
  const code = (error as { code?: unknown } | null)?.code;
  const message = error instanceof Error ? error.message : String(error);
  const text = message === '' && typeof code === 'string' ? code : message;
  return redactMessage(text === '' ? 'connection failed' : text, url);
}

export class RedisLink {
  private client: Client | undefined;
  private connecting: Promise<Client> | undefined;
  /** Rejects the connection attempt in flight, so a reset or close does not leave it hanging. */
  private abort: ((error: Error) => void) | undefined;
  private closed = false;

  constructor(private readonly config: LinkConfig) {}

  private connect(): Promise<Client> {
    if (this.closed) return Promise.reject(new Error('the connection is closed'));
    if (this.client?.isReady === true) return Promise.resolve(this.client);
    if (this.connecting !== undefined) return this.connecting;
    const client = createClient({
      url: this.config.url,
      RESP: 2,
      socket: { connectTimeout: this.config.connectTimeoutMs, reconnectStrategy: false },
      disableOfflineQueue: true,
    }) as unknown as Client;
    // An unhandled 'error' event would crash the process; a failed call already reports it.
    client.on('error', () => undefined);
    this.client = client;
    const attempt = new Promise<Client>((resolve, reject) => {
      this.abort = reject;
      client.connect().then(() => {
        resolve(client);
      }, reject);
    });
    const pending: Promise<Client> = attempt.then(
      () => {
        this.settle(pending);
        if (this.closed) {
          // Closed while the connection was being made: do not leave it open.
          client.destroy();
          throw new Error('the connection is closed');
        }
        return client;
      },
      (error: unknown) => {
        this.settle(pending);
        if (this.client === client) this.client = undefined;
        client.destroy();
        throw new Error(describeError(error, this.config.url));
      },
    );
    this.connecting = pending;
    return pending;
  }

  private settle(pending: Promise<Client>): void {
    if (this.connecting === pending) {
      this.connecting = undefined;
      this.abort = undefined;
    }
  }

  /** Run a script: `EVALSHA`, and `EVAL` (which also caches it) when the server does not know it yet. */
  async eval(
    script: Script,
    keys: readonly string[],
    args: readonly (string | number)[],
  ): Promise<unknown> {
    const client = await this.connect();
    const tail = [String(keys.length), ...keys, ...args.map(String)];
    try {
      try {
        return await client.sendCommand(['EVALSHA', script.sha, ...tail]);
      } catch (error) {
        if (!(error instanceof Error) || !error.message.includes('NOSCRIPT')) throw error;
        return await client.sendCommand(['EVAL', script.body, ...tail]);
      }
    } catch (error) {
      // The original error is not attached as a cause: it may carry the url, and the url is a secret.
      // eslint-disable-next-line preserve-caught-error
      throw new Error(describeError(error, this.config.url));
    }
  }

  /** Drop the connection, even a half-open one; the next call connects again. */
  reset(): void {
    const client = this.client;
    const abort = this.abort;
    this.client = undefined;
    this.connecting = undefined;
    this.abort = undefined;
    abort?.(new Error('the connection was dropped'));
    if (client !== undefined) client.destroy();
  }

  /** Close for good: no call connects again. */
  close(): Promise<void> {
    this.closed = true;
    this.reset();
    return Promise.resolve();
  }
}
