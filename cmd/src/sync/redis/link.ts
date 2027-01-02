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

  constructor(private readonly config: LinkConfig) {}

  private connect(): Promise<Client> {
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
    const pending = client.connect().then(
      () => {
        this.connecting = undefined;
        return client;
      },
      (error: unknown) => {
        this.connecting = undefined;
        if (this.client === client) this.client = undefined;
        client.destroy();
        throw new Error(describeError(error, this.config.url));
      },
    );
    this.connecting = pending;
    return pending;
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
    this.client = undefined;
    this.connecting = undefined;
    if (client !== undefined) client.destroy();
  }

  close(): Promise<void> {
    this.reset();
    return Promise.resolve();
  }
}
