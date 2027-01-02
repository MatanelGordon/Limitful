// A Redis that accepts the connection and never answers (D-208): the real timeout path through the
// real client, with a short timeout. No Redis server needed.

import net from 'node:net';
import { afterEach, describe, expect, it } from 'vitest';
import { createSync } from '../../src/sync/index.js';

const servers: net.Server[] = [];
const sockets: net.Socket[] = [];

afterEach(async () => {
  for (const socket of sockets.splice(0)) socket.destroy();
  for (const server of servers.splice(0)) {
    await new Promise<void>((resolve) => {
      server.close(() => {
        resolve();
      });
    });
  }
});

function silentServer(): Promise<number> {
  return new Promise((resolve) => {
    const server = net.createServer((socket) => {
      sockets.push(socket);
      socket.on('error', () => undefined);
    });
    servers.push(server);
    server.listen(0, '127.0.0.1', () => {
      resolve((server.address() as net.AddressInfo).port);
    });
  });
}

describe('a Redis that never answers', () => {
  it('counts as down after the call timeout, and the machine keeps running', async () => {
    const port = await silentServer();
    const provider = createSync(
      {
        id: 'lan',
        backend: 'redis',
        url: `redis://:pw@127.0.0.1:${String(port)}`,
        key: 'k',
        mode: 'accurate',
      },
      { machine: 'pc-a', callTimeoutMs: 100 },
    );
    const reasons: string[] = [];
    provider.onHealth((event) => reasons.push(event.reason ?? 'healthy'));
    await provider.start();
    expect(provider.health()).toBe('degraded');
    expect(reasons).toHaveLength(1);
    expect(reasons[0]).toContain('100 ms');
    expect(await provider.acquire({ claimId: 'x', kind: 'each', limits: { global: 1 } })).toEqual({
      granted: true,
    });
    await provider.close();
  });
});
