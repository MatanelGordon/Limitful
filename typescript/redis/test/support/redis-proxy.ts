import { once } from "node:events";
import { type AddressInfo, connect, createServer, type Socket } from "node:net";

/** A TCP proxy in front of Redis, so that one process can lose its connection, or wait for a stalled one. */
export async function startProxy(url: string) {
  const { hostname, port } = new URL(url);
  const sockets = new Set<Socket>();
  /** Both directions of every connection. */
  const pipes = new Map<Socket, Socket>();
  let isCut = false;
  let isStalled = false;

  const track = (socket: Socket, other: () => Socket) => {
    sockets.add(socket);
    socket.on("error", () => undefined);
    socket.on("close", () => {
      sockets.delete(socket);
      pipes.delete(socket);
      other().destroy();
    });
  };
  const connectPipes = () => {
    for (const [from, to] of pipes) from.unpipe(to).pipe(to);
  };
  const server = createServer((incoming) => {
    if (isCut) {
      incoming.destroy();
      return;
    }
    const outgoing = connect(Number(port || 6_379), hostname);
    track(incoming, () => outgoing);
    track(outgoing, () => incoming);
    pipes.set(incoming, outgoing).set(outgoing, incoming);
    if (!isStalled) connectPipes();
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");

  const cut = () => {
    isCut = true;
    for (const socket of sockets) socket.destroy();
  };
  const proxied = new URL(url);
  proxied.hostname = "127.0.0.1";
  proxied.port = String((server.address() as AddressInfo).port);
  return {
    url: proxied.href,
    /** Breaks every connection and refuses new ones. */
    cut,
    restore: () => {
      isCut = false;
    },
    /** Keeps connections open, but holds back what they send. */
    stall: () => {
      isStalled = true;
      for (const [from, to] of pipes) from.unpipe(to).pause();
    },
    /** Delivers what was held back. */
    resume: () => {
      isStalled = false;
      connectPipes();
    },
    close: () => {
      cut();
      server.close();
    },
  };
}
