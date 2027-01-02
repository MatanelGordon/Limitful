/** What a probe has to know about the page it runs in, if there is one. */
export type Page = Readonly<{
  hidden(): boolean;
  stop(): void;
}>;

/** The parts of a browser that are used. Other runtimes have some or none of them. */
type Surroundings = Partial<EventSource> & {
  document?: Partial<EventSource> & { visibilityState?: string };
};

type EventSource = {
  addEventListener(type: string, listener: () => void): void;
  removeEventListener(type: string, listener: () => void): void;
};

const canListen = (target: object | undefined): target is EventSource =>
  target !== undefined &&
  typeof (target as Partial<EventSource>).addEventListener === "function" &&
  typeof (target as Partial<EventSource>).removeEventListener === "function";

/** Reports when a tab becomes visible and when the network is back. Silent outside browsers. */
export function watchPage(onVisible: () => void, onOnline: () => void): Page {
  const root = globalThis as unknown as Surroundings;
  const { document } = root;
  const hidden = (): boolean => document?.visibilityState === "hidden";
  const visibilityChanged = (): void => {
    if (!hidden()) onVisible();
  };
  if (canListen(document)) {
    document.addEventListener("visibilitychange", visibilityChanged);
  }
  if (canListen(root)) root.addEventListener("online", onOnline);
  return {
    hidden,
    stop() {
      if (canListen(document)) {
        document.removeEventListener("visibilitychange", visibilityChanged);
      }
      if (canListen(root)) root.removeEventListener("online", onOnline);
    },
  };
}
