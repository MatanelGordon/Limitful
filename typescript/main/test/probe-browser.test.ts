import { afterEach, expect, it, vi } from "vitest";
import { setupProbe as setup } from "./support/reads.js";
import { settle } from "./support/virtual-clock.js";

const SECOND = 1_000;

afterEach(() => {
  vi.unstubAllGlobals();
});

class FakePage extends EventTarget {
  visibilityState = "visible";
  show(state: "visible" | "hidden"): Promise<void> {
    this.visibilityState = state;
    this.dispatchEvent(new Event("visibilitychange"));
    return settle();
  }
}

function openPage() {
  const page = new FakePage();
  const root = new EventTarget();
  vi.stubGlobal("document", page);
  vi.stubGlobal("addEventListener", root.addEventListener.bind(root));
  vi.stubGlobal("removeEventListener", root.removeEventListener.bind(root));
  const goOnline = (): Promise<void> => {
    root.dispatchEvent(new Event("online"));
    return settle();
  };
  return { goOnline, page };
}

// D-264
it("pauses while the tab is hidden and catches up once", async () => {
  const { page } = openPage();
  const { clock, read, succeed } = setup();
  await settle();
  await succeed(1);
  await page.show("hidden");
  await clock.advance(10 * SECOND);
  expect(read.calls).toBe(1);
  expect(clock.pendingTimers).toBe(0);
  await page.show("visible");
  expect(read.calls).toBe(2);
  await succeed(2);
  await page.show("hidden");
  await page.show("visible");
  expect(read.calls).toBe(2);
  await clock.advance(SECOND);
  expect(read.calls).toBe(3);
});

it("still makes the first read and manual refreshes in a hidden tab", async () => {
  const { page } = openPage();
  await page.show("hidden");
  const { clock, probe, read, succeed } = setup();
  await settle();
  expect(read.calls).toBe(1);
  await succeed(1);
  const refreshed = probe.refresh();
  await settle();
  await succeed(2);
  expect(await refreshed.orThrow()).toBe(2);
  await clock.advance(10 * SECOND);
  expect(read.calls).toBe(2);
});

// D-264
it("reads again when back online", async () => {
  const { goOnline, page } = openPage();
  const { clock, read, succeed } = setup();
  await settle();
  await succeed(1);
  await goOnline();
  expect(read.calls).toBe(2);
  await succeed(2);
  await page.show("hidden");
  await goOnline();
  expect(read.calls).toBe(2);
  await page.show("visible");
  expect(read.calls).toBe(3);
  await succeed(3);
  await clock.advance(SECOND - 1);
  expect(read.calls).toBe(3);
});

it("works in a worker, which has no document", async () => {
  const { goOnline } = openPage();
  vi.stubGlobal("document", undefined);
  const { read, succeed } = setup();
  await settle();
  await succeed(1);
  await goOnline();
  expect(read.calls).toBe(2);
});

it("stops listening when it closes", async () => {
  const { goOnline, page } = openPage();
  const { probe, read, succeed } = setup();
  const removed = vi.spyOn(page, "removeEventListener");
  await settle();
  await succeed(1);
  await probe.close().orThrow();
  expect(removed).toHaveBeenCalledOnce();
  await goOnline();
  await page.show("visible");
  expect(read.calls).toBe(1);
});
