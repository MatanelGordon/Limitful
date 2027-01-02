import { execFile } from "node:child_process";
import process from "node:process";
import { promisify } from "node:util";
import { beforeAll, describe, expect, it } from "vitest";
import { buildFolder, buildForChildren, runChild } from "./support/child.js";

const isWindows = process.platform === "win32";

/** How a process that a signal stopped looks to its parent. */
const endedBy = (signal: "SIGTERM" | "SIGINT") =>
  isWindows
    ? { status: signal === "SIGTERM" ? 143 : 130, signal: null }
    : { status: null, signal };

beforeAll(buildForChildren, 60_000);

// LC-012, with real processes
describe("a process that gets a signal", { timeout: 30_000 }, () => {
  it("finishes its work, cleans up and ends, although a server still listens", async () => {
    const { ended } = runChild(`
      import { createServer } from "node:http";
      const server = createServer().listen(0);
      const work = controller.wrap(async ({ id }) => {
        await new Promise((resolve) => setTimeout(resolve, 20));
        console.log("done", id);
      });
      closeOnSignals([controller], {
        gracePeriod: seconds(20),
        onError,
        cleanup: () => console.log("cleanup"),
      });
      process.on("exit", (status) => console.log("exit", status));
      void work({ id: 1 });
      void work({ id: 2 });
      raise("SIGTERM");
    `);
    expect(await ended()).toEqual({
      ...endedBy("SIGTERM"),
      lines: ["done 1", "done 2", "cleanup", "exit 143"],
      stderr: "",
    });
  });

  it("ends although a task ignores its signal", async () => {
    const { ended } = runChild(`
      const work = controller.wrap((_, { signal }) => {
        signal.addEventListener("abort", () => console.log("aborted"));
        return new Promise(() => setInterval(() => {}, 1000));
      });
      closeOnSignals([controller], {
        gracePeriod: milliseconds(20),
        forceExitAfter: milliseconds(100),
        onError,
        cleanup: () => console.log("cleanup"),
      });
      void work({});
      raise("SIGTERM");
    `);
    expect(await ended()).toEqual({
      ...endedBy("SIGTERM"),
      lines: ["aborted", "error close-timed-out", "cleanup"],
      stderr: "",
    });
  });

  it("cancels on the second SIGINT", async () => {
    const { ended } = runChild(`
      const work = controller.wrap((_, { signal }) => new Promise((resolve) => {
        const timer = setInterval(() => {}, 1000);
        signal.addEventListener("abort", () => {
          clearInterval(timer);
          console.log("aborted");
          resolve();
        });
      }));
      closeOnSignals([controller], { gracePeriod: seconds(20), onError });
      void work({});
      raise("SIGINT");
      setTimeout(() => {
        console.log(controller.snapshot().state);
        raise("SIGINT");
      }, 600);
    `);
    expect(await ended()).toEqual({
      ...endedBy("SIGINT"),
      lines: ["draining", "aborted"],
      stderr: "",
    });
  });

  // npm passes on the SIGINT that the terminal has sent to the process as well
  it("drains when one press arrives twice", async () => {
    const { ended } = runChild(`
      const work = controller.wrap(async (_, { signal }) => {
        signal.addEventListener("abort", () => console.log("aborted"));
        await new Promise((resolve) => setTimeout(resolve, 50));
        console.log("done");
      });
      let signals = 0;
      process.on("SIGINT", () => console.log("signal", ++signals));
      closeOnSignals([controller], { gracePeriod: seconds(20), onError });
      void work({});
      raise("SIGINT");
      setTimeout(() => raise("SIGINT"), 1);
    `);
    expect(await ended()).toEqual({
      ...endedBy("SIGINT"),
      lines: ["signal 1", "signal 2", "done"],
      stderr: "",
    });
  });

  it("ends at once on a SIGINT while cleanup hangs", async () => {
    const { ended } = runChild(`
      closeOnSignals([controller], {
        gracePeriod: seconds(20),
        forceExitAfter: seconds(300),
        onError,
        cleanup: () => {
          console.log("cleanup");
          setTimeout(() => raise("SIGINT"), 10);
          return new Promise(() => {});
        },
      });
      raise("SIGTERM");
      setInterval(() => {}, 1000);
    `);
    expect(await ended()).toEqual({
      ...endedBy("SIGTERM"),
      lines: ["cleanup"],
      stderr: "",
    });
  });

  it("gives work its grace period although nothing else holds the process", async () => {
    const { ended } = runChild(`
      const work = controller.wrap((_, { signal }) => new Promise((resolve) => {
        signal.addEventListener("abort", () => console.log("aborted"));
        process.once("SIGTERM", () => setTimeout(() => {
          console.log("done");
          resolve();
        }, 50).unref());
      }));
      closeOnSignals([controller], { gracePeriod: seconds(20), onError });
      void work({});
      const waiting = setTimeout(() => {}, 5_000);
      process.once("SIGTERM", () => clearTimeout(waiting));
      raise("SIGTERM");
    `);
    expect(await ended()).toEqual({
      ...endedBy("SIGTERM"),
      lines: ["done"],
      stderr: "",
    });
  });

  it.each(["SIGINT", "SIGTERM"] as const)(
    "does not end with status 0 when nothing could finish the drain of %s",
    async (signal) => {
      const { ended } = runChild(`
      closeOnSignals([controller], {
        gracePeriod: milliseconds(50),
        forceExitAfter: milliseconds(50),
        onError,
        cleanup: () => console.log("cleanup"),
      });
      void controller.wrap(() => new Promise(() => {}))({});
      // Linux delivers the signal a moment later.
      const waiting = setTimeout(() => {}, 5_000);
      process.once("${signal}", () => clearTimeout(waiting));
      raise("${signal}");
    `);
      expect(await ended()).toEqual({
        ...endedBy(signal),
        lines: ["error close-timed-out", "cleanup"],
        stderr: "",
      });
    },
  );

  it("ends with the signal although other listeners are left", async () => {
    const { ended } = runChild(`
      process.on("SIGTERM", () => console.log("other"));
      closeOnSignals([controller], { gracePeriod: seconds(20), onError });
      raise("SIGTERM");
      setInterval(() => {}, 1000);
    `);
    expect(await ended()).toEqual({
      ...endedBy("SIGTERM"),
      lines: ["other"],
      stderr: "",
    });
  });

  it("reports an exit listener that throws, and keeps the status", async () => {
    const { ended } = runChild(`
      process.on("unhandledRejection", () => console.log("unhandled"));
      process.on("exit", () => { throw new Error("listener"); });
      closeOnSignals([controller], { gracePeriod: seconds(20), onError });
      raise("SIGTERM");
      setInterval(() => {}, 1000);
    `);
    // The exit listener that repeats the signal does not run after the error.
    expect(await ended()).toEqual({
      status: 143,
      signal: null,
      lines: ["error cleanup-failed"],
      stderr: "",
    });
  });

  it("refuses to be called in a worker thread, which gets no signals", async () => {
    const { ended } = runChild(`
      import { Worker } from "node:worker_threads";
      new Worker(\`
        import("@limitful/node").then(({ closeOnSignals }) =>
          closeOnSignals([], { gracePeriod: 1000, onError: console.error }),
        ).catch((error) => console.log(error.message));
      \`, { eval: true });
    `);
    const { status, lines } = await ended();
    expect(status).toBe(0);
    expect(lines).toEqual([expect.stringMatching(/main thread/)]);
  });

  it("does not stay alive because of the handlers", async () => {
    const { ended } = runChild(`
      closeOnSignals([controller], { gracePeriod: seconds(20), onError });
    `);
    expect(await ended()).toMatchObject({ status: 0, signal: null });
  });

  // Windows has no signals between processes: kill() ends the other one at once.
  describe.skipIf(isWindows)("sent by another process", () => {
    it.each(["SIGTERM", "SIGINT"] as const)("ends by %s", async (signal) => {
      const { child, ready, ended } = runChild(`
        closeOnSignals([controller], {
          gracePeriod: seconds(20),
          onError,
          cleanup: () => console.log("cleanup"),
        });
        setInterval(() => {}, 1000);
        console.log("ready");
      `);
      await ready;
      child.kill(signal);
      expect(await ended()).toEqual({
        ...endedBy(signal),
        lines: ["ready", "cleanup"],
        stderr: "",
      });
    });

    it("gets the default behaviour back when it is undone", async () => {
      const { child, ready, ended } = runChild(`
        closeOnSignals([controller], {
          gracePeriod: seconds(20),
          onError,
          cleanup: () => console.log("cleanup"),
        })();
        setInterval(() => {}, 1000);
        console.log("ready");
      `);
      await ready;
      child.kill("SIGTERM");
      expect(await ended()).toMatchObject({
        signal: "SIGTERM",
        lines: ["ready"],
      });
    });

    it.each([
      ["SIGTERM", 143],
      ["SIGINT", 130],
    ])("gives a shell the status of %s", async (signal, status) => {
      const script = `
        import { closeOnSignals } from "@limitful/node";
        closeOnSignals([], { gracePeriod: 1000, onError: console.error });
        process.kill(process.pid, "${signal}");
        setInterval(() => {}, 1000);
      `;
      const { stdout } = await promisify(execFile)(
        "sh",
        [
          "-c",
          `"$0" --input-type=module --eval "$1"; echo "status $?"`,
          process.execPath,
          script,
        ],
        { cwd: buildFolder },
      );
      expect(stdout).toContain(`status ${status}`);
    });
  });
});
