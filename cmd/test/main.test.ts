import { describe, expect, it } from "vitest";
import { main } from "../src/main.js";
import { captureIo } from "./support/capture-io.js";

const run = async (...argv: string[]) => {
  const captured = captureIo();
  const code = await main(argv, captured.io, {});
  return {
    code,
    stdout: captured.stdout(),
    stderr: captured.stderr(),
  };
};

const commands = ["each", "batch", "retry", "config", "status"] as const;

describe("main", () => {
  it("prints the usage, listing every command, for --help", async () => {
    const { code, stdout, stderr } = await run("--help");
    expect(code).toBe(0);
    expect(stderr).toBe("");
    expect(stdout).toMatch(/^Usage: limitful /);
    for (const command of commands) {
      expect(stdout).toMatch(new RegExp(`^\\s+${command}\\s`, "m"));
    }
  });

  it("prints the same usage for -h", async () => {
    const long = await run("--help");
    const short = await run("-h");
    expect(short).toEqual(long);
  });

  it("prints the package version for --version", async () => {
    const { code, stdout, stderr } = await run("--version");
    expect(code).toBe(0);
    expect(stderr).toBe("");
    expect(stdout).toMatch(/^\d+\.\d+\.\d+\S*\n$/);
  });

  it("prints the same version for -v", async () => {
    expect(await run("-v")).toEqual(await run("--version"));
  });

  it.each(commands)(
    "exits 2 and says %s is not implemented yet",
    async (command) => {
      const { code, stdout, stderr } = await run(command, "--whatever");
      expect(code).toBe(2);
      expect(stdout).toBe("");
      expect(stderr).toBe(`limitful: "${command}" is not implemented yet.\n`);
    },
  );

  it("exits 2 and points at --help for an unknown command", async () => {
    const { code, stdout, stderr } = await run("frobnicate");
    expect(code).toBe(2);
    expect(stdout).toBe("");
    expect(stderr).toBe(
      'limitful: unknown command "frobnicate". Run "limitful --help" for the list.\n',
    );
  });

  it("exits 2 and prints the usage on stderr when no command is given", async () => {
    const { code, stdout, stderr } = await run();
    expect(code).toBe(2);
    expect(stdout).toBe("");
    expect(stderr).toMatch(/^Usage: limitful /);
  });

  it("lets --help win over a command that comes after it", async () => {
    const { code, stdout } = await run("--help", "each");
    expect(code).toBe(0);
    expect(stdout).toMatch(/^Usage: limitful /);
  });
});
