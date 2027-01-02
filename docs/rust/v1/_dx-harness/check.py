"""Extract standalone Rust examples. Count Cargo artifacts, not absence of errors.

Without arguments every page is checked against the stubs. With `--real` the v1 pages are
checked against the crates in `rust/`, from the `real/` package, and their tests are run.
"""
from dataclasses import dataclass
import json
import os
from pathlib import Path
import re
import shlex
import signal
import subprocess
import sys
from typing import Iterable, Iterator

# Pages about what ships after v1, and the historical reviews: only the stubs can carry them.
STUB_ONLY = frozenset({
    "adaptive-capacity-policy.md", "probe.md", "synchronization-provider.md",
    "redis-synchronization.md", "dx-review.md", "research.md",
})
FRAGMENT = "<!-- dx: fragment -->"
# An example of an API that ships after v1, on a page that is otherwise v1.
AFTER_V1 = "<!-- dx: after-v1 -->"
# The only spelling that is checked. `rs` and `Rust` render the same and would be left out.
RUST_INFO = re.compile(r"(rust|rs)(?:,|\s|$)", re.IGNORECASE)
# A Rust fence that does not open a block at the top level: in a quote, or indented like code.
HIDDEN_FENCE = re.compile(r"^[ \t>]*(?:`{3,}|~{3,})[ \t]*(?:rust|rs)(?:,|\s|$)", re.IGNORECASE)
TEST_ATTRIBUTE = re.compile(r"(?m)^\s*#\[(?:tokio::)?test\b")
# The tests on the pages use paused time and end in milliseconds. One that hangs must not block the run.
TEST_SECONDS = 300


@dataclass(frozen=True)
class Block:
    page: str
    line: int
    heading: str
    source: str
    fragment: bool
    after_v1: bool = False

    @property
    def target(self) -> str:
        slug = re.sub("[^a-z0-9_]", "_", self.page.lower().removesuffix(".md"))
        return f"dx_{slug}_{self.line}"

    @property
    def program(self) -> bool:
        """Whether the block has a `main`: it is an example target then, and a test target otherwise."""
        return bool(re.search(r"(?m)^(?:pub )?(?:async )?fn main\s*\(", self.source))

    @property
    def label(self) -> str:
        return f"{self.page}:{self.line} § {self.heading}"


def extract(page: str, text: str) -> Iterator[Block]:
    lines = text.splitlines(keepends=True)
    headings: dict[int, str] = {}
    i = 0
    while i < len(lines):
        line = lines[i]
        if heading := re.match(r"^ {0,3}(#{1,6})\s+(.+)", line):
            level = len(heading[1])
            headings = {k: v for k, v in headings.items() if k < level}
            headings[level] = heading[2].strip()
        opening = re.match(r"^ {0,3}(`{3,}|~{3,})(.*)", line)
        start = i
        i += 1
        if not opening:
            if HIDDEN_FENCE.match(line):
                raise ValueError(
                    f"{page}:{start+1}: this Rust fence is quoted or indented four columns or more, so it "
                    "would not be checked; start it within three columns, outside a quote"
                )
            continue
        fence = opening[1]
        closing = re.compile(r"^ {0,3}" + fence[0] + "{%d,}" % len(fence) + r"\s*$")
        while i < len(lines) and not closing.match(lines[i]):
            i += 1
        language = RUST_INFO.match(opening[2].strip())
        if language and language[1] != "rust":
            raise ValueError(
                f"{page}:{start+1}: a `{language[1]}` fence would not be checked; write it as `rust`"
            )
        if language:
            if i == len(lines):
                raise ValueError(f"{page}:{start+1}: unclosed Rust fence")
            marker = lines[start-1].strip() if start > 0 else ""
            yield Block(page, start+1, " / ".join(headings.values()),
                        "".join(lines[start+1:i]), marker == FRAGMENT, marker == AFTER_V1)
        i += 1


def generate(blocks: Iterable[Block]) -> None:
    paths = set()
    for block in blocks:
        # main gets normal binary checking; other snippets get --test, so
        # #[test], #[tokio::test] and cfg(test) bodies cannot disappear.
        path = Path("examples" if block.program else "tests") / f"{block.target}.rs"
        path.parent.mkdir(exist_ok=True)
        if not path.exists() or path.read_text(encoding="utf-8") != block.source:
            path.write_text(block.source, encoding="utf-8", newline="\n")
        paths.add(path)
    for directory in ("examples", "tests"):
        for stale in Path(directory).glob("dx_*.rs"):
            if stale not in paths:
                stale.unlink()


def check(blocks: dict[str, Block]) -> tuple[set[str], bool]:
    passed: set[str] = set()
    failed: set[str] = set()
    # CARGO may name a wrapper, for example one that runs a single Cargo at a time.
    cargo_command = shlex.split(os.environ.get("CARGO", "cargo"))
    cmd = [*cargo_command, "check", "--quiet", "--all-targets", "--keep-going", "--message-format=json"]
    with subprocess.Popen(cmd, stdout=subprocess.PIPE, text=True) as cargo:
        assert cargo.stdout is not None
        for line in cargo.stdout:
            event = json.loads(line)
            target = event.get("target", {}).get("name")
            if event["reason"] == "compiler-artifact" and target in blocks:
                passed.add(target)
            if event["reason"] == "compiler-message" and event["message"]["level"] == "error":
                if target in blocks:
                    failed.add(target)
                    print(blocks[target].label, file=sys.stderr)
                print(event["message"]["rendered"], file=sys.stderr)
    for name in blocks.keys() - passed - failed:
        print(f"{blocks[name].label}: no compiler artifact", file=sys.stderr)
    # An infrastructure, stub or newcomer failure is also fatal.
    if cargo.returncode and not failed:
        print(f"cargo check exited {cargo.returncode} outside the snippets", file=sys.stderr)
    return passed - failed, cargo.returncode == 0


def run_tests(blocks: dict[str, Block]) -> tuple[set[str], bool]:
    """Runs the tests of these blocks. Returns the blocks with a failing test, and whether all ran."""
    passed = failed = 0
    broken: set[str] = set()
    ran = True
    if blocks:
        cargo_command = shlex.split(os.environ.get("CARGO", "cargo"))
        cmd = [*cargo_command, "test", "--quiet", "--no-fail-fast", *(f"--test={name}" for name in sorted(blocks))]
        # Build first: only the run has a time limit.
        built = subprocess.run([*cmd, "--no-run"], stdout=subprocess.DEVNULL).returncode == 0
        # A session of its own, so that a test that hangs can be stopped together with Cargo.
        with subprocess.Popen(
            cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, start_new_session=True
        ) as cargo:
            try:
                output, _ = cargo.communicate(timeout=TEST_SECONDS)
                ended = True
            except BaseException as stopped:
                if hasattr(os, "killpg"):
                    os.killpg(cargo.pid, signal.SIGKILL)
                else:
                    cargo.kill()
                if not isinstance(stopped, subprocess.TimeoutExpired):
                    raise
                output, _ = cargo.communicate()
                output += f"\nthe tests on the pages did not end within {TEST_SECONDS} s\n"
                ended = False
        for totals in re.finditer(r"(?m)^test result: \S+ (\d+) passed; (\d+) failed;", output):
            passed, failed = passed + int(totals[1]), failed + int(totals[2])
        broken = set(re.findall(r"to rerun pass `--test (\S+)`", output)) & blocks.keys()
        if cargo.returncode != 0:
            print(output, file=sys.stderr)
        for name in sorted(broken):
            print(f"{blocks[name].label}: a test failed", file=sys.stderr)
        # A build failure, a hang, and a failure that names no block are fatal too.
        ran = built and ended and (cargo.returncode == 0 or bool(broken))
    print(f"tests: blocks={len(blocks)} passed={passed} failed={failed}")
    return broken, ran


def unformatted(blocks: dict[str, Block]) -> set[str]:
    """Names of extracted examples that `rustfmt --check --edition 2024` would change."""
    files = {}
    for name in blocks:
        example = Path("examples") / f"{name}.rs"
        files[name] = example if example.exists() else Path("tests") / f"{name}.rs"
    cmd = ["rustfmt", "--check", "--edition", "2024", "--files-with-diff", *map(str, files.values())]
    result = subprocess.run(cmd, capture_output=True, text=True)
    if result.returncode not in (0, 1) or (result.returncode == 1 and not result.stdout.strip()):
        raise RuntimeError(f"rustfmt failed ({result.returncode}):\n{result.stderr}")
    listed = {Path(line.strip()).name for line in result.stdout.splitlines() if line.strip()}
    bad = {name for name, path in files.items() if path.name in listed}
    for name in sorted(bad):
        print(f"{blocks[name].label}: not rustfmt-clean (rustfmt --check --edition 2024)", file=sys.stderr)
    return bad


def main(arguments: list[str]) -> int:
    checked = skipped = passed = 0
    try:
        real = arguments == ["--real"]
        if arguments and not real:
            raise ValueError("usage: check.py [--real]")
        docs = Path("..")
        if real:
            os.chdir("real")
            docs = Path("../..")
        pages = sorted(p for p in docs.glob("*.md") if not (real and p.name in STUB_ONLY))
        blocks = [b for page in pages for b in extract(page.name, page.read_text(encoding="utf-8"))]
        left_out = {id(b) for b in blocks if b.fragment or (real and b.after_v1)}
        targets = {b.target: b for b in blocks if id(b) not in left_out}
        skipped = len(left_out)
        for block in blocks:
            if id(block) in left_out:
                print(f"skipped ({'fragment' if block.fragment else 'after-v1'}): {block.label}", file=sys.stderr)
        checked = len(blocks) - skipped
        if not checked or len(targets) != checked:
            raise ValueError("no standalone examples or duplicate Cargo target names")
        generate(targets.values())
        compiled, success = check(targets)
        # Formatting is part of the gate: a block passes only if it compiles *and* is formatted.
        good = compiled - unformatted(targets)
        if real:
            # Against the real crates a test on a page can run, so it must also pass.
            tests = {
                name: targets[name]
                for name in good
                if not targets[name].program and TEST_ATTRIBUTE.search(targets[name].source)
            }
            failing, ran = run_tests(tests)
            good -= failing
            success = success and ran
        passed = len(good)
        return int(not success or passed != checked)
    except (OSError, RuntimeError, ValueError) as error:
        print(error, file=sys.stderr)
        return 1
    finally:
        print(f"checked={checked} passed={passed} failed={checked-passed} skipped={skipped}")


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
