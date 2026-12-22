"""Extract standalone Rust examples. Count Cargo artifacts, not absence of errors."""
from dataclasses import dataclass
import json
from pathlib import Path
import re
import subprocess
import sys
from typing import Iterable, Iterator


@dataclass(frozen=True)
class Block:
    page: str
    line: int
    heading: str
    source: str
    fragment: bool

    @property
    def target(self) -> str:
        slug = re.sub("[^a-z0-9_]", "_", self.page.lower().removesuffix(".md"))
        return f"dx_{slug}_{self.line}"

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
            continue
        fence = opening[1]
        closing = re.compile(r"^ {0,3}" + fence[0] + "{%d,}" % len(fence) + r"\s*$")
        while i < len(lines) and not closing.match(lines[i]):
            i += 1
        if re.match(r"rust(?:,|\s|$)", opening[2].strip()):
            if i == len(lines):
                raise ValueError(f"{page}:{start+1}: unclosed Rust fence")
            skip = start > 0 and lines[start-1].strip() == "<!-- dx: fragment -->"
            yield Block(page, start+1, " / ".join(headings.values()),
                        "".join(lines[start+1:i]), skip)
        i += 1


def generate(blocks: Iterable[Block]) -> None:
    paths = set()
    for block in blocks:
        # main gets normal binary checking; other snippets get --test, so
        # #[test], #[tokio::test] and cfg(test) bodies cannot disappear.
        binary = re.search(r"(?m)^(?:pub )?(?:async )?fn main\s*\(", block.source)
        path = Path("examples" if binary else "tests") / f"{block.target}.rs"
        path.parent.mkdir(exist_ok=True)
        if not path.exists() or path.read_text() != block.source:
            path.write_text(block.source)
        paths.add(path)
    for directory in ("examples", "tests"):
        for stale in Path(directory).glob("dx_*.rs"):
            if stale not in paths:
                stale.unlink()


def check(blocks: dict[str, Block]) -> tuple[set[str], bool]:
    passed: set[str] = set()
    failed: set[str] = set()
    cmd = ["cargo", "check", "--quiet", "--all-targets", "--keep-going", "--message-format=json"]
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


def main() -> int:
    checked = skipped = passed = 0
    try:
        pages = sorted(Path("..").glob("*.md"))
        blocks = [b for page in pages for b in extract(page.name, page.read_text())]
        targets = {b.target: b for b in blocks if not b.fragment}
        skipped = sum(b.fragment for b in blocks)
        checked = len(blocks) - skipped
        if not checked or len(targets) != checked:
            raise ValueError("no standalone examples or duplicate Cargo target names")
        generate(targets.values())
        compiled, success = check(targets)
        # Formatting is part of the gate: a block passes only if it compiles *and* is formatted.
        passed = len(compiled - unformatted(targets))
        return int(not success or passed != checked)
    except (OSError, RuntimeError, ValueError) as error:
        print(error, file=sys.stderr)
        return 1
    finally:
        print(f"checked={checked} passed={passed} failed={checked-passed} skipped={skipped}")


if __name__ == "__main__":
    sys.exit(main())
