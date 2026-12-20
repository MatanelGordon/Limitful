"""Check Markdown examples as standalone modules. Never import or execute them."""

import compileall
import json
import re
import subprocess
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path

ROOT = Path(__file__).resolve().parent
EXAMPLES = ROOT / "build" / "examples"
# Lines marked this way must fail strict Pyright: the docs say they cannot be written.
NEGATIVE = ROOT / "negative" / "controls.py"
EXPECT_ERROR = "# expect-error"
# The repository's own ruff rules (python/main/pyproject.toml). `limitful` is
# first-party there; say so explicitly so isort grouping never depends on cwd.
RUFF_CONFIG = ROOT.parents[3] / "python" / "main" / "pyproject.toml"
RUFF_ARGS = ["--config", str(RUFF_CONFIG), "--config", "lint.isort.known-first-party = ['limitful']"]
FENCE = re.compile(r"^ {0,3}(`{3,}|~{3,})(.*)$")
HEADING = re.compile(r"^(#{1,6})\s+(.+)$")


@dataclass(frozen=True, slots=True)
class Block:
    page: Path
    heading: str
    line: int  # opening fence, one-based
    body: str
    fragment: bool

    @property
    def path(self) -> Path:
        return EXAMPLES / f"{self.page.stem.replace('-', '_')}_{self.line:04d}.py"


def blocks(page: Path) -> Iterator[Block]:
    lines = page.read_text(encoding="utf-8").splitlines(keepends=True)
    headings: dict[int, str] = {}
    numbered = enumerate(lines, 1)
    for number, line in numbered:
        if title := HEADING.match(line):
            depth = len(title[1])
            headings = {n: text for n, text in headings.items() if n < depth}
            headings[depth] = title[2]
        if not (opening := FENCE.match(line)):
            continue
        fence, info = opening.groups()
        closing = re.compile(r"^ {0,3}" + fence[0] + "{" + str(len(fence)) + r",}\s*$")
        for end, candidate in numbered:
            if closing.fullmatch(candidate):
                break
        else:
            raise ValueError(f"{page.name}:{number}: unclosed fence")
        if info.split()[:1] == ["python"]:
            yield Block(
                page, " / ".join(headings.values()), number, "".join(lines[number:end - 1]),
                number > 1 and lines[number - 2].strip() == "<!-- dx: fragment -->",
            )


def main() -> int:
    EXAMPLES.mkdir(parents=True, exist_ok=True)
    for stale in EXAMPLES.glob("*.py"):
        stale.unlink()
    units: dict[Path, Block] = {}
    skipped = 0
    for page in sorted(ROOT.parent.glob("*.md")):
        for block in blocks(page):
            if block.fragment:
                skipped += 1
                print(f"skip {page.name}:{block.line} § {block.heading}")
                continue
            if block.path in units:
                raise ValueError(f"duplicate example path: {block.path}")
            block.path.write_text(block.body, encoding="utf-8")
            units[block.path] = block

    support = [ROOT / "check.py"]
    support.extend(p for folder in ("limitful", "newcomer") for p in (ROOT / folder).rglob("*.py"))
    failed = {p for p in [*units, *support] if not compileall.compile_file(p, force=True, quiet=1)}
    for path in sorted(failed):
        if path in units:
            block = units[path]
            print(f"{block.page.name}:{block.line} § {block.heading}: CPython compilation failed")

    ruff_failed = ruff(units)
    failed |= ruff_failed

    result = subprocess.run(
        [ROOT / ".venv/bin/pyright", "--project", ROOT, "--outputjson"],
        cwd=ROOT, stdout=subprocess.PIPE, text=True,
    )
    (ROOT / "build/pyright.json").write_text(result.stdout, encoding="utf-8")
    try:
        report = json.loads(result.stdout)
    except json.JSONDecodeError:
        print("Pyright returned no usable report; see build/pyright.json")
        print(f"checked={len(units)} passed=0 failed={len(units)} skipped={skipped}")
        return 1
    analyzed = report["summary"]["filesAnalyzed"]
    incomplete = analyzed < len(units) + len(support) or not units
    if incomplete:
        print(f"Incomplete run: {analyzed} analyzed, expected {len(units)} examples + {len(support)} support files")
    for diagnostic in report["generalDiagnostics"]:
        if diagnostic["severity"] != "error":
            continue
        path = Path(diagnostic["file"]).resolve()
        failed.add(path)
        line = diagnostic.get("range", {}).get("start", {}).get("line", 0) + 1
        if path in units:
            block = units[path]
            location = f"{block.page.name}:{block.line + line} § {block.heading} (fence {block.line})"
        else:
            location = f"{path}:{line}"
        print(f"{location}: {diagnostic['message']} [{diagnostic.get('rule', 'pyright')}]")

    controls_hold = negative()

    count = len(units)
    bad = count if incomplete else len(failed.intersection(units))
    print(f"checked={count} passed={count - bad} failed={bad} skipped={skipped}")
    return int(bool(failed or result.returncode or incomplete or not controls_hold))


def negative() -> bool:
    """Strict Pyright must reject exactly the `# expect-error` lines of the controls file."""
    if not compileall.compile_file(NEGATIVE, force=True, quiet=1):
        print(f"{NEGATIVE.relative_to(ROOT)}: CPython compilation failed")
        return False
    lines = NEGATIVE.read_text(encoding="utf-8").splitlines()
    expected = {
        number for number, line in enumerate(lines, 1) if line.rstrip().endswith(EXPECT_ERROR)
    }
    result = subprocess.run(
        [ROOT / ".venv/bin/pyright", "--project", ROOT, "--outputjson", NEGATIVE],
        cwd=ROOT, stdout=subprocess.PIPE, text=True,
    )
    try:
        report = json.loads(result.stdout)
    except json.JSONDecodeError:
        print("Pyright returned no usable report for the negative controls")
        return False
    errors = [d for d in report["generalDiagnostics"] if d["severity"] == "error"]
    actual = {diagnostic["range"]["start"]["line"] + 1 for diagnostic in errors}
    for line in sorted(expected - actual):
        print(f"negative/controls.py:{line}: accepted, but the docs say it cannot be written")
    for line in sorted(actual - expected):
        message = next(d["message"] for d in errors if d["range"]["start"]["line"] + 1 == line)
        print(f"negative/controls.py:{line}: unexpected error in a control: {message}")
    print(f"negative-controls={len(expected)} rejected={len(expected & actual)} "
          f"accepted={len(expected - actual)} stray={len(actual - expected)}")
    return bool(expected) and expected == actual


def ruff(units: dict[Path, Block]) -> set[Path]:
    """`ruff format --check` and `ruff check` over the extracted examples."""
    if not RUFF_CONFIG.is_file():
        raise FileNotFoundError(f"repository ruff config not found: {RUFF_CONFIG}")
    executable = str(ROOT / ".venv/bin/ruff")
    failed: set[Path] = set()
    formatted = subprocess.run(
        [executable, "format", "--check", *RUFF_ARGS, EXAMPLES],
        cwd=ROOT, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
    )
    for line in formatted.stdout.splitlines():
        if line.startswith("Would reformat: "):
            path = (ROOT / line.removeprefix("Would reformat: ").strip()).resolve()
            failed.add(path)
            block = units[path]
            print(f"{block.page.name}:{block.line} § {block.heading}: not ruff-format clean [ruff format]")
    if formatted.returncode not in (0, 1) or (formatted.returncode == 1 and not failed):
        raise RuntimeError(f"ruff format failed:\n{formatted.stdout}")
    linted = subprocess.run(
        [executable, "check", "--output-format", "json", *RUFF_ARGS, EXAMPLES],
        cwd=ROOT, stdout=subprocess.PIPE, text=True,
    )
    if linted.returncode not in (0, 1):
        raise RuntimeError(f"ruff check failed with exit code {linted.returncode}")
    for diagnostic in json.loads(linted.stdout or "[]"):
        path = Path(diagnostic["filename"]).resolve()
        failed.add(path)
        block = units[path]
        row = diagnostic["location"]["row"]
        print(f"{block.page.name}:{block.line + row} § {block.heading} (fence {block.line}): "
              f"{diagnostic['message']} [ruff {diagnostic['code']}]")
    return failed


if __name__ == "__main__":
    raise SystemExit(main())
