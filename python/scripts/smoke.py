"""Smoke-test the built `limitful` wheel the way a user would receive it.

Builds (or reuses) the sdist and wheel, inspects both, installs the wheel into a
fresh virtual environment outside the source tree, imports it there and runs
every ```python example of the package README. Standard library only.

    uv --directory python run python scripts/smoke.py
    python python/scripts/smoke.py --dist python/dist
"""

from __future__ import annotations

import argparse
import json
import os
import re
import shutil
import subprocess
import sys
import tarfile
import tempfile
import zipfile
import zlib
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from email.parser import HeaderParser
from pathlib import Path

WORKSPACE = Path(__file__).resolve().parents[1]
README = WORKSPACE / "main" / "README.md"
SKIP_MARKER = "<!-- smoke: skip -->"
DEFAULT_TIMEOUT = 30.0

_FENCE = re.compile(r"^([ \t]*)(`{3,}|~{3,})(.*)$")
_MARKED_FENCE = re.compile(r"^[ \t]*(?:(?:>|[-*+]|\d{1,9}[.)])[ \t]*)+(`{3,}|~{3,})(.*)$")
_LOOKS_LIKE_PYTHON = re.compile(r"\{?\.?(?:py|py3|python|python3)(?![\w-])", re.IGNORECASE)
_EXTRA = re.compile(r"""\bextra\s*==\s*['"][^'"]+['"]""")

# Runs inside the fresh environment and reports what an installed user sees.
_PROBE = """\
import json
import sysconfig

import limitful

names = getattr(limitful, "__all__", None)
print(json.dumps({
    "file": limitful.__file__,
    "purelib": sysconfig.get_path("purelib"),
    "version": getattr(limitful, "__version__", None),
    "names": None if names is None else list(names),
    "unresolved": [name for name in names or [] if not hasattr(limitful, name)],
}))
"""


class SmokeError(Exception):
    """A smoke check failed; the message says what and where."""


@dataclass(frozen=True)
class Example:
    """One python block of the README; `line` is the line of its opening fence."""

    line: int
    code: str
    skipped: bool


@dataclass(frozen=True)
class Metadata:
    """The wheel METADATA fields the smoke test checks."""

    version: str
    requires_python: str | None
    requires_dist: tuple[str, ...]
    classifiers: tuple[str, ...]


def _is_inline_code(fence: str, info: str) -> bool:
    # A backtick fence cannot have a backtick after it: that is an inline span.
    return fence[0] == "`" and "`" in info


def extract_examples(markdown: str) -> list[Example]:
    """Return every ```python block; refuse any that could be skipped without notice."""
    lines = markdown.splitlines()
    # Refused rather than parsed: list and quote nesting changes where a block ends.
    for number, line in enumerate(lines, 1):
        marked = _MARKED_FENCE.match(line)
        if marked and not _is_inline_code(marked[1], marked[2]):
            raise SmokeError(
                f"README line {number}: a code fence on a list or quote line is not run; "
                "start the fence on its own line, without `>` or a list marker"
            )
    examples: list[Example] = []
    index = 0
    while index < len(lines):
        opening = _FENCE.match(lines[index])
        if opening is None or _is_inline_code(opening[2], opening[3]):
            index += 1
            continue
        indent, fence, info = len(opening[1]), opening[2], opening[3].strip()
        is_python = info.split()[:1] == ["python"]
        if not is_python and _LOOKS_LIKE_PYTHON.match(info):
            raise SmokeError(
                f"README line {index + 1}: a block marked {info!r} is not run; write ```python"
            )
        end = _closing_line(lines, index, indent, fence)
        if is_python:
            body = (_dedent(line, indent) for line in lines[index + 1 : end])
            skipped = index > 0 and lines[index - 1].strip() == SKIP_MARKER
            examples.append(Example(index + 1, "".join(f"{line}\n" for line in body), skipped))
        index = end + 1
    return examples


def _closing_line(lines: Sequence[str], opening: int, indent: int, fence: str) -> int:
    closing = re.compile(rf"^[ \t]{{0,{indent + 3}}}{fence[0]}{{{len(fence)},}}[ \t]*$")
    for index in range(opening + 1, len(lines)):
        if closing.match(lines[index]):
            return index
        # A python opener that could have closed this block means a fence is missing,
        # and the python block would vanish inside this one.
        inner = _FENCE.match(lines[index])
        if inner and inner[2].startswith(fence) and _LOOKS_LIKE_PYTHON.match(inner[3].strip()):
            raise SmokeError(
                f"README line {index + 1}: a python fence inside the block opened on line "
                f"{opening + 1}; a closing fence is probably missing"
            )
    raise SmokeError(f"README line {opening + 1}: unclosed code fence")


def _dedent(line: str, width: int) -> str:
    return line[min(width, len(line) - len(line.lstrip(" \t"))) :]


def parse_metadata(text: str) -> Metadata:
    """Read the header fields of a METADATA file, ignoring the description body."""
    message = HeaderParser().parsestr(text)
    return Metadata(
        version=message.get("Version", ""),
        requires_python=message.get("Requires-Python"),
        requires_dist=tuple(message.get_all("Requires-Dist", [])),
        classifiers=tuple(message.get_all("Classifier", [])),
    )


def is_extra_only(requirement: str) -> bool:
    """Tell whether a Requires-Dist value is installed only when an extra is asked for."""
    _, separator, marker = requirement.partition(";")
    # Every `or` branch must name an extra, else that branch installs without one.
    return bool(separator) and all(_EXTRA.search(part) for part in re.split(r"\bor\b", marker))


def metadata_problems(metadata: Metadata) -> list[str]:
    """List how the wheel metadata differs from what a release must declare."""
    problems: list[str] = []
    if "".join((metadata.requires_python or "").split()) != ">=3.11":
        problems.append(f"Requires-Python is {metadata.requires_python!r}, expected '>=3.11'")
    problems.extend(
        f"unconditional Requires-Dist {requirement!r}: the core has no runtime dependencies"
        for requirement in metadata.requires_dist
        if not is_extra_only(requirement)
    )
    if "Typing :: Typed" not in metadata.classifiers:
        problems.append("the classifier 'Typing :: Typed' is missing")
    return problems


def wheel_problems(names: Sequence[str]) -> list[str]:
    """List missing or unwanted files in the wheel."""
    problems = [
        f"the wheel does not contain {required}"
        for required in ("limitful/__init__.py", "limitful/py.typed")
        if required not in names
    ]
    tests = [n for n in names if "tests" in n.split("/") or n.split("/")[-1] == "conftest.py"]
    if tests:
        problems.append(f"the wheel contains tests: {', '.join(tests)}")
    return problems


def sdist_problems(names: Sequence[str]) -> list[str]:
    """List files missing from the root directory of the sdist."""
    rooted = {name.partition("/")[2] for name in names}
    return [
        f"the sdist does not contain {required}"
        for required in ("README.md", "pyproject.toml")
        if required not in rooted
    ]


def select_artifacts(names: Sequence[str]) -> tuple[str, str]:
    """Pick the single wheel and the single sdist of a dist directory."""
    selected: list[str] = []
    for suffix in (".whl", ".tar.gz"):
        found = sorted(n for n in names if n.startswith("limitful-") and n.endswith(suffix))
        if len(found) != 1:
            raise SmokeError(f"expected exactly one limitful-*{suffix} file, found {found}")
        selected.append(found[0])
    return selected[0], selected[1]


def is_inside(path: str, directory: str) -> bool:
    """Tell whether `path` lies below `directory`, comparing resolved paths."""
    child = os.path.normcase(os.path.realpath(path))
    parent = os.path.normcase(os.path.realpath(directory))
    return child.startswith(os.path.join(parent, ""))


def import_problems(report: Mapping[str, object], version: str) -> list[str]:
    """List what is wrong with the package as imported from the fresh environment."""
    problems: list[str] = []
    file, purelib = str(report["file"]), str(report["purelib"])
    if not is_inside(file, purelib):
        problems.append(f"limitful was imported from {file}, not from site-packages ({purelib})")
    if report["version"] is None:
        problems.append("limitful has no __version__")
    elif report["version"] != version:
        problems.append(f"limitful.__version__ is {report['version']!r}, the wheel is {version!r}")
    if report["names"] is None:
        problems.append("limitful has no __all__")
    elif not report["names"]:
        problems.append("limitful.__all__ is empty")
    if report["unresolved"]:
        problems.append(f"names in __all__ that do not resolve: {report['unresolved']}")
    return problems


def example_count_problem(examples: Sequence[Example], *, allow_none: bool) -> str | None:
    """Explain why having nothing to run is a failure, or return None."""
    if allow_none or any(not example.skipped for example in examples):
        return None
    return "the package README has no runnable python examples (see --allow-no-examples)"


def summary(wheel: str, *, run: int, skipped: int) -> str:
    """Format the final line of a successful run."""
    return f"smoke: wheel={wheel} examples={run} skipped={skipped} OK"


def _fail_on(problems: Sequence[str], what: str) -> None:
    if problems:
        raise SmokeError(f"{what}:" + "".join(f"\n  - {problem}" for problem in problems))


def _clean_env() -> dict[str, str]:
    # None of these may point the fresh environment back at the source tree.
    leaks = {"VIRTUAL_ENV", "PYTHONPATH", "PYTHONHOME"}
    return {key: value for key, value in os.environ.items() if key.upper() not in leaks}


def _run(command: Sequence[str], *, cwd: Path) -> None:
    print("+", *command, flush=True)
    code = subprocess.run(command, cwd=cwd, env=_clean_env()).returncode
    if code != 0:
        raise SmokeError(f"command failed with exit code {code}: {' '.join(command)}")


def _find_uv(explicit: str | None) -> str:
    candidate = explicit or os.environ.get("UV") or "uv"
    found = shutil.which(candidate)
    if found is None:
        raise SmokeError(f"uv not found ({candidate!r}); pass --uv <path> or put uv on PATH")
    # Commands run from other directories, so a relative path would break.
    return os.path.abspath(found)


def _read_wheel(wheel: Path) -> tuple[list[str], Metadata]:
    try:
        with zipfile.ZipFile(wheel) as archive:
            names = archive.namelist()
            found = [n for n in names if re.fullmatch(r"[^/]+\.dist-info/METADATA", n)]
            if len(found) != 1:
                raise SmokeError(f"{wheel.name} has no single dist-info/METADATA")
            return names, parse_metadata(archive.read(found[0]).decode("utf-8"))
    except (zipfile.BadZipFile, zlib.error, EOFError, OSError) as error:
        raise SmokeError(f"cannot read the wheel {wheel.name}: {error}") from error


def _read_sdist(sdist: Path) -> list[str]:
    try:
        with tarfile.open(sdist) as tar:
            return tar.getnames()
    except (tarfile.TarError, zlib.error, EOFError, OSError) as error:
        raise SmokeError(f"cannot read the sdist {sdist.name}: {error}") from error


def _inspect(wheel: Path, sdist: Path) -> Metadata:
    names, metadata = _read_wheel(wheel)
    source_names = _read_sdist(sdist)
    _fail_on(
        [*wheel_problems(names), *metadata_problems(metadata), *sdist_problems(source_names)],
        "the built artifacts are wrong",
    )
    return metadata


def _probe(python: Path, work: Path, timeout: float = DEFAULT_TIMEOUT) -> Mapping[str, object]:
    script = work / "probe.py"
    script.write_text(_PROBE, encoding="utf-8")
    try:
        result = subprocess.run(
            [str(python), "-I", "-X", "utf8", str(script)],
            cwd=work,
            env=_clean_env(),
            capture_output=True,
            encoding="utf-8",
            errors="replace",
            timeout=timeout,
        )
    except subprocess.TimeoutExpired as error:
        message = f"importing the installed wheel timed out after {timeout:g} s"
        raise SmokeError(message) from error
    if result.returncode != 0:
        raise SmokeError(f"importing the installed wheel failed:\n{result.stderr}")
    report: dict[str, object] = json.loads(result.stdout.splitlines()[-1])
    return report


def _run_example(python: Path, example: Example, directory: Path, timeout: float) -> str | None:
    directory.mkdir(parents=True)
    (directory / "example.py").write_text(example.code, encoding="utf-8")
    log = directory / "output.log"
    # A file, not a pipe: reading a pipe could outlive the timeout if a child holds it.
    with log.open("wb") as output:
        try:
            code = subprocess.run(
                [str(python), "-I", "-X", "utf8", "example.py"],
                cwd=directory,
                env=_clean_env(),
                stdin=subprocess.DEVNULL,
                stdout=output,
                stderr=subprocess.STDOUT,
                timeout=timeout,
            ).returncode
        except subprocess.TimeoutExpired:
            reason = f"timed out after {timeout:g} s"
        else:
            if code == 0:
                return None
            reason = f"exited with code {code}"
    return f"README line {example.line}: {reason}\n{log.read_text('utf-8', errors='replace')}"


def smoke_test(options: argparse.Namespace, work: Path) -> str:
    """Run every check inside `work` and return the summary line."""
    if is_inside(str(work), str(WORKSPACE.parent)):
        raise SmokeError(f"the temporary directory {work} is inside the source tree")
    uv = _find_uv(options.uv)

    dist: Path = options.dist.resolve() if options.dist else work / "dist"
    if options.dist is None:
        _run([uv, "build", "--package", "limitful", "--out-dir", str(dist)], cwd=WORKSPACE)
    if not dist.is_dir():
        raise SmokeError(f"{dist} is not a directory")
    wheel_name, sdist_name = select_artifacts([path.name for path in dist.iterdir()])
    metadata = _inspect(dist / wheel_name, dist / sdist_name)

    environment = work / "venv"
    python = environment / ("Scripts/python.exe" if os.name == "nt" else "bin/python")
    _run([uv, "venv", str(environment), "--python", options.python], cwd=work)
    # --no-index: installing must not need anything but the wheel itself.
    install = [uv, "pip", "install", "--no-index", "--python", str(python), str(dist / wheel_name)]
    _run(install, cwd=work)
    _fail_on(
        import_problems(_probe(python, work), metadata.version),
        "the installed package is wrong",
    )

    examples = extract_examples(README.read_text(encoding="utf-8-sig"))
    problem = example_count_problem(examples, allow_none=options.allow_no_examples)
    if problem:
        raise SmokeError(problem)
    runnable = [example for example in examples if not example.skipped]
    failures = [
        failure
        for example in runnable
        if (
            failure := _run_example(
                python, example, work / "examples" / f"line-{example.line}", options.timeout
            )
        )
    ]
    _fail_on(failures, f"{len(failures)} of {len(runnable)} README examples failed")
    return summary(wheel_name, run=len(runnable), skipped=len(examples) - len(runnable))


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Smoke-test the built limitful wheel.")
    parser.add_argument("--uv", help="uv executable (default: the UV variable, then PATH)")
    parser.add_argument("--dist", type=Path, help="reuse the sdist and wheel in this directory")
    parser.add_argument(
        "--python",
        default=sys.executable,
        help="interpreter of the fresh environment, e.g. 3.11 (default: the one running this)",
    )
    parser.add_argument(
        "--timeout",
        type=float,
        default=DEFAULT_TIMEOUT,
        help=f"seconds allowed per README example (default: {DEFAULT_TIMEOUT:g})",
    )
    parser.add_argument("--keep", action="store_true", help="keep the temporary directory")
    parser.add_argument(
        "--allow-no-examples",
        action="store_true",
        help="do not fail when the package README has no runnable python block",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    """Run the smoke test; return 0 on success and 1 on a failed check."""
    options = _parser().parse_args(argv)
    work = Path(tempfile.mkdtemp(prefix="limitful-smoke-")).resolve()
    try:
        line = smoke_test(options, work)
    except SmokeError as error:
        print(f"smoke: FAIL: {error}", file=sys.stderr, flush=True)
        return 1
    finally:
        if options.keep:
            print(f"smoke: kept {work}", flush=True)
        else:
            shutil.rmtree(work, ignore_errors=True)
            # A process an example started and left running can still hold files.
            if work.exists():
                print(f"smoke: warning: could not remove {work}", file=sys.stderr, flush=True)
    print(line, flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
