"""Unit tests for the pure parts of the wheel smoke test (python/scripts/smoke.py)."""

import importlib.util
import io
import sys
import tarfile
import tempfile
import zipfile
from pathlib import Path
from types import ModuleType

import pytest

SCRIPT = Path(__file__).resolve().parents[2] / "scripts" / "smoke.py"


def _load() -> ModuleType:
    spec = importlib.util.spec_from_file_location("limitful_smoke_script", SCRIPT)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    # dataclasses look their module up in sys.modules while the class is built.
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


smoke = _load()


def _markdown(*lines: str) -> str:
    return "\n".join(lines) + "\n"


def test_extracts_python_blocks_with_their_opening_line() -> None:
    text = _markdown("# T", "", "```python", "x = 1", "", "y = 2", "```", "after")

    (example,) = smoke.extract_examples(text)

    assert (example.line, example.code, example.skipped) == (3, "x = 1\n\ny = 2\n", False)


def test_ignores_other_languages_and_bare_fences() -> None:
    text = _markdown("```sh", "ls", "```", "```", "plain", "```", "```pythonic", "no", "```")

    assert smoke.extract_examples(text) == []


def test_accepts_tilde_fences_and_words_after_the_language() -> None:
    text = _markdown("~~~python title", "a = 1", "~~~", "```python", "b = 2", "```")

    assert [e.code for e in smoke.extract_examples(text)] == ["a = 1\n", "b = 2\n"]


def test_a_python_fence_shown_inside_a_longer_fence_is_not_an_example() -> None:
    text = _markdown("````markdown", "```python", "not_real()", "```", "````")

    assert smoke.extract_examples(text) == []


def test_a_shorter_or_different_fence_does_not_close_a_block() -> None:
    text = _markdown("````python", "s = '''", "```", "~~~~", "'''", "````")

    (example,) = smoke.extract_examples(text)

    assert example.code == "s = '''\n```\n~~~~\n'''\n"


def test_an_indented_block_is_dedented_by_the_fence_indentation() -> None:
    text = _markdown("1. item", "", "    ```python", "    if True:", "        pass", "    ```")

    (example,) = smoke.extract_examples(text)

    assert example.code == "if True:\n    pass\n"


def test_skip_marker_directly_before_a_block_skips_it() -> None:
    text = _markdown("<!-- smoke: skip -->", "```python", "boom()", "```", "```python", "ok", "```")

    assert [e.skipped for e in smoke.extract_examples(text)] == [True, False]


def test_skip_marker_separated_from_the_block_does_not_apply() -> None:
    text = _markdown("<!-- smoke: skip -->", "", "```python", "x = 1", "```")

    (example,) = smoke.extract_examples(text)

    assert not example.skipped


def test_backticks_followed_by_text_with_backticks_are_inline_code_not_a_fence() -> None:
    text = _markdown("``` inline ``` code", "```python", "x = 1", "```")

    assert [e.line for e in smoke.extract_examples(text)] == [2]


def test_an_unclosed_fence_is_an_error() -> None:
    with pytest.raises(smoke.SmokeError, match="README line 2"):
        smoke.extract_examples(_markdown("text", "```python", "x = 1"))


@pytest.mark.parametrize(
    "line",
    [
        "- ```python",
        "* ```python",
        "+ ```python",
        "1. ```python",
        "2) ```python",
        "> ```python",
        "  > ~~~sh",
        "> - ```python",
        "- - ```python",
    ],
)
def test_a_fence_on_a_list_or_quote_line_is_refused(line: str) -> None:
    with pytest.raises(smoke.SmokeError, match="README line 3"):
        smoke.extract_examples(_markdown("# T", "", line, "x = 1", "```"))


def test_a_list_fence_cannot_swallow_the_block_after_it() -> None:
    text = _markdown("- ```python", "  x", "  ```", "", "```python", "y", "```")

    with pytest.raises(smoke.SmokeError, match="README line 1"):
        smoke.extract_examples(text)


def test_inline_code_on_a_list_line_is_not_a_fence() -> None:
    assert smoke.extract_examples(_markdown("- ```x = 1``` is inline code")) == []


@pytest.mark.parametrize(
    "info",
    ["py", "PY", "py3", "Python", "python3", "python,ignore", "{.python}", "{python}"],
)
def test_a_python_language_spelled_another_way_is_refused(info: str) -> None:
    with pytest.raises(smoke.SmokeError, match="README line 2"):
        smoke.extract_examples(_markdown("text", f"```{info}", "x = 1", "```"))


@pytest.mark.parametrize("info", ["pycon", "pytest", "toml", "python-repl"])
def test_languages_that_only_start_like_python_are_left_alone(info: str) -> None:
    assert smoke.extract_examples(_markdown(f"```{info}", "x", "```")) == []


@pytest.mark.parametrize(
    "opening",
    [["```sh", "ls"], ["```", "text"], ["    ```", ""]],
)
def test_a_python_fence_swallowed_by_an_unclosed_block_is_refused(opening: list[str]) -> None:
    text = _markdown(*opening, "```python", "x()", "```")

    with pytest.raises(smoke.SmokeError, match="README line 3"):
        smoke.extract_examples(text)


def test_windows_line_endings_are_read_like_unix_ones() -> None:
    (example,) = smoke.extract_examples("a\r\n```python\r\nx = 1\r\n```\r\n")

    assert (example.line, example.code) == (2, "x = 1\n")
    with pytest.raises(smoke.SmokeError, match="README line 2"):
        smoke.extract_examples("a\r\n```py\r\nx = 1\r\n```\r\n")


METADATA = _markdown(
    "Metadata-Version: 2.4",
    "Name: limitful",
    "Version: 1.2.3",
    "Classifier: Framework :: AsyncIO",
    "Classifier: Typing :: Typed",
    "Requires-Dist: redis>=5.0 ; extra == 'redis'",
    "Requires-Python: >=3.11",
    "Provides-Extra: redis",
    "Description-Content-Type: text/markdown",
    "",
    "# limitful",
    "Requires-Dist: this-is-readme-text",
)


def test_parses_metadata_headers_and_ignores_the_description() -> None:
    metadata = smoke.parse_metadata(METADATA)

    assert metadata.version == "1.2.3"
    assert metadata.requires_python == ">=3.11"
    assert metadata.requires_dist == ("redis>=5.0 ; extra == 'redis'",)
    assert "Typing :: Typed" in metadata.classifiers
    assert smoke.metadata_problems(metadata) == []


@pytest.mark.parametrize(
    ("old", "new", "expected"),
    [
        ("Requires-Python: >=3.11\n", "", "Requires-Python"),
        ("Requires-Python: >=3.11", "Requires-Python: >=3.10", "Requires-Python"),
        ("redis>=5.0 ; extra == 'redis'", "redis>=5.0", "unconditional"),
        ("extra == 'redis'", "python_version < '3.12'", "unconditional"),
        (
            "extra == 'redis'",
            "extra == 'redis' or python_version < '3.12'",
            "unconditional",
        ),
        ("Classifier: Typing :: Typed\n", "", "Typing :: Typed"),
    ],
)
def test_metadata_problems_name_what_is_wrong(old: str, new: str, expected: str) -> None:
    metadata = smoke.parse_metadata(METADATA.replace(old, new))

    (problem,) = smoke.metadata_problems(metadata)

    assert expected in problem


@pytest.mark.parametrize(
    "requirement",
    [
        'redis; extra == "redis"',
        "redis>=5 ; python_version >= '3.11' and extra == 'redis'",
        "redis ; extra == 'redis' or extra == 'all'",
    ],
)
def test_requirements_that_need_an_extra_are_allowed(requirement: str) -> None:
    assert smoke.is_extra_only(requirement)


@pytest.mark.parametrize("requirement", ["redis", "redis ; extra != 'redis'"])
def test_requirements_installed_without_an_extra_are_not_allowed(requirement: str) -> None:
    assert not smoke.is_extra_only(requirement)


WHEEL = [
    "limitful/__init__.py",
    "limitful/py.typed",
    "limitful/testing.py",
    "limitful-1.2.3.dist-info/METADATA",
]


def test_a_complete_wheel_has_no_problems() -> None:
    assert smoke.wheel_problems(WHEEL) == []


@pytest.mark.parametrize("missing", ["limitful/__init__.py", "limitful/py.typed"])
def test_a_wheel_must_ship_the_package_and_the_typing_marker(missing: str) -> None:
    (problem,) = smoke.wheel_problems([name for name in WHEEL if name != missing])

    assert missing in problem


@pytest.mark.parametrize("extra", ["tests/test_rate.py", "limitful/tests/__init__.py"])
def test_a_wheel_must_not_ship_tests(extra: str) -> None:
    (problem,) = smoke.wheel_problems([*WHEEL, extra])

    assert extra in problem


def test_an_sdist_needs_the_readme_and_pyproject_at_its_root() -> None:
    root = "limitful-1.2.3"

    assert smoke.sdist_problems([f"{root}/README.md", f"{root}/pyproject.toml"]) == []

    problems = smoke.sdist_problems([f"{root}/docs/README.md", f"{root}/src/limitful/__init__.py"])

    assert len(problems) == 2
    assert "README.md" in problems[0]
    assert "pyproject.toml" in problems[1]


def test_selects_the_one_wheel_and_the_one_sdist() -> None:
    names = [".gitignore", "limitful-1.2.3.tar.gz", "limitful-1.2.3-py3-none-any.whl"]

    assert smoke.select_artifacts(names) == (
        "limitful-1.2.3-py3-none-any.whl",
        "limitful-1.2.3.tar.gz",
    )


@pytest.mark.parametrize(
    "names",
    [
        [],
        ["limitful-1.2.3-py3-none-any.whl"],
        ["limitful-1.2.3.tar.gz"],
        ["limitful-1.0-py3-none-any.whl", "limitful-2.0-py3-none-any.whl", "limitful-2.0.tar.gz"],
    ],
)
def test_missing_or_ambiguous_artifacts_are_an_error(names: list[str]) -> None:
    with pytest.raises(smoke.SmokeError, match="exactly one"):
        smoke.select_artifacts(names)


SITE = str(Path("env") / "site-packages")


def _report(**changes: object) -> dict[str, object]:
    report: dict[str, object] = {
        "file": str(Path(SITE) / "limitful" / "__init__.py"),
        "purelib": SITE,
        "version": "1.2.3",
        "names": ["RateController"],
        "unresolved": [],
    }
    return report | changes


def test_a_good_import_report_has_no_problems() -> None:
    assert smoke.import_problems(_report(), "1.2.3") == []


@pytest.mark.parametrize(
    ("changes", "expected"),
    [
        ({"file": str(Path("src") / "limitful" / "__init__.py")}, "site-packages"),
        ({"version": None}, "no __version__"),
        ({"version": "9.9.9"}, "9.9.9"),
        ({"names": None}, "no __all__"),
        ({"names": []}, "__all__ is empty"),
        ({"unresolved": ["Ghost"]}, "Ghost"),
    ],
)
def test_import_problems_name_what_is_wrong(changes: dict[str, object], expected: str) -> None:
    (problem,) = smoke.import_problems(_report(**changes), "1.2.3")

    assert expected in problem


def test_a_sibling_directory_with_a_shared_prefix_is_not_inside() -> None:
    assert smoke.is_inside(str(Path("a") / "b" / "c"), str(Path("a") / "b"))
    assert not smoke.is_inside(str(Path("a") / "bc"), str(Path("a") / "b"))


def test_a_readme_without_runnable_examples_fails_unless_allowed() -> None:
    skipped = smoke.extract_examples(_markdown("<!-- smoke: skip -->", "```python", "x", "```"))

    assert "no runnable" in str(smoke.example_count_problem(skipped, allow_none=False))
    assert smoke.example_count_problem(skipped, allow_none=True) is None
    assert smoke.example_count_problem([], allow_none=False) is not None


def test_summary_line() -> None:
    line = smoke.summary("limitful-1.2.3-py3-none-any.whl", run=2, skipped=1)

    assert line == "smoke: wheel=limitful-1.2.3-py3-none-any.whl examples=2 skipped=1 OK"


def _example(code: str) -> object:
    return smoke.Example(7, code, False)


def _run_example(tmp_path: Path, code: str, timeout: float) -> str | None:
    result: str | None = smoke._run_example(
        Path(sys.executable), _example(code), tmp_path / "example", timeout
    )
    return result


def test_a_passing_example_reports_nothing(tmp_path: Path) -> None:
    assert _run_example(tmp_path, "print('ok')\n", smoke.DEFAULT_TIMEOUT) is None


def test_a_failing_example_reports_its_line_exit_code_and_output(tmp_path: Path) -> None:
    failure = _run_example(tmp_path, "print('seen')\nraise SystemExit(3)\n", smoke.DEFAULT_TIMEOUT)

    assert failure is not None
    assert failure.startswith("README line 7: exited with code 3\n")
    assert "seen" in failure


# The timeout itself is the behavior, so a real child process has to outlive it.
def test_a_hanging_example_is_stopped_and_reported(tmp_path: Path) -> None:
    failure = _run_example(tmp_path, "import time\ntime.sleep(30)\n", 0.5)

    assert failure is not None
    assert failure.startswith("README line 7: timed out after 0.5 s")


def test_a_hanging_import_is_a_smoke_error(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(smoke, "_PROBE", "import time\ntime.sleep(30)\n")

    with pytest.raises(smoke.SmokeError, match="timed out after 0.5 s"):
        smoke._probe(Path(sys.executable), tmp_path, 0.5)


def _write_wheel(dist: Path) -> None:
    with zipfile.ZipFile(dist / "limitful-1.2.3-py3-none-any.whl", "w") as archive:
        archive.writestr("limitful/__init__.py", "")
        archive.writestr("limitful/py.typed", "")
        archive.writestr("limitful-1.2.3.dist-info/METADATA", METADATA)


def _write_sdist(dist: Path) -> None:
    with tarfile.open(dist / "limitful-1.2.3.tar.gz", "w:gz") as tar:
        for name in ("limitful-1.2.3/README.md", "limitful-1.2.3/pyproject.toml"):
            tar.addfile(tarfile.TarInfo(name), io.BytesIO())


@pytest.fixture
def work_root(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """Make `main` create its temporary directory where the test can see it."""
    root = tmp_path / "work"
    root.mkdir()
    monkeypatch.setattr(tempfile, "tempdir", str(root))
    return root


@pytest.fixture
def dist(tmp_path: Path) -> Path:
    directory = tmp_path / "dist"
    directory.mkdir()
    return directory


def _main(dist: Path, *options: str) -> int:
    # `--dist` skips the build, so a uv that only has to exist is enough.
    code: int = smoke.main(["--uv", sys.executable, "--dist", str(dist), *options])
    return code


@pytest.mark.parametrize(
    ("broken", "expected"),
    [
        ("missing directory", "is not a directory"),
        ("empty directory", "exactly one"),
        ("corrupt wheel", "cannot read the wheel"),
        ("corrupt sdist", "cannot read the sdist"),
    ],
)
def test_main_fails_with_a_message_and_removes_its_directory(
    broken: str,
    expected: str,
    dist: Path,
    work_root: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    if broken == "corrupt wheel":
        (dist / "limitful-1.2.3-py3-none-any.whl").write_bytes(b"not a zip file")
        _write_sdist(dist)
    if broken == "corrupt sdist":
        _write_wheel(dist)
        (dist / "limitful-1.2.3.tar.gz").write_bytes(b"not a tar file")
    target = dist / "nowhere" if broken == "missing directory" else dist

    assert _main(target) == 1

    error = capsys.readouterr().err
    assert error.startswith("smoke: FAIL: ")
    assert expected in error
    assert list(work_root.iterdir()) == []


def test_main_fails_when_uv_cannot_be_found(
    tmp_path: Path, work_root: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert smoke.main(["--uv", str(tmp_path / "no-uv")]) == 1

    assert "uv not found" in capsys.readouterr().err
    assert list(work_root.iterdir()) == []


def test_keep_leaves_the_temporary_directory_and_names_it(
    dist: Path, work_root: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert _main(dist, "--keep") == 1

    (kept,) = work_root.iterdir()
    assert f"smoke: kept {kept.resolve()}" in capsys.readouterr().out


def test_a_directory_that_cannot_be_removed_is_reported(
    dist: Path,
    work_root: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.setattr(smoke.shutil, "rmtree", lambda *args, **kwargs: None)

    assert _main(dist) == 1

    assert "could not remove" in capsys.readouterr().err


def _fake_installation(monkeypatch: pytest.MonkeyPatch, tmp_path: Path, readme: str) -> None:
    """Stand in for uv and the fresh environment, which need a real build."""
    report = _report(
        file=str(tmp_path / "site-packages" / "limitful" / "__init__.py"),
        purelib=str(tmp_path / "site-packages"),
    )
    (tmp_path / "README.md").write_text(readme, encoding="utf-8")
    monkeypatch.setattr(smoke, "README", tmp_path / "README.md")
    monkeypatch.setattr(smoke, "_run", lambda *args, **kwargs: None)
    monkeypatch.setattr(smoke, "_probe", lambda *args, **kwargs: report)


@pytest.mark.usefixtures("work_root")
def test_main_refuses_a_readme_it_cannot_read_completely(
    tmp_path: Path,
    dist: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    _write_wheel(dist)
    _write_sdist(dist)
    _fake_installation(monkeypatch, tmp_path, "- ```python\n  x\n  ```\n")

    assert _main(dist, "--allow-no-examples") == 1

    assert "smoke: FAIL: README line 1" in capsys.readouterr().err


@pytest.mark.usefixtures("work_root")
def test_main_succeeds_with_the_summary_as_its_last_line(
    tmp_path: Path,
    dist: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    _write_wheel(dist)
    _write_sdist(dist)
    _fake_installation(monkeypatch, tmp_path, "# nothing to run\n")

    assert _main(dist, "--allow-no-examples") == 0

    assert capsys.readouterr().out.splitlines()[-1] == (
        "smoke: wheel=limitful-1.2.3-py3-none-any.whl examples=0 skipped=0 OK"
    )
