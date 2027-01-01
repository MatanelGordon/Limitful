"""Unit tests for the pure parts of the wheel smoke test (python/scripts/smoke.py)."""

import importlib.util
import sys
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
    with pytest.raises(ValueError, match="line 2"):
        smoke.extract_examples(_markdown("text", "```python", "x = 1"))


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
