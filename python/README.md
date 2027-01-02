# Limitful for Python: contributor guide

This directory is a virtual [uv](https://docs.astral.sh/uv/) workspace. It holds
the Python packages of Limitful. The design lives in [../docs](../docs/README.md),
the Python surface in [../docs/python/v1](../docs/python/v1/README.md).

## Layout

```text
python/
  pyproject.toml     workspace members; ruff, mypy, pyright, pytest and coverage settings
  uv.lock            locked versions
  main/              the `limitful` distribution
    pyproject.toml   package metadata and development dependencies
    README.md        the page shown on PyPI; the smoke test runs its examples
    src/limitful/    the package; private modules start with `_`
    tests/           pytest tests
  scripts/smoke.py   the wheel smoke test
```

Another package goes beside `main/` as its own member.

Ruff uses the nearest `pyproject.toml`, so files under `main/` follow the
`[tool.ruff]` tables in `main/pyproject.toml`. Keep them the same as the ones in
`pyproject.toml`.

## Prerequisites

- uv. CI and the release workflow (`.github/workflows/publish.yml`) pin uv
  0.11.2. uv downloads a suitable Python if you have none. Python 3.11 is the
  oldest supported version.
- pyright runs on Node. Its launcher downloads Node if none is on `PATH`. On a
  minimal Linux image that Node also needs `libatomic1`.
- Docker, only for the Redis tests.

## Commands

Run these from the repository root.

Set up the environment first. The other commands expect it.

```sh
uv --directory python sync --all-packages --all-extras
```

CI adds `--locked`, which fails if `uv.lock` is out of date.

Format and lint:

```sh
uv --directory python run ruff format .
uv --directory python run ruff format --check .
uv --directory python run ruff check .
```

Type-check the package, its tests and `scripts/`:

```sh
uv --directory python run mypy
uv --directory python run pyright
```

Test, without and with coverage. The coverage run fails under 80%:

```sh
uv --directory python run pytest
uv --directory python run pytest --cov
```

One file:

```sh
uv --directory python run pytest main/tests/test_scripts_smoke.py
```

To use another Python version, sync with it: add `--python 3.14` to the `sync`
command.

`make setup-python`, `test-python`, `lint-python`, `format-python` and
`build-python` are shortcuts for some of these.

### Redis tests

The business cases run against `limitful.testing.FakeRedisAdapter` and need no
server. Tests marked `redis` run the Lua scripts and `RedisPyAdapter` against a
real one. They are skipped unless `LIMITFUL_TEST_REDIS_URL` is set; when it is
set and the server cannot be reached, they fail.

```sh
docker run --rm --detach --name limitful-redis -p 6379:6379 redis:7
LIMITFUL_TEST_REDIS_URL=redis://localhost:6379/0 uv --directory python run pytest -m redis
docker stop limitful-redis
```

In PowerShell, set the variable on its own line:

```powershell
$env:LIMITFUL_TEST_REDIS_URL = "redis://localhost:6379/0"
uv --directory python run pytest -m redis
```

Use a server of your own: the tests flush its script cache and reset its command
statistics. Each test works under a random key prefix and deletes its keys.

### Build and smoke test

```sh
uv --directory python build --package limitful --out-dir dist
uv --directory python run python scripts/smoke.py
```

The smoke test checks what a user would install. It:

1. builds the sdist and wheel into a temporary directory;
2. checks their files and the wheel metadata, including that the package has no
   required runtime dependency;
3. installs the wheel into a new virtual environment outside the source tree;
4. imports it and checks `__version__` and `__all__`;
5. runs every `python` block of `main/README.md` as its own script.

The environment holds only the wheel, so an example can import only the standard
library and `limitful`. Put `<!-- smoke: skip -->` on the line directly before a
block that must not run.

So that no example goes untested by accident, the script fails on:

- a fence that starts on a list-marker or quote line, in any language. A fence
  indented under a list item, on its own line, is fine;
- a block marked `py`, `Python`, `python3`, `python,...` or `{.python}`. Write
  `python`;
- a `python` fence inside another block that it could have closed, and an
  unclosed fence.

| Option | Effect |
| --- | --- |
| `--dist <dir>` | test the sdist and wheel already in `<dir>` (relative to `python/` with the command above) |
| `--python 3.11` | interpreter of the new environment |
| `--timeout <seconds>` | time limit per example (default 30) |
| `--allow-no-examples` | do not fail when the README has no block to run |
| `--keep` | keep the temporary directory |
| `--uv <path>` | uv executable to use |

### Documentation examples

```sh
docs/python/v1/_dx-harness/check.sh
```

This type-checks and lints every `python` block in `docs/python/v1`. It needs a
POSIX system (Linux, macOS or WSL). See
[its README](../docs/python/v1/_dx-harness/README.md).

## Rules

- Write the failing test first. Test behavior is defined in
  [docs/testing.md](../docs/testing.md).
- Put the case ID in a comment above the test, for example `# RC-001: ...`.
  Tests of Python-only details carry no ID.
- Do not implement a matrix row marked `Blocked`. Decide it in
  [docs/decisions.md](../docs/decisions.md) first.
- No real sleeps and no wall clock in tests. Inject a clock and advance it by
  hand. Hold jobs with `asyncio.Event`.
- Warnings are errors in tests.
- The code passes `mypy --strict` and pyright. A `# type: ignore` needs an error
  code and a reason.
- The core package has no runtime dependencies.
- Use LF line endings, UTF-8 and a final newline. CI runs on Linux, macOS and
  Windows.

## CI and releases

`.github/workflows/ci-python.yml` runs on changes under `python/`,
`docs/python/` or the workflow itself. Its `ci-python` job succeeds only if every
other job did. It publishes nothing. Releases are described in
[docs/releasing.md](../docs/releasing.md).
