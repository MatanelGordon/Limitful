SHELL := /bin/sh

.DEFAULT_GOAL := help

# ---------------------------------------------------------------------------
# The heavy-command lock: one build, test or other heavy command at a time on
# this machine. Every recipe that takes real resources starts with $(HEAVY).
# See scripts/README.md. LIMITFUL_LOCK=off removes it, for pipelines only.
# ---------------------------------------------------------------------------
PYTHON ?= $(shell for p in python3 python py; do "$$p" -c 'import sys; sys.exit(sys.version_info < (3, 8))' >/dev/null 2>&1 && { echo "$$p"; break; }; done)
NEED_PYTHON = $(or $(PYTHON),$(error Python 3.8 or newer is required to run the heavy-command lock))
LOCK_TOOL = $(NEED_PYTHON) scripts/heavy_lock

ifeq ($(LIMITFUL_LOCK),off)
HEAVY :=
else
HEAVY = $(LOCK_TOOL) run --
endif

LANGUAGES := csharp typescript rust go python
CARGO_MANIFEST := --manifest-path rust/Cargo.toml
ARTIFACTS := .release-artifacts

.PHONY: help doctor setup build test lint format format-check typecheck coverage \
	fuzz bench package docs-check check clean locked lock-status lock-reap \
	lock-reaper-install lock-reaper-uninstall test-lock test-race-go fuzz-go bench-go \
	$(foreach task,setup build test lint format format-check coverage package clean,$(addprefix $(task)-,$(LANGUAGES))) \
	typecheck-typescript typecheck-python \
	docs-check-typescript docs-check-rust docs-check-go docs-check-python

help:
	@echo "Limitful monorepo commands"
	@echo "  make doctor        Check required development tools"
	@echo "  make setup         Restore/install every workspace"
	@echo "  make build         Build every package"
	@echo "  make test          Run every test runner"
	@echo "  make lint          Run every language linter"
	@echo "  make typecheck     Type-check TypeScript and Python"
	@echo "  make coverage      Run the tests with coverage"
	@echo "  make fuzz          Run the Go fuzz targets (FUZZTIME=30s each)"
	@echo "  make bench         Run the Go benchmarks (BENCH=. BENCHTIME=1s)"
	@echo "  make package       Build and check what would be published"
	@echo "  make docs-check    Check the code in the language guides"
	@echo "  make format-check  Verify formatting without changing files"
	@echo "  make format        Format all language workspaces"
	@echo "  make check         Run format-check, lint, build, and test"
	@echo "  make clean         Remove generated build output"
	@echo "Most commands also have a -csharp, -typescript, -rust, -go, or -python form."
	@echo ""
	@echo "Only one of these runs on the machine at a time; the rest wait their turn."
	@echo "  make locked CMD=\"...\"         Run any other heavy command the same way"
	@echo "  make lock-status               Show who holds the lock"
	@echo "  make lock-reap                 Free a lock with no heartbeat for 2 minutes"
	@echo "  make lock-reaper-install       Schedule that every minute (-uninstall removes it)"
	@echo "  make test-lock                 Test the lock itself"

doctor:
	@for command in dotnet npm cargo go uv; do \
		command -v "$$command" >/dev/null 2>&1 || { echo "Missing required tool: $$command"; exit 1; }; \
	done
	@test -n "$(PYTHON)" || { echo "Missing required tool: python 3.8+"; exit 1; }
	@echo "All required development tools are available."

# --- the lock ---------------------------------------------------------------

# $(value CMD) keeps a `$` in the command for the shell that runs it.
locked: export LIMITFUL_CMD := $(value CMD)
locked:
ifeq ($(LIMITFUL_LOCK),off)
	@sh -c "$$LIMITFUL_CMD"
else
	@$(LOCK_TOOL) shell
endif

lock-status:
	@$(LOCK_TOOL) status

lock-reap:
	@$(LOCK_TOOL) reap

lock-reaper-install:
	@$(LOCK_TOOL) install-reaper

lock-reaper-uninstall:
	@$(LOCK_TOOL) uninstall-reaper

test-lock:
	$(HEAVY) $(NEED_PYTHON) scripts/tests/test_heavy_lock.py

# --- setup, build, test -------------------------------------------------------

setup: $(addprefix setup-,$(LANGUAGES))

setup-csharp:
	$(HEAVY) dotnet restore csharp/Limitful.sln

setup-typescript:
	$(HEAVY) npm --prefix typescript ci

setup-rust:
	$(HEAVY) cargo fetch $(CARGO_MANIFEST)

setup-go:
	$(HEAVY) sh scripts/go.sh download

setup-python:
	$(HEAVY) uv --directory python sync --all-packages --all-extras

build: $(addprefix build-,$(LANGUAGES))

build-csharp:
	$(HEAVY) dotnet build csharp/Limitful.sln --configuration Release

build-typescript:
	$(HEAVY) npm --prefix typescript run build

build-rust:
	$(HEAVY) cargo build $(CARGO_MANIFEST) --workspace --all-features

build-go:
	$(HEAVY) sh scripts/go.sh build

build-python:
	$(HEAVY) uv --directory python build --package limitful --out-dir dist

test: $(addprefix test-,$(LANGUAGES))

test-csharp:
	$(HEAVY) dotnet test csharp/Limitful.sln --configuration Release

test-typescript:
	$(HEAVY) npm --prefix typescript run test

test-rust:
	$(HEAVY) cargo test $(CARGO_MANIFEST) --workspace --all-features

test-go:
	$(HEAVY) sh scripts/go.sh test

# Needs a C compiler.
test-race-go:
	$(HEAVY) sh scripts/go.sh race

test-python:
	$(HEAVY) uv --directory python run pytest main/tests

# --- lint, types, format ------------------------------------------------------

lint: $(addprefix lint-,$(LANGUAGES))

lint-csharp:
	$(HEAVY) dotnet format csharp/Limitful.sln --verify-no-changes --verbosity minimal

lint-typescript:
	$(HEAVY) npm --prefix typescript run lint

lint-rust:
	$(HEAVY) cargo clippy $(CARGO_MANIFEST) --workspace --all-targets --all-features -- -D warnings

lint-go:
	$(HEAVY) sh scripts/go.sh lint

lint-python:
	$(HEAVY) uv --directory python run ruff check .

typecheck: typecheck-typescript typecheck-python

typecheck-typescript:
	$(HEAVY) npm --prefix typescript run typecheck

typecheck-python:
	$(HEAVY) sh -c 'cd python && uv run mypy && uv run pyright'

format: $(addprefix format-,$(LANGUAGES))

format-csharp:
	$(HEAVY) dotnet format csharp/Limitful.sln --verbosity minimal

format-typescript:
	$(HEAVY) npm --prefix typescript run format

format-rust:
	$(HEAVY) cargo fmt $(CARGO_MANIFEST) --all

format-go:
	$(HEAVY) sh -c 'find go -type f -name "*.go" -exec gofmt -w {} +'

format-python:
	$(HEAVY) uv --directory python run ruff format .

format-check: $(addprefix format-check-,$(LANGUAGES))

format-check-csharp:
	$(HEAVY) dotnet format csharp/Limitful.sln --verify-no-changes --verbosity minimal

format-check-typescript:
	$(HEAVY) npm --prefix typescript run format:check

format-check-rust:
	$(HEAVY) cargo fmt $(CARGO_MANIFEST) --all --check

format-check-go:
	$(HEAVY) sh -c 'out=$$(find go -type f -name "*.go" -exec gofmt -l {} +) && test -z "$$out" || { echo "$$out"; exit 1; }'

format-check-python:
	$(HEAVY) uv --directory python run ruff format --check .

# --- coverage, fuzz, benchmarks -----------------------------------------------

coverage: $(addprefix coverage-,$(LANGUAGES))

coverage-csharp:
	$(HEAVY) dotnet test csharp/Limitful.sln --configuration Release --collect:"XPlat Code Coverage" --results-directory $(ARTIFACTS)/coverage/csharp

coverage-typescript:
	$(HEAVY) npm --prefix typescript run test:coverage

# Needs cargo-llvm-cov.
coverage-rust:
	$(HEAVY) cargo llvm-cov $(CARGO_MANIFEST) --workspace --all-features --fail-under-lines 80

coverage-go:
	$(HEAVY) sh scripts/go.sh coverage

coverage-python:
	$(HEAVY) uv --directory python run pytest main/tests --cov

fuzz: fuzz-go

fuzz-go:
	$(HEAVY) sh scripts/go.sh fuzz

bench: bench-go

bench-go:
	$(HEAVY) sh scripts/go.sh bench

# --- packaging and documentation ----------------------------------------------

package: $(addprefix package-,$(LANGUAGES))

package-csharp:
	$(HEAVY) dotnet pack csharp/Limitful.Core/Limitful.Core.csproj --configuration Release --output $(ARTIFACTS)/csharp

package-typescript:
	$(HEAVY) sh -c 'npm --prefix typescript run build && npm --prefix typescript run check:package && npm --prefix typescript run smoke'

package-rust:
	$(HEAVY) cargo publish $(CARGO_MANIFEST) --workspace --dry-run --locked

package-go:
	$(HEAVY) sh scripts/go.sh package

package-python:
	$(HEAVY) sh -c 'out="$(CURDIR)/$(ARTIFACTS)/python/$$(date +%s)" && uv --directory python build --package limitful --out-dir "$$out" && { [ ! -f python/scripts/smoke.py ] || uv --directory python run --no-project --python 3.11 python scripts/smoke.py --dist "$$out" --python 3.11; }'

docs-check: docs-check-typescript docs-check-rust docs-check-go docs-check-python

docs-check-typescript:
	$(HEAVY) sh -c 'npm --prefix typescript run build && sh docs/typescript/v1/_dx-harness/check.sh'

docs-check-rust:
	$(HEAVY) sh -c 'RUSTDOCFLAGS="-D warnings" cargo doc $(CARGO_MANIFEST) --workspace --all-features --no-deps && cd docs/rust/v1/_dx-harness && { [ ! -f test_check.py ] || python3 -m unittest test_check; } && sh check.sh --real'

docs-check-go:
	$(HEAVY) bash docs/go/v1/_dx-harness/check.sh

docs-check-python:
	$(HEAVY) sh docs/python/v1/_dx-harness/check.sh

check: format-check lint build test

# --- clean ----------------------------------------------------------------------

clean: $(addprefix clean-,$(LANGUAGES))

clean-csharp:
	$(HEAVY) dotnet clean csharp/Limitful.sln

clean-typescript:
	$(HEAVY) npm --prefix typescript run clean

clean-rust:
	$(HEAVY) cargo clean $(CARGO_MANIFEST)

clean-go:
	$(HEAVY) go -C go clean ./...

clean-python:
	$(HEAVY) sh -c 'rm -rf python/dist python/build python/.pytest_cache python/.ruff_cache && find python -type d -name __pycache__ -prune -exec rm -rf {} +'
