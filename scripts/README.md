# The heavy-command lock

Builds and test runs can make a small machine unusable. So one heavy command runs
at a time per user on a machine, across every session, worktree and clone, and the
one that runs is held to part of the machine.

## Using it

Every heavy `make` target already takes the lock:

```sh
make test              # or build, lint, coverage, package, ... (make help)
make test-go
make locked CMD="go test -run TestRate ./..."   # any other command, from the repo root
```

Without `make` (PowerShell on Windows, or from another directory):

```sh
python scripts/heavy_lock run -- go test ./...
python scripts/heavy_lock shell "cd go && go test ./..."
```

The lock needs Python 3.8 or newer and nothing else. On Windows the `make`
targets run in Git Bash. Git for Windows does not include `make`, so install it or
use the two forms above, which PowerShell can call too.

**A busy lock is not an error.** The command stays running, prints who holds the
lock, sleeps a random 10 to 20 seconds (chosen anew each time) and tries again.
It has no give-up timeout: run it once. Ctrl+C stops the wait. A command that
runs and fails is not run again. Waiting is not first come, first served.

An aggregate such as `make check` takes the lock once for each step, so another
session may run between two steps.

## What happens while it runs

- The lock file `~/.tmp/limitful/heavy.lock` names the owner's branch on its first
  line. Two sessions on one branch still take turns.
- Every 30 seconds the holder checks that the file still names it and updates the
  modified time. If it does not, the command is stopped and fails with exit 75.
- A lock that is occupied and not modified for 2 minutes is stale. A waiting
  session takes it over, and so does the scheduled reaper below. A machine that
  slept through those 2 minutes counts too.
- The lock is released when the command succeeds, fails or is interrupted. An
  interrupt stops the whole process tree. So does the end of the command, if it
  left processes running.

```sh
make lock-status             # who holds it
make lock-reap               # free it if it is stale
make lock-reaper-install     # do that every minute: cron, or Task Scheduler
make lock-reaper-uninstall
```

The schedule is optional. It runs a copy of the reaper kept beside the lock, so it
survives the removal of the worktree it was installed from; install it again to
update the copy. On Linux the cron service has to be running.

## Caps

The command runs at low priority (`nice` 10, or "below normal" on Windows), on
half of the cores (at least one), with the worker counts of the tools set to match:
`GOMAXPROCS` and `go -p`, `CARGO_BUILD_JOBS`, `RUST_TEST_THREADS`,
`VITEST_MAX_WORKERS`, Turbo one package at a time, `PYTEST_XDIST_AUTO_NUM_WORKERS`,
`UV_CONCURRENT_BUILDS`, `RAYON_NUM_THREADS`, and `DOTNET_PROCESSOR_COUNT` (which
MSBuild's `-maxcpucount` follows). The .NET build servers are turned off, because
they would run outside the cap and survive a stop.

`GOMAXPROCS` is the exception: it is never set below 4, because a `go/redis` test
on the Go library branch fails with fewer. The command still runs on only half of
the cores.

Two side effects: Turbo runs in its `loose` environment mode, since its strict mode
would keep these variables from the tasks, and `VITEST_MAX_WORKERS` replaces a
`maxWorkers` set in a Vitest config.

To change the number: `make test LIMITFUL_LOCK_JOBS=8`. A variable from the list
above that you have already set keeps your value.

Containers started by a command belong to the Docker daemon, not to the command:
they are neither capped nor stopped.

## Pipelines

`LIMITFUL_LOCK=off` runs the same targets with no lock and no caps; `make` then
does not need Python for them. It is for CI and production pipelines. Coding agents
must never set it ([CLAUDE.md](../CLAUDE.md#running-heavy-commands)).

## Limits

- `kill -9` of the wrapper alone leaves its command running on Linux. The lock
  frees itself 2 minutes later, so the next command can run beside the orphan for
  as long as it lasts. On Windows the command is stopped with the wrapper.
- The lock is per user. WSL and Windows on one PC have separate locks.
- Targets for a language need that language's library. Until its branch is merged,
  `coverage`, `package`, `typecheck` and `docs-check` fail for it.
- The Python and Rust documentation harnesses assume a Linux layout
  (`.venv/bin/python`, `python3`), so their `docs-check` targets are unlikely to
  work on Windows.
- `make package-python` builds into a new folder under `.release-artifacts/python/`
  each time.

## Testing the lock

```sh
make test-lock
```

The tests shorten the intervals with `LIMITFUL_LOCK_TEST_*` settings and use a
throwaway lock directory. Those settings are for the tests only.
