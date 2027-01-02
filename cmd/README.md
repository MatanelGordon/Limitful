# @limitful/cmd

> **Status: proposed design. Nothing is implemented.** This document is the
> contract to review before any code is written.

Run many commands with a hard concurrency limit (on one PC or shared across
several), or collapse a burst of changes into one run. Same behavior in bash, PowerShell, and cmd.

```sh
npx @limitful/cmd each -j 4 -- npm test {}  ::: pkg-a pkg-b pkg-c pkg-d pkg-e
npx @limitful/cmd batch --watch "src/**/*.ts" -- tsc -p .
```

- [Scope](#scope)
- [Install](#install)
- [Commands](#commands)
- [Groups](#groups)
- [Retries](#retries)
- [Shell-neutral by design](#shell-neutral-by-design)
- [The `limitful.toml` file](#the-limitfultoml-file)
- [Environment injection](#environment-injection)
- [Several machines, one limit](#several-machines-one-limit)
- [Precedence](#precedence)
- [Exit codes](#exit-codes)
- [Architecture](#architecture)
- [Deliberately left out](#deliberately-left-out)
- [Open questions](#open-questions)

## Scope

Three commands that run things, plus two read-only ones that inspect
(`config`, `status`). Nothing else.

| Command | Job | Limitful utility behind it |
| --- | --- | --- |
| `each` | Run one command per input, never more than `N` at once | [RateController](../docs/utilities/rate-controller.md) (+ optional [ThroughputController](../docs/utilities/throughput-controller.md) and [GroupedRateController](../docs/utilities/grouped-rate-controller.md)) |
| `batch` | Collect inputs (changed files or lines), then run **one** command for the whole batch | A deliberately simple [AsyncAccumulator](../docs/utilities/async-accumulator.md) |
| `retry` | Run **one** command again when it fails | [RetryDecorator](../docs/utilities/retry-decorator.md) |

There is no sixth verb.

## Install

```sh
npm i -D @limitful/cmd        # project-local, gives the `limitful` binary
npx @limitful/cmd --help      # or run without installing
```

Requires Node 20+. No Rust toolchain is needed: the WebAssembly engine ships
inside the package.

## Commands

### `limitful each`

Run a command once per input with bounded concurrency.

```sh
# inputs after `:::`
limitful each -j 4 -- npm test {} ::: pkg-a pkg-b pkg-c

# inputs from stdin, one per line
git ls-files "*.png" | limitful each -j 8 -- oxipng {}

# inputs from a file
limitful each --from urls.txt --rate 10/s -- curl -fsS {}
```

| Flag | Default | Meaning |
| --- | --- | --- |
| `-j, --concurrency <n>` | `4` | Hard ceiling on commands running at once |
| `--rate <n>/<s\|m>` | off | Also cap how many *start* per second or minute |
| `--attempts <n>` | `1` | Total runs per command, first included; see [Retries](#retries) (also `--delay`, `--backoff`, `--max-delay`, `--retry-on`) |
| `--timeout <dur>` | off | Kill a command that runs longer (`30s`, `2m`) |
| `--keep-going` | off | Do not stop launching after the first failure |
| `--from <file>` | stdin | Read inputs, one per line, from a file |
| `--dry-run` | off | Print the commands that would run, and run nothing |

Placeholders, replaced per input (use them as often as you like):

| Placeholder | For input `videos/a.mov` |
| --- | --- |
| `{}` | `videos/a.mov` |
| `{name}` | `a` (last path segment, extension removed) |

Without any placeholder, the input is appended as the last argument. `@@` and
`@@name` are accepted everywhere as synonyms, so PowerShell needs no quoting.

```sh
limitful each -- ffmpeg -i {} out/{name}.mkv ::: videos/a.mov videos/b.mov
```

Add `--dry-run` to print the exact commands that would run, one per line, and
run nothing. The profile, env injection, and placeholders are all applied, and
configuration errors still fail, but Redis is not contacted.

```sh
limitful each --dry-run --profile encode --from files.txt
```

Output of each command is **buffered and printed whole** when it finishes, so
parallel jobs never interleave lines. Use `--stream` to print live with a
`[input]` prefix instead.

### `limitful retry`

Run one command and run it again if it fails. Drop it in front of anything
flaky, in a script or by hand.

```sh
limitful retry -- npm ci
limitful retry --attempts 5 --delay 2s --backoff exponential -- curl -fsS https://example.com/health
limitful retry --retry-on 75 -- ./deploy.sh         # only exit code 75 is worth retrying
```

It takes the [retry flags](#retries) and `--timeout`, with one difference:
**`--attempts` defaults to `3`** here, because retrying is the whole point of the
command. `each` and `batch` keep `1`.

It is a transparent wrapper, so it can sit inside other scripts:

- Output of the command streams live; stdin is passed through. Nothing is buffered.
- The exit code is **the command's own**: `0` on the first success, otherwise the
  last attempt's code. Scripts that check `$?` / `$LASTEXITCODE` / `%ERRORLEVEL%`
  behave as if they had run the command directly.
- Tool-level problems (bad flag, bad `limitful.toml`, missing variable) exit `125`
  instead of `2`, so they cannot be mistaken for a code from your command.
- Each failed attempt prints one line to stderr (`limitful: attempt 1/3 failed
  (exit 1), retrying in 2s`); stdout stays clean for piping.
- Ctrl+C stops the command, cancels any pending delay, and is never retried.
- No concurrency limit, no `[sync]`, no `{}` placeholder. For those, use `each`.

### `limitful batch`

Collect inputs, wait until they stop arriving, then run the command **once** for
the whole batch. Two uses:

```sh
# 1. debounced rebuild: 20 saves in a second = one build
limitful batch --watch "src/**/*.ts" -- tsc -p .

# 2. xargs at a pace: lines in, a run per 50 lines or after 2s of quiet
cat ids.txt | limitful batch --max 50 --window 2s -- ./import {files}
```

| Flag | Default | Meaning |
| --- | --- | --- |
| `--watch <glob>` | off | Inputs are changed files matching the glob (repeatable). Without it, inputs are stdin lines |
| `--window <dur>` | `200ms` | Quiet time after the last input; when it passes, the batch runs |
| `--max <n>` | `1000` | Run as soon as this many distinct inputs are waiting |

`batch` also accepts `--timeout` and the [retry flags](#retries).

That is the whole surface. It is intentionally stupid:

- `{files}` expands to the batch's inputs as **separate arguments** (never one
  joined string), de-duplicated, in first-seen order. Without it the command gets
  no extra arguments, which is right for `tsc -p .`.
- **One batch runs at a time.** Inputs that arrive during a run form the next
  batch. Nothing is dropped and a second copy never starts.
- **One exit code for the whole batch.** There are no per-input outcomes. A failed
  batch prints the failure and the tool keeps going (watch mode) or exits `1`
  (stdin mode, after the last batch).
- Stdin mode flushes what is left when stdin closes. Watch mode runs until Ctrl+C.
- Always ignores `.git` and `node_modules`. Build output inside a watched glob
  will retrigger itself, so choose a glob that excludes it.
- Local to this PC: `batch` does not use `[sync]`.
- No `--keep-going`, `--stream`, or ignore lists. A retried batch re-runs the
  same batch; inputs that arrive meanwhile wait for the next one.

## Groups

Give different kinds of input different limits, under one overall ceiling. This is
the library's [GroupedRateController](../docs/utilities/grouped-rate-controller.md).
It is configured in `limitful.toml` only; there are no flags for it.

```toml
concurrency   = 6                    # the overall ceiling, across all groups
default_group = "other"              # inputs that match nothing go here

[[groups]]
name        = "github"
match       = ["https://api.github.com/**"]
concurrency = 2

[[groups]]
name        = "internal"
match       = ["https://*.corp.example/**"]
concurrency = 5

[[groups]]
name        = "other"
concurrency = 3
```

```sh
limitful each --from urls.txt -- curl -fsS {}
# at most 2 github + 5 internal + 3 other, and never more than 6 in total
```

Rules:

- A group's `concurrency` is a **maximum**, not a reservation. If `github` is idle,
  its share is not held back; the others may use it, up to the overall ceiling.
- **Matching** is on the input text (`{}`), with `*` (anything except `/`) and `**`
  (anything). The **first** matching group in file order wins, which is why groups
  are an array, not named tables.
- **No match:** the input goes to `default_group` if set. Otherwise it is an
  error: with inputs known up front (`:::`, `--from`) nothing runs and the tool
  exits `2`, naming the input; with stdin, that one input fails and is not run.
- Without any `[[groups]]`, there is just the overall `concurrency`, as before.
  To make groups fully independent, set `concurrency` to at least their sum.
- An array in a profile **replaces** the whole list; it does not merge with the
  top-level groups.
- With `[sync]`, every group limit and the overall ceiling are shared across PCs
  under the same `key`, in the same `accurate` or `loose` mode. `loose` divides
  each group's limit by the number of live machines.
- `--dry-run` shows the group each command would run in, and `status` lists each
  group separately.
- `retry` and `batch` do not use groups.

## Retries

All three commands can retry a failed command; `limitful retry` is the
shortest way to use it on a single command. This is the library's
[RetryDecorator](../docs/utilities/retry-decorator.md), and it keeps its vocabulary:
the budget is **attempts**, which includes the first run
([D-010](../docs/decisions.md#d-010-the-retry-budget-is-named-attempts-and-includes-the-initial-execution)).

```sh
limitful each --attempts 3 -- curl -fsS {} ::: a b c                       # retry at once
limitful each --attempts 5 --delay 1s --backoff exponential -- ./flaky {}  # 1s, 2s, 4s, 8s
limitful each --attempts 3 --retry-on 1,75 -- ./job {}                      # only those exit codes
```

| Flag | Default | Meaning |
| --- | --- | --- |
| `--attempts <n>` | `1` | Total runs per command, first run included |
| `--delay <dur>` | none | Wait before the next attempt |
| `--backoff <kind>` | `fixed` | `fixed` waits `--delay` every time. `exponential` doubles it each attempt and adds random jitter |
| `--max-delay <dur>` | none | Upper bound for `exponential` |
| `--retry-on <codes>` | any non-zero | Comma list of exit codes worth retrying; any other failure is final |

Behavior, all from the library contract:

- **A timeout counts as a failure** and is retried like one. `--timeout` applies
  to each attempt, not to the whole retry sequence.
- **Waiting holds no slot.** While a command waits out its delay, its concurrency
  slot (including the shared Redis slot) is free for other commands
  ([D-013](../docs/decisions.md#d-013-a-retrying-job-releases-its-concurrency-slot-during-backoff)).
- **Ctrl+C is never retried** and cancels a pending delay.
- **Output:** every failed attempt is printed, labeled `attempt 2/3`. The summary
  counts commands, not attempts. A command that failed all attempts reports the
  last attempt's exit code.
- The `--delay` default is deliberately "none"; no delay figure has been chosen
  as a library default ([S-002](../docs/decisions.md#s-002-100-ms-as-the-default-retry-delay)).

## Shell-neutral by design

Differences between bash, PowerShell, and cmd cause most script breakage. The
tool removes the class of problem instead of papering over it:

1. **No shell by default.** The command after `--` is split by *your* shell
   once, then started directly with those exact arguments. Limitful never
   re-parses a string, so an input containing spaces, quotes, `$`, `&`, or `%`
   is one argument on every platform.
2. **No shell-specific syntax in the tool.** The separator is `--`, inputs use
   `:::`, and placeholders are `{}`, `{name}`, and `{files}`. None of these are special in
   bash, PowerShell, or cmd.
3. **Paths are normalized** to the platform's native form before substitution;
   glob patterns always use `/` in config and flags.
4. **Shell features are opt-in, per profile or per run.** When a command needs
   pipes, redirects, or builtins, say which shell:

   ```sh
   limitful each --shell pwsh -- "Get-Item {} | Measure-Object" ::: a.txt b.txt
   ```

   `--shell` accepts `bash`, `sh`, `pwsh`, `powershell`, `cmd`, or `auto`
   (`$SHELL`, else `pwsh`/`cmd` on Windows, else `sh`). With a shell selected,
   the whole quoted string is passed to it and each input is escaped for that
   shell.

Examples for the same job:

```sh
# bash / zsh
limitful each -j 4 -- npm test {} ::: pkg-a pkg-b
```
```powershell
# PowerShell
limitful each -j 4 -- npm test '{}' ::: pkg-a pkg-b
```
```bat
:: cmd
limitful each -j 4 -- npm test {} ::: pkg-a pkg-b
```

(PowerShell needs `'{}'` quoted because it treats a bare `{}` as a script
block; this is the one documented quirk, and `limitful` also accepts `@@` for
`{}` and `@@name` for `{name}` so no quoting is ever required.)

## The `limitful.toml` file

A TOML file named `limitful.toml`. It is found by walking up from the current
directory to the filesystem root; then the per-user file is used as a fallback:
`~/.config/limitful/limitful.toml` (Windows: `%APPDATA%\limitful\limitful.toml`).
Only the nearest project file is read, plus the home file underneath it.

Top-level keys are the defaults. `[profiles.<name>]` tables override them.
Select a profile with `--profile <name>` or `LIMITFUL_PROFILE`.

```toml
# limitful.toml
concurrency = 4
timeout     = "5m"

[profiles.ci]
concurrency = 2
attempts    = 2
keep_going  = false

[profiles.api]                 # polite to a rate-limited API
concurrency = 5
rate        = "10/s"
attempts    = 4
delay       = "500ms"
backoff     = "exponential"

[profiles.build]               # for `limitful batch`
watch   = ["src/**/*.ts", "package.json"]
window  = "300ms"
command = ["tsc", "-p", "."]   # runs when no `--` command is given

[profiles.win-scripts]
shell   = "pwsh"
extends = "ci"                 # inherit everything from `ci`, then override
```

```sh
limitful each --profile api --from urls.txt -- curl -fsS {}
limitful batch --profile build          # everything comes from the profile
```

### Keys

| Key | Type | Used by | Default |
| --- | --- | --- | --- |
| `concurrency` | integer ≥ 1 | `each` | `4` |
| `rate` | string `"<n>/s"` or `"<n>/m"` | `each` | unset |
| `attempts` | integer ≥ 1 | all | `1` (`retry`: `3`) |
| `delay` | duration string | all | unset |
| `backoff` | `"fixed"` or `"exponential"` | all | `"fixed"` |
| `max_delay` | duration string | all | unset |
| `retry_on` | array of integers | all | any non-zero |
| `timeout` | duration string | all | unset |
| `keep_going` | boolean | `each` | `false` |
| `shell` | `"none"`, `"auto"`, `"bash"`, `"sh"`, `"pwsh"`, `"powershell"`, `"cmd"` | `each` | `"none"` |
| `stream` | boolean | `each` | `false` |
| `watch` | array of globs | `batch` | unset |
| `window` | duration string | `batch` | `"200ms"` |
| `max` | integer ≥ 1 | `batch` | `1000` |
| `command` | array of strings | all | unset |
| `env_file` | string or array of paths | all | unset |
| `env` | table of strings | all | unset |
| `groups` | array of tables (`name`, `match`, `concurrency`) | `each` | unset |
| `default_group` | group name | `each` | unset (no match is an error) |
| `sync` | table, see [below](#several-machines-one-limit) | `each` | unset (no coordination) |
| `extends` | profile name | profiles only | unset |

Rules:

- **Unknown keys are errors**, with the file, line, and a nearest-match
  suggestion. A typo such as `concurency` must not be silently ignored.
- `extends` may chain but **cycles are errors**; the chain is printed.
- `command` is an **array**, not a string, so it carries no shell quoting.
  On the command line, `--` always wins over `command`.
- Durations are a number plus `ms`, `s`, `m`, or `h`.
- Relative paths resolve from the directory containing the `limitful.toml` file.
- The file is read-only configuration. It never executes anything by itself.

### Inspecting what will run

```sh
limitful config                  # print the resolved config, and where each value came from
limitful config --profile api
```

`config` and `status` are the only read-only commands; `config` exists because layered config
is impossible to debug without it.

## Environment injection

Any **string value** in `limitful.toml` may reference environment variables. This
keeps secrets (Redis URLs, tokens) out of the committed file.

| Syntax | Result |
| --- | --- |
| `${NAME}` | Value of `NAME`; **error** if unset |
| `${NAME:-fallback}` | Value of `NAME`, or `fallback` if unset or empty |
| `${NAME:?message}` | Error with `message` if unset or empty |
| `$$` | A literal `$` |

Rules:

- Expansion happens once, when the file is loaded, on values only. Keys are never
  expanded, and an expanded value is never expanded again.
- A missing variable is a configuration error (exit `2`, nothing runs) that names
  the variable, the key, and the line. It never becomes an empty string.
- `${NAME}` works the same on bash, PowerShell, and cmd, because the tool
  expands it, not the shell. Nothing needs escaping in the file.
- `env_file = ".env"` (or a list) loads `KEY=value` files first. Real environment
  variables win over file values, and later files win over earlier ones.
- `limitful config` shows the *reference* (`${LIMITFUL_REDIS_URL}`), never the
  resolved value, so pasting its output into a chat or issue does not leak a secret.

The same injection applies to the commands that run. `[env]` sets variables in
every spawned process, and each job also gets `LIMITFUL_INPUT` (its input, for `each`) or
`LIMITFUL_FILES` (newline-separated, for `batch`):

```toml
env_file = ".env"

[env]
NODE_ENV = "production"
API_TOKEN = "${API_TOKEN}"        # pass one variable through explicitly

[profiles.api.env]
API_BASE = "${API_BASE:-https://api.example.com}"
```

Spawned commands inherit the parent environment as usual; `[env]` adds to it.

## Several machines, one limit

Without a `sync` table, limits apply to this process only. Add one and
`concurrency` becomes a limit shared by **every machine using the same
`key`**, so several PCs never run more than `N` commands in total.

```toml
# limitful.toml (committed; the secret stays in the environment)
concurrency = 6                        # total across all machines

[sync]
backend = "redis"
url     = "${LIMITFUL_REDIS_URL}"      # e.g. redis://:pw@host:6379/0
key     = "team/nightly-build"         # same key = same shared limit
mode    = "accurate"                   # or "loose"

[profiles.lan]                          # tables merge key by key, so `url` and `mode` are inherited
sync.key = "team/lan-jobs"             # a separate pool per profile
```

```sh
# on PC 1, PC 2, PC 3 (same limitful.toml, each has its own LIMITFUL_REDIS_URL)
limitful each --profile lan --from tasks.txt -- ./run-task {}
```

| Key | Default | Meaning |
| --- | --- | --- |
| `backend` | required | `"redis"` (the only backend in v1) |
| `url` | required | Connection string; use `${...}` |
| `key` | required | Name of the shared limit. Machines with different keys do not affect each other |
| `name` | hostname | How this machine is shown in `limitful status`. Must be unique per machine |
| `mode` | `"accurate"` | `accurate`: each start asks Redis, and the total never exceeds `concurrency` (one round trip per start and one per finish). `loose`: each machine enforces `concurrency ÷ live machines` locally with no per-job Redis call |

This maps to the library's `RedisSynchronization` and `LooseRedisSynchronization`
([synchronization-provider.md](../docs/utilities/synchronization-provider.md),
[redis-synchronization.md](../docs/subsystems/redis-synchronization.md)); behavior
and tests are inherited from there, not redefined here.

**Every PC does its own work.** The shared limit is a permission gate, not a
dispatcher. There is no coordinator machine and no work is sent between PCs: each
PC runs the commands for its own inputs, on its own CPU, and only asks Redis
"may I start one more?" before each start.

What is shared and what is not:

- **Shared:** the concurrency ceiling. (`rate` stays per machine in v1.) Each machine still
  decides which of *its own* commands to start next.
- **Not shared:** the queue. Each machine runs its own inputs. `each` does not
  hand one machine's inputs to another.
- **Crashed machine:** its slots are released by Redis peer liveness checks, so a
  dead PC does not hold the limit.
- **Redis unreachable:** the tool keeps running on its last known share and does
  not stop (library rule
  [D-199](../docs/decisions.md#d-199-losing-the-synchronization-backend-never-stops-the-application)).
  During an outage the total can therefore exceed `concurrency`; a warning is
  printed once.
- With `limitful config`, the `key` and `mode` are shown; the `url` is not.

### Seeing the shared limit

```sh
limitful status                 # uses the sync table of the selected profile
limitful status --profile lan
```

```text
key: team/nightly-build   mode: accurate   limit: 6   in use: 5
  group github    2 of 2
  group internal  3 of 5
  group other     0 of 3
  pc-studio   3 running   oldest 4m12s
  pc-laptop   2 running   oldest 0m41s
  pc-nas      0 running   (live, last seen 2s ago)
```

It only reads Redis. It is for answering "why is nothing starting?" Exit `0` if
it could read Redis, `2` with no `[sync]` configured, `1` if Redis is
unreachable. In `loose` mode there are no per-job claims, so it shows each live
machine and its share (`limit ÷ machines`) instead of running counts. The
`url` is never printed.

## Precedence

Highest wins:

1. Command-line flags
2. Environment (`LIMITFUL_CONCURRENCY`, `LIMITFUL_PROFILE`, … one per top-level key, upper-cased; `sync` keys use `LIMITFUL_SYNC_URL`, `LIMITFUL_SYNC_KEY`, `LIMITFUL_SYNC_MODE`)
3. The selected profile (after resolving `extends`)
4. Top-level keys in the project `limitful.toml`
5. Top-level keys in the per-user `limitful.toml`
6. Built-in defaults above

## Exit codes

| Code | Meaning |
| --- | --- |
| `0` | Every command succeeded |
| `1` | At least one command failed after all its attempts (`each`, `batch`; `retry` returns the command's own code, see above) (the first failing command's own code is printed in the summary) |
| `2` | Usage or configuration error; nothing was run |
| `130` | Interrupted (Ctrl+C) |

On Ctrl+C, running commands are sent a terminate signal (Windows: the process
tree is terminated), queued commands are discarded, and a one-line summary is
printed (`3 done, 1 running, 6 not started`).

Without `--keep-going`, the first failure stops launching new commands;
already-running ones finish.

## Architecture

```text
 CLI (TypeScript)                       Engine (Rust → WebAssembly)
 ───────────────                        ───────────────────────────
 parse flags + limitful.toml ──────────►   RateController, ThroughputController,
                                        GroupedRateController,
 resolve profile                        AsyncAccumulator (simple),
                                        RetryDecorator
 spawn processes   ◄──── "start job 7" ─  decides WHEN each job may start
 watch files       ────► "job 7 done" ──►  and WHICH inputs form a batch
 print output
```

- The **Rust crate** in [`rust/main`](../rust/main) is compiled to WebAssembly
  and owns every scheduling decision, so the CLI has exactly the behavior
  specified in [docs/](../docs/README.md) and tested by the shared matrix in
  [testing.md](../docs/testing.md). The engine is pure logic driven by events
  and a clock; it never touches processes or files.
- The **TypeScript host** owns the parts WebAssembly cannot do: spawning
  processes, watching files, timers, and printing.
- The package is one npm package with one `.wasm` file. There are no
  per-platform native binaries and no postinstall download.

Package layout (proposed):

```text
cmd/
  package.json        # @limitful/cmd, bin: limitful
  README.md
  src/                # CLI and process/file host (TypeScript)
  engine/             # wasm-bindgen wrapper around rust/main
  test/
```

## Deliberately left out

To keep the first version small, these are **not** in v1:

- For `batch`: per-input outcomes, ignore lists, weights, and sharing the limit across PCs.
- A JavaScript API. It is a CLI; use the `limitful` library package from code.
- Any coordination backend besides Redis (Postgres etc. follow the library's provider model later).
- Global queue order or priority across machines; only the limit is shared.
- Adaptive concurrency, probes, or keyed (dynamic) limits. Groups are static.
- Reserved group shares and group priorities (the library defers them too).
- Job dependencies, pipelines, DAGs, or task-runner features.
- Persistent queues or resuming an interrupted run.
- JSON, TAP, or other output formats.
- Plugins, hooks, or config in formats other than TOML.
- Per-input environment or working-directory templates.

Anything here can be added later without breaking the v1 surface.

## Open questions

| # | Question | Leaning |
| --- | --- | --- |
| 1 | npm name: `@limitful/cmd` with binary `limitful`, or binary `lmf`? | `limitful` |
| 2 | Is `:::` for inline inputs worth keeping, or should inputs only come from stdin and `--from`? | Keep; it is the easiest thing to type |
| 3 | Watcher backend: Node `fs.watch` (recursive on all three OSes) or a Rust watcher compiled into the wasm? | `fs.watch`; wasm cannot watch files |
| 4 | `limitful.toml` merge: should the per-user file's profiles be visible from a project file, or only top-level keys? | Profiles too, project wins on name clash |
| 5 | Should a group match on something other than the raw input text, such as the host of a URL (`host = "api.github.com"`)? Globs on the text work but are clumsy for URLs | Keep globs in v1 |
| 6 | `limitful status` needs each claim to carry the machine `name` and a start time. The library's claim format does not define that yet; does the Redis spec gain an optional claim label? | Yes, as an optional field |
| 7 | Should `LIMITFUL_SYNC_URL` alone (no `sync` table) be enough to enable Redis coordination, so a machine opts in just by setting the variable? | Yes, but `key` is still required |
| 8 | Should this live under `typescript/` with the npm workspaces, or stay a top-level `cmd/`? | Top-level `cmd/`, joined to the npm workspace |
