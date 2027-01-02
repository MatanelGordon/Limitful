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
- [Shell-neutral by design](#shell-neutral-by-design)
- [The `limitful.toml` file](#the-limitfultoml-file)
- [`[rate-controller]`](#rate-controller)
- [`[async-accumulator]`](#async-accumulator)
- [`[[retry]]`](#retry)
- [`[[sync]]`](#sync)
- [Environment injection](#environment-injection)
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

### Flags every command takes

| Flag | Default | Meaning |
| --- | --- | --- |
| `--profile <name>` | none | Select a [profile](#profiles) (or set `LIMITFUL_PROFILE`) |
| `-h, --help` | | Show the flags of the command |
| `--version` | | Print the version |

A flag takes its value as `--flag value` or `--flag=value`. Short flags are
written one at a time: `-j 4`, never `-j4` or `-jd`. After the command name, `--`
ends the flags: every token after it up to the first `:::` is part of the command
to run (even one that starts with `-`), and everything after `:::` is an input.
A flag that a command does not take is an error that names the command.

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
| `-j, -P, --concurrency <n>` | `4` | Hard ceiling on commands running at once (`[rate-controller] concurrency`) |
| `--rate <n>/<s\|m>` | off | Also cap how many *start* per second or minute |
| `--retry-id <id>` | none | Attach the `[[retry]]` entry with this id |
| `--sync-id <id>` | none | Attach the `[[sync]]` entry with this id |
| `--attempts <n>` | `1` | Retry quick-override; see [`[[retry]]`](#retry) (also `--delay`, `--backoff`, `--max-delay`, `--retry-on`) |
| `--timeout <dur>` | off | Kill a command that runs longer (`30s`, `2m`) |
| `--keep-going` | off | Do not stop launching after the first failure (`keep-going`) |
| `-a, --from <file>` | stdin | Read inputs from a file |
| `-0, --null` | off | Inputs are separated by a NUL byte (for `find -print0`) |
| `-d, --delimiter <text>` | newline | Inputs are separated by this text (`\n`, `\t`, `\0` and `,` work) |
| `--words` | off | Split inputs like xargs's default mode: on whitespace, with quotes and backslashes |
| `--sep <text\|words>` | none | Split each input into fields, for `{1}`, `{2}`, … `words` uses xargs quoting rules |
| `-p, --param <name>=<value>` | none | Set a [parameter](#passing-parameters) for this run (repeatable) |
| `--dry-run` | off | Print the commands that would run, and run nothing |
| `--stream` | off | Print output live with an `[input]` prefix instead of buffered |
| `--shell <name>` | none | Run the command through a shell: `bash`, `sh`, `pwsh`, `powershell`, `cmd` or `auto`; `none` (the default) means no shell (see [Shell-neutral by design](#shell-neutral-by-design)) |

### Passing parameters

The input is what changes from run to run. Everything else the command needs
comes from three places, and all of them can be used together:

| Source | What it is | Example |
| --- | --- | --- |
| **Input** | The value each run iterates over | `{}`, `{name}` |
| **Input fields** | One input with several values, split by `--sep` | `{1}`, `{2}` |
| **Parameters** | Named values that are the same for every run | `{crf}`, `{out}` |
| **Extra arguments** | Plain arguments appended after the `command` from config | `-- --verbose` |

Placeholders, replaced per run (use them as often as you like):

| Placeholder | For input `videos/a.mov` | Notes |
| --- | --- | --- |
| `{}` | `videos/a.mov` | The whole input |
| `{name}` | `a` | Last path segment, extension removed |
| `{1}` … `{9}` | | Fields of the input after splitting with `--sep`; an unset field is an error |
| `{<param>}` | | A named [parameter](#params), for example `{crf}` |
| `{{` and `}}` | `{` and `}` | Literal braces |

`@@` is a synonym for `{}`, and `@@name`, `@@1`, `@@crf` for the others, so
PowerShell needs no quoting. `name` and `1`-`9` are reserved and cannot be
parameter names.

```sh
# parameters: same for every input
limitful each -p crf=23 -p out=encoded -- ffmpeg -i {} -crf {crf} {out}/{name}.mkv ::: a.mov b.mov

# fields: each line of the file is "file,quality"
limitful each --sep , --from jobs.csv -- ffmpeg -i {1} -crf {2} out/{name}.mkv

# extra arguments: the command is in limitful.toml, these are appended
limitful each --profile encode -- -loglevel error ::: a.mov b.mov
```

Rules:

- Without any placeholder, the input is appended as the last argument, **after**
  any extra arguments.
- **`command` in config plus `--` on the command line:** the tokens after `--`
  are **appended** to the config's `command` as extra arguments. They never
  replace it. With no `command` in config, the tokens after `--` are the command.
- A parameter is a string. Values can use `${ENV}` injection, and
  `--param` on the command line wins over the config (see [params](#params)).
- Every placeholder in the command must resolve before anything starts. A missing
  parameter or field is an error (exit `2`, nothing runs) that names it; with
  `--dry-run` you see it without running anything.
- Arguments are never joined into one string, so a value with spaces, quotes or `$`
  is still one argument (unless you chose a `shell`).
- Inputs and parameters are also in the environment of the command:
  `LIMITFUL_INPUT`, and `LIMITFUL_PARAM_<NAME>` for each parameter.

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

It takes `--retry-id <id>`, the [retry flags](#retry), `--timeout` and `--shell`. It picks its
settings like this: `--retry-id` if given; otherwise the only `[[retry]]` entry if
there is exactly one; otherwise built-in defaults with **`--attempts` = `3`**,
because retrying is the whole point of this command. (Several entries and no
`--retry-id` is a configuration error.) Attached to an `each` or `batch`, an
entry without `attempts` means `1`.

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
- No concurrency limit, no syncs, no `{}` placeholder. For those, use `each`.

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
| `--window <dur\|off>` | `200ms` | Quiet time after the last input; when it passes, the batch runs. `off` means only `--max` and end of input start a batch, like `xargs -n` |
| `--max <n>` | `1000` | Run as soon as this many distinct inputs are waiting |

`batch` also accepts `--timeout`, `--retry-id`, `--sync-id`, `--shell` and the [retry flags](#retry).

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
- Shares nothing between PCs by default. With `sync-id`, at most one PC runs a batch at a time (see `[async-accumulator]`).
- No `--keep-going`, `--stream`, or ignore lists. A retried batch re-runs the
  same batch; inputs that arrive meanwhile wait for the next one.

### Coming from xargs

Input reading follows xargs, so the same habits work:

| xargs | limitful | Note |
| --- | --- | --- |
| `xargs -0` | `-0, --null` | Exact: items end at a NUL byte. No quote handling |
| `xargs -d ','` | `-d ','` | Exact: items end at this text. No quote handling |
| `xargs` (default) | `--words` | Split on any whitespace; `'single'`, `"double"` quotes and `\` escape whitespace. Handy, and the reason xargs breaks on odd file names |
| `xargs -a file` | `-a, --from file` | |
| `xargs -P n` | `-P n` (same as `-j`) | |
| `xargs -I {}` | `{}` | Always on; `{}` is the input |
| `xargs -n N` | `limitful batch --max N --window off` | N inputs per command, see [batch](#limitful-batch) |
| `xargs -t` | `--dry-run` | Prints the commands but runs nothing |
| `xargs -r` | built in | No input means no command runs and the exit code is `0` |

Unlike xargs, the default is **one input per line**, not per word, so a line
with spaces in it is one input. Use `--words` for xargs's behavior, and `-0`
when your input has newlines in names.

Fields inside one input work the same way: `--sep ,` splits at each comma with no
quoting, and **`--sep words`** uses xargs's quoting rules, so
`"Smith, John" 42` becomes two fields, `Smith, John` and `42`.

Not supported: `-L` (lines per command), `-s`/`-x` (command-line size limits),
`-E` (end-of-input marker), `-p` (ask before running), and `-o`. The
command-line size is never limited by this tool; the operating system's limit
applies, which is why `batch --max` exists.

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

   `--shell` accepts `bash`, `sh`, `pwsh`, `powershell`, `cmd`, `auto`, or `none` (no shell, the default)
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

Some values cannot be passed safely to some Windows programs, and the tool refuses them
(exit `126`, naming the value) instead of altering them:

- A value containing a double quote cannot be passed to a `.cmd`/`.bat` program (`npm`, `npx` and
  most Node tool shims) or through `--shell cmd`, because `cmd.exe` reads such arguments twice.
  A line break is refused there too, and so is a command line over 8000 characters.
- Through `--shell powershell` (Windows PowerShell 5.1), an empty value, a double quote, or a value
  with a space that ends in a backslash cannot be passed, because 5.1 alters them before the
  program starts. Use `--shell pwsh`.
- Through `--shell bash` or `sh` on Windows (Git Bash), a value containing a carriage return
  cannot be passed, because Git Bash drops it.
- A `.cmd`/`.bat` program, or `--shell cmd`, cannot run from a UNC working directory
  (`\\server\share`): `cmd.exe` would silently run in `C:\Windows`.

`.exe` programs and `pwsh` are unaffected. A `.cmd` script that re-parses its arguments itself (with
`call`, or by reading `%~1` after special characters) may see `%` and `^` changed; values with `%`
are passed with caret escaping, and nothing in a value is ever executed.

With `--shell pwsh` or `powershell`, the exit code is the program's own when the last statement of
the command is a program that failed, `0` when the last statement succeeded, and `1` when a cmdlet
failed. A function or script block that fails inside reports `0` or `1`, not a program's code;
use plain program calls as the last statement.

(PowerShell needs `'{}'` quoted because it treats a bare `{}` as a script
block; this is the one documented quirk, and `limitful` also accepts `@@` for
`{}` and `@@name` for `{name}` so no quoting is ever required.)

## The `limitful.toml` file

A TOML file named `limitful.toml`. It is found by walking up from the current
directory to the filesystem root; then the per-user file is used as a fallback:
`~/.config/limitful/limitful.toml` (Windows: `%APPDATA%\limitful\limitful.toml`).
Only the nearest project file is read, plus the per-user file underneath it.

Each Limitful utility has its own table, and tables are linked by **id**:

| Table | Configures | Used by | How many |
| --- | --- | --- | --- |
| `[rate-controller]` | RateController, ThroughputController, GroupedRateController | `each` | one |
| `[async-accumulator]` | AsyncAccumulator | `batch` | one |
| `[[retry]]` | RetryDecorator | all three commands | any number, each with an `id` |
| `[[sync]]` | SynchronizationProvider (Redis) | `each`, `batch` | any number, each with a **mandatory** `id` |

`[rate-controller]` and `[async-accumulator]` attach a retry with `retry-id = "..."`
and a sync with `sync-id = "..."`. Both are optional; leave them out and the
entity is local and never retries. Any id that points nowhere is an error.

```toml
# limitful.toml (committed; secrets stay in the environment)
env-file = ".env"
timeout  = "20m"                   # per attempt, every command

[[sync]]
id      = "lan"
backend = "redis"
url     = "${LAN_REDIS_URL}"
key     = "team/nightly"
mode    = "accurate"

[[retry]]
id       = "patient"
attempts = 4
delay    = "2s"
backoff  = "exponential"
max-delay = "1m"

[[retry]]
id       = "quick"
attempts = 2

[rate-controller]
concurrency   = 8                  # overall ceiling, across all PCs on "lan"
rate          = "20/s"
sync-id       = "lan"
retry-id      = "patient"
default-group = "other"

[rate-controller.groups.video]
match       = ["**/*.mov", "**/*.mp4"]
concurrency = 2
retry-id    = "quick"              # this group retries differently

[rate-controller.groups.image]
match       = ["**/*.jpg", "**/*.png"]
concurrency = 6

[rate-controller.groups.other]
concurrency = 2

[async-accumulator]
watch    = ["src/**/*.ts"]
window   = "300ms"
command  = ["tsc", "-p", "."]
```

```sh
limitful each --from my-inputs.txt -- ./process {}   # uses [rate-controller]
limitful batch                                        # uses [async-accumulator]
limitful retry --retry-id patient -- ./upload.sh     # uses [[retry]] id "patient"
```

### Profiles

`[profiles.<name>]` holds overrides, with the same tables inside it. Select one
with `--profile <name>` or `LIMITFUL_PROFILE`.

```toml
[profiles.ci.rate-controller]
concurrency = 2

[[profiles.ci.retry]]
id       = "patient"               # same id: merged key by key into the top-level one
attempts = 2

[profiles.web.rate-controller]
command = ["curl", "-fsS", "{}"]

[profiles.win]
extends = "ci"                     # inherit everything from `ci`, then override
shell   = "pwsh"
```

- A profile that is not selected is only checked for its structure (keys and types), never for its values: its `${...}` references are not expanded and its durations and references are not validated.
- Single tables (`[rate-controller]`, `[async-accumulator]`) merge key by key.
- `[[retry]]` and `[[sync]]` entries merge **by `id`**: the same id overrides single
  keys, a new id is added.
- `extends` may chain, and cycles are errors; the chain is printed.

### General keys

These sit at the top level of the file (or of a profile) and apply to every command.

| Key | Type | Default |
| --- | --- | --- |
| `timeout` | duration string, per attempt | unset |
| `shell` | `"none"`, `"auto"`, `"bash"`, `"sh"`, `"pwsh"`, `"powershell"`, `"cmd"` | `"none"` |
| `env-file` | string or array of paths | unset |
| `env` | table of strings | unset |
| `params` | table of strings, see [params](#params) | unset |
| `machine` | string; how this PC appears in `limitful status`, unique per PC | hostname |
| `extends` | profile name (profiles only) | unset |

Rules:

- **Unknown keys are errors**, with the file, line, and a nearest-match
  suggestion. A typo such as `concurency` must not be silently ignored.
- `command` is an **array**, not a string, so it carries no shell quoting.
  Tokens after `--` on the command line are appended to it as extra arguments,
  see [Passing parameters](#passing-parameters).
- Durations are a number plus `ms`, `s`, `m`, or `h`.
- Relative paths resolve from the directory containing the `limitful.toml` file.
- The file is read-only configuration. It never executes anything by itself.

### `params`

Named values for the command, available as `{name}` placeholders. Top-level (or in
a profile), next to `env`:

```toml
[params]
crf = "23"
out = "encoded"

[profiles.hq.params]
crf = "18"                        # same name: overrides, key by key

[rate-controller]
command = ["ffmpeg", "-i", "{}", "-crf", "{crf}", "{out}/{name}.mkv"]
```

```sh
limitful each --profile hq --from files.txt           # crf=18
limitful each --profile hq -p crf=12 --from files.txt  # crf=12, from the flag
```

Order, highest first: `--param`, then `LIMITFUL_PARAM_<NAME>`, then the job's group
`params`, then the profile's `params`, then the top-level `params`. Use a profile when a set of parameters
belongs together; use `--param` for one-off values.

### Inspecting what will run

```sh
limitful config                  # print the resolved config, and where each value came from
limitful config --profile ci
```

`config` and `status` are the only read-only commands; `config` exists because
layered config is impossible to debug without it.

## `[rate-controller]`

Used by `limitful each`. Limits how many commands run at once, optionally how
fast they start, and optionally per kind of input.

| Key | Default | Meaning |
| --- | --- | --- |
| `concurrency` | `4` | Hard ceiling on commands running at once |
| `rate` | unset | `"<n>/s"` or `"<n>/m"`: how many may *start* per second or minute |
| `command` | unset | Command array. Tokens after `--` are appended to it |
| `keep-going` | `false` | Keep launching after the first failure |
| `stream` | `false` | Print output live with an `[input]` prefix instead of buffered |
| `retry-id` | unset | Retry every job with this `[[retry]]` entry |
| `sync-id` | unset | Share `concurrency` and `rate` across PCs through this `[[sync]]` entry |
| `default-group` | unset | Group for inputs that match no group |

### Groups

`[rate-controller.groups.<name>]` gives a kind of input its own limit under the
overall `concurrency` (the library's
[GroupedRateController](../docs/utilities/grouped-rate-controller.md)). A group name uses letters, digits, `_` and `-` only.

| Key | Default | Meaning |
| --- | --- | --- |
| `match` | required, unless it is the `default-group` | Globs tested against the input text (`{}`). `*` is anything except `/`, `**` is anything |
| `concurrency` | required | This group's maximum |
| `retry-id` | the controller's | Retry this group's jobs differently |
| `params` | unset | Named values for this group's jobs; override the global `params` of the same name |
| `args` | unset | Extra arguments added to the command for this group's jobs, as an array |

- A group's limit is a **maximum**, not a reservation. If `video` is idle, its share
  is not held back; others may use it, up to the overall `concurrency`.
- **An input may match exactly one group.** Order in the file never matters. An
  input that matches two groups is an error naming both, so overlaps are found
  instead of silently resolved.
- **No match:** the input goes to `default-group` if set. Otherwise it is an
  error. With inputs known up front (`:::`, `--from`), all inputs are checked
  before anything runs, and the tool exits `2` naming the input. With stdin, that
  one input fails and is not run.
- Without groups there is just the overall `concurrency`. To make groups fully
  independent, set `concurrency` to at least their sum.
- `--dry-run` shows the group each command would run in.

**One command, different values per group.** Groups can change what the command
receives without repeating it:

```toml
[params]
crf = "23"

[rate-controller]
command = ["ffmpeg", "-i", "{}", "-crf", "{crf}", "out/{name}.mkv"]

[rate-controller.groups.video]
match       = ["**/*.mov"]
concurrency = 2
params      = { crf = "18" }            # video uses crf 18
args        = ["-preset", "slow"]       # and gets these arguments appended

[rate-controller.groups.image]
match       = ["**/*.jpg"]
concurrency = 6                         # uses crf 23, no extra arguments
```

The arguments of one job are assembled in this order: `command` from config, the
group's `args`, the extra arguments after `--` on the command line, and then the
input if the command has no placeholder. `{name}`-style placeholders work inside
`args` and `params` values, and `--param` on the command line still beats a group's
`params`.

### Waiting holds no slot

A job that is waiting out a retry delay gives up its slot, including its shared
slot ([D-013](../docs/decisions.md#d-013-a-retrying-job-releases-its-concurrency-slot-during-backoff)).

## `[async-accumulator]`

Used by `limitful batch`: collect inputs, wait for quiet, run one command.

| Key | Default | Meaning |
| --- | --- | --- |
| `watch` | unset | Globs of changed files to collect. Without it, inputs are stdin lines |
| `window` | `"200ms"` | Quiet time after the last input; when it passes, the batch runs |
| `max` | `1000` | Run as soon as this many distinct inputs are waiting |
| `command` | unset | Command array. Tokens after `--` are appended to it |
| `retry-id` | unset | Retry a failed batch with this `[[retry]]` entry |
| `sync-id` | unset | At most one PC runs a batch at a time across this sync |

`sync-id` is the only coordination the library defines for an accumulator: it
coordinates **which instance owns a batch invocation**, and never moves inputs
between PCs ([synchronization-provider.md](../docs/utilities/synchronization-provider.md#asyncaccumulator)).
Each PC still batches its own changes. It is useful for "only one machine
deploys at a time".

## `[[retry]]`

The library's [RetryDecorator](../docs/utilities/retry-decorator.md), keeping its
vocabulary: the budget is **attempts**, and it includes the first run
([D-010](../docs/decisions.md#d-010-the-retry-budget-is-named-attempts-and-includes-the-initial-execution)).

```toml
[[retry]]
id        = "patient"
attempts  = 5
delay     = "1s"
backoff   = "exponential"     # 1s, 2s, 4s, 8s
retry-on  = [1, 75]           # only these exit codes are worth retrying
```

| Key | Default | Meaning |
| --- | --- | --- |
| `id` | required if anything refers to it | Name used by `retry-id` and `--retry-id`. Letters, digits, `_` and `-` only (ids and group names appear in environment variable names) |
| `attempts` | `1` | Total runs per command, first run included |
| `delay` | unset | Wait before the next attempt |
| `backoff` | `"fixed"` | `fixed` waits `delay` every time. `exponential` doubles it each attempt and adds random jitter, and **requires `delay`** to start from |
| `max-delay` | unset | Upper bound for `exponential` |
| `retry-on` | any non-zero | Exit codes worth retrying; any other failure is final |

Flags `--attempts`, `--delay`, `--backoff`, `--max-delay` and `--retry-on`
override the attached entry for one run, or make an anonymous one when nothing is
attached.

```sh
limitful each --retry-id patient -- ./flaky {} ::: a b c
limitful each --attempts 3 -- curl -fsS {} ::: a b c       # no entry needed
```

Behavior, all from the library contract:

- **A timeout counts as a failure** and is retried like one. `timeout` applies
  to each attempt, not to the whole retry sequence.
- **Ctrl+C is never retried** and cancels a pending delay.
- **Output:** every failed attempt is printed, labeled `attempt 2/3`. The summary
  counts commands, not attempts. A command that failed all attempts reports the
  last attempt's exit code.
- `delay` has no default on purpose; no figure has been chosen as a library
  default ([S-002](../docs/decisions.md#s-002-100-ms-as-the-default-retry-delay)).
- A retry entry has no `sync-id`: there is nothing to share between PCs.

## `[[sync]]`

Without a sync, limits apply to this process only. A **sync** is a named
connection to Redis plus a shared-limit name. The `id` is mandatory; entities
attach to it with `sync-id`.

```toml
[[sync]]
id      = "lan"
backend = "redis"
url     = "${LAN_REDIS_URL}"           # e.g. redis://:***@10.0.0.5:6379/0
key     = "team/nightly"               # same key = same shared limit
mode    = "accurate"                   # or "loose"

[[sync]]
id      = "cloud"
backend = "redis"
url     = "${CLOUD_REDIS_URL}"
key     = "acme/deploy-lock"
```

```sh
# on every PC (each has its own LAN_REDIS_URL)
limitful each --from my-inputs.txt -- ./process {}
```

| Key | Default | Meaning |
| --- | --- | --- |
| `id` | **required**, unique | Name used by `sync-id` and `--sync-id`. Letters, digits, `_` and `-` only (ids and group names appear in environment variable names) |
| `backend` | required | `"redis"` (the only backend in v1) |
| `url` | required | Connection string; use `${...}` |
| `key` | required | Name of the shared limits. Machines with different keys do not affect each other |
| `mode` | `"accurate"` | `accurate`: each start asks Redis, and the total never exceeds the limit (one round trip per start and one per finish). `loose`: each machine enforces `limit ÷ live machines` locally with no per-job Redis call |

Rules:

- **Several syncs are fine** (`lan` for the rate controller, `cloud` for the
  accumulator, as above), and they are independent: `lan` being down does not
  affect `cloud`.
- **One sync per entity.** A rate controller and all its groups use the
  controller's `sync-id`. The library checks a group's limit and the overall
  ceiling together in one atomic operation, so they cannot live in different
  syncs (see [open question 5](#open-questions)).
- What a rate controller shares through a sync: `concurrency` and `rate`. In
  `accurate` mode both are exact across all PCs; in `loose` mode each PC enforces
  `limit ÷ live machines`.
- A sync that nothing refers to prints a warning (it may be used by a profile).
- In a profile, `[[profiles.ci.sync]]` with the same `id` overrides single keys
  (for example `key`).

This maps to the library's `RedisSynchronization` and `LooseRedisSynchronization`
([synchronization-provider.md](../docs/utilities/synchronization-provider.md),
[redis-synchronization.md](../docs/subsystems/redis-synchronization.md)); behavior
and tests are inherited from there, not redefined here.

**Every PC does its own work.** The shared limit is a permission gate, not a
dispatcher. There is no coordinator machine and no work is sent between PCs: each
PC runs the commands for its own inputs, on its own CPU, and only asks Redis
"may I start one more?" before each start.

What is shared and what is not:

- **Shared:** the limits (`concurrency`, `rate`, group limits). Each machine still
  decides which of *its own* commands to start next.
- **Not shared:** the queue. `each` does not hand one machine's inputs to another.
- **Crashed machine:** its slots are released by Redis peer liveness checks, so a
  dead PC does not hold the limit.
- **Redis unreachable:** the tool keeps running on its last known share and does
  not stop (library rule
  [D-199](../docs/decisions.md#d-199-losing-the-synchronization-backend-never-stops-the-application)).
  During an outage the total can therefore exceed the limit; a warning is
  printed once.
- `limitful config` shows each sync's `id`, `key` and `mode`; never the `url`.

### Seeing the shared limit

```sh
limitful status                 # shows every sync of the selected profile
limitful status --profile ci
```

```text
sync lan   key: team/nightly   mode: accurate   limit: 8   in use: 5
  group video    2 of 2
  group other    0 of 2
  pc-studio   3 running   oldest 4m12s
  pc-laptop   2 running   oldest 0m41s
  pc-nas      0 running   (live, last seen 2s ago)
sync cloud key: acme/deploy-lock   mode: accurate   held by: pc-studio (1m05s)
```

It only reads Redis. It is for answering "why is nothing starting?" Exit `0` if
it could read Redis, `2` with no sync configured, `1` if Redis is
unreachable. In `loose` mode there are no per-job claims, so it shows each live
machine and its share (`limit ÷ machines`) instead of running counts. The
`url` is never printed.

Other lines it can print:

| Line | Meaning |
| --- | --- |
| `held by: nobody` | A batch sync that no machine holds right now |
| `limit: not recorded yet` | Nothing has started through this `key` yet, so no limit is known |
| `(no heartbeat)` after a machine | It still holds claims but has stopped sending heartbeats; Redis releases them when it prunes it (a machine is dead after 20 s without its 5 s heartbeat) |
| `unreachable: <reason>` | Redis could not be read for this sync. The reason is only the kind of failure (`connection refused`, `timed out`, `authentication failed`, `host not found`, `connection lost`, `invalid url`), never an address. The other syncs are still shown, and the exit code is `1` |
| `(url not set on this machine)` | The sync's `${...}` url or key is not set here. It is not contacted; if no sync could be read, the exit code is `2` |
| `machines: N` after a `loose` sync's limit | How many machines are live |
| `share K` after a machine in `loose` mode | That machine's part of the limit; the shares add up to the limit |
| `group <name>    limit N` in `loose` mode | The group's limit (there are no running counts in loose mode) |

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
- `env-file = ".env"` (or a list) loads `KEY=value` files first (`#` comments,
  quotes and an `export` prefix are understood; there is no `${...}` inside the
  file). Real environment variables win over file values, and later files win
  over earlier ones. A listed file that does not exist is a configuration error.
  The variables are used for `${...}` injection only; they are **not** added to
  the environment of the commands that run (only `env` is).
- A `[[sync]]` that nothing refers to is not expanded strictly: an unset variable
  in it only produces a warning.
- `limitful config` shows the *reference* (`${LIMITFUL_REDIS_URL}`), never the
  resolved value, so pasting its output into a chat or issue does not leak a secret.

The same injection applies to the commands that run. `env` sets variables in
every spawned process, and each job also gets `LIMITFUL_INPUT` (its input, for `each`) or
`LIMITFUL_FILES` (newline-separated, for `batch`):

```toml
env-file = ".env"

[env]
NODE_ENV = "production"
API_TOKEN = "${API_TOKEN}"        # pass one variable through explicitly

[profiles.api.env]
API_BASE = "${API_BASE:-https://api.example.com}"
```

Spawned commands inherit the parent environment as usual; `env` adds to it.

## Precedence

Highest wins:

1. Command-line flags
2. Environment: `LIMITFUL_PROFILE`, and one variable per key, named from its path in upper snake case (`LIMITFUL_RATE_CONTROLLER_CONCURRENCY`, `LIMITFUL_TIMEOUT`). Entries with an id put the id in the name: `LIMITFUL_SYNC_LAN_URL`, `LIMITFUL_RETRY_PATIENT_ATTEMPTS`
3. The selected profile (after resolving `extends`)
4. The project `limitful.toml`
5. The per-user `limitful.toml`
6. Built-in defaults above

Details of the environment layer: a value is converted to the key's type
(integers, `true`/`false`, comma-separated lists for `watch`, `match`,
`retry-on` and `env-file`), an empty variable is ignored, and `command` and
`args` cannot be set this way. Other `LIMITFUL_*` variables are not read.
`LIMITFUL_PARAM_<NAME>` sets the parameter `<NAME>` (spelled as in the file, else
in lower case) and ranks above a group's `params`
([params](#params)). `LIMITFUL_SYNC_<ID>_URL` (with `_KEY`, and optionally
`_BACKEND`, `_MODE`) creates that sync when `limitful.toml` has none with that
id; `key` is still required. A profile's own entries and the per-user file's
profiles are visible from the project file, and the project wins when both
define the same profile name.

## Exit codes

| Code | Meaning |
| --- | --- |
| `0` | Every command succeeded |
| `1` | At least one command failed after all its attempts (`each`, `batch`; `retry` returns the command's own code, see above) |
| `2` | Usage or configuration error; nothing was run |
| `130` | Interrupted (Ctrl+C) |

On Ctrl+C, running commands are sent a terminate signal (Windows: the process
tree is terminated), queued commands are discarded, and a one-line summary is
printed (`3 done, 1 running, 6 not started`).

Without `keep-going`, the first failure stops launching new commands;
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

- For `batch`: per-input outcomes, ignore lists, weights, and sharing inputs between PCs.
- A different sync per group inside one rate controller.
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
| 5 | A different sync per group would need the library to support one controller talking to several backends; today a group and the ceiling are checked in one atomic operation. Accept one sync per rate controller, or change the library? | Accept for v1 |
| 6 | Should a group match on something other than the raw input text, such as the host of a URL (`host = "api.github.com"`)? Globs on the text work but are clumsy for URLs | Keep globs in v1 |
| 7 | `limitful status` needs each claim to carry the `machine` name and a start time. The library's claim format does not define that yet; does the Redis spec gain an optional claim label? | Yes, as an optional field |
| 8 | Should `LIMITFUL_SYNC_LAN_URL` alone (no `[[sync]]` entry) be enough to create that sync, so a machine opts in just by setting the variable? | Yes, but `key` is still required |
| 9 | `sync-id` on `[async-accumulator]` means "one PC runs a batch at a time". Is that the behavior wanted, and does the library spec define it enough? | Yes; needs a line in the library spec |
| 10 | Should a group also set its own `command` and `timeout`? Groups already have `params` and `args`, which cover most of it | Not in v1 |
| 11 | xargs has no fields and no CSV rules. We support xargs quoting (`--words`, `--sep words`) but not CSV quoting (`"a,b",c`). Is that enough? | Yes |
| 12 | Should this live under `typescript/` with the npm workspaces, or stay a top-level `cmd/`? | Top-level `cmd/`, joined to the npm workspace |
