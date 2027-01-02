# Python v1 example check

```sh
docs/python/v1/_dx-harness/check.sh
```

Run that path from the worktree root, or use its absolute path from anywhere.
Requires `uv` and a POSIX shell. The first run creates a local CPython 3.11
`.venv` and installs Pyright and the actual integration libraries from
`requirements.txt`. Pyright needs Node (its launcher can provision it).
No global Python selection, activation, running backend or Limitful install is needed.

`check.py` reads only `../*.md`. Each `python` fence becomes a separate
`build/examples/<page>_<opening-line>.py`, without dedenting, implicit imports,
shared context or wrappers. Only an immediately preceding `<!-- dx: fragment -->`
skips a Python unit. Other languages, including `pyi` and `toml`, don't count.
`build/examples` is regenerated; `build/pyright.json` is the raw strict report.
Diagnostics point to the source page, original line, heading and opening fence.

CPython `compileall` and strict Pyright check the examples, `limitful/`, the
checker and `newcomer/` (every round's programs: `newcomer/*.py` and
`newcomer/round2/*.py`). `ruff format --check` and `ruff check` (ruff 0.15.9,
the repository's own `python/main/pyproject.toml` rules, `limitful` first-party)
check every extracted example: a block that is not formatter-clean or lint-clean
fails exactly like a type error. The summary `checked=N passed=P failed=F skipped=S`
counts **documentation blocks only**: `N = P + F`; multiple diagnostics fail a
block once. Support-file failures also make the command fail, without inflating
the example counts. To isolate support checks after setup, from this directory:

```sh
.venv/bin/python -m compileall -q check.py limitful newcomer
.venv/bin/pyright --project . check.py limitful newcomer
```

**Negative controls** (round 2). Compiling the published examples proves only
that the stub accepts what the docs show; `negative/controls.py` proves it
rejects what the docs say cannot be written (an accumulator without
`max_batch_size` or `accumulation_interval`, `cost` on a rate controller, a
coroutine object or job kwargs passed to `run`, a public `GroupConfig(...)`
instead of `GroupConfig.rate`/`.throughput`, either of those without
`max_queued`, a retry with both `delay` and `backoff`, a wrapper with both
`deduplicate_by` and `share_job_by`, `graceful_shutdown_period` anywhere but a
controller's constructor, a `maximum` on an adaptive policy or a policy without
`nominal` or `check`, misuse of
`limitful.sync.LoopThread`, `map` on a throughput controller without
`max_pending`, an unchecked `None` from `estimated_start_at()`, ...). Every
line marked `# expect-error` (56 today) must fail strict Pyright and no other
line may.
Unmarked lines prove the opposite: a controller or a static group without
`max_queued` (D-240) and `limitful.retry()` with no arguments (D-249) must be
accepted. The file is type-checked on its own, outside the
main `include`, and the run prints
`negative-controls=N rejected=R accepted=A stray=S`; `accepted` or
`stray` above zero fails the command. Ruff is deliberately not run on it.

The ruff gate was proven in round 2 by appending a badly formatted block to a
page: the run reported `not ruff-format clean` and `I001`, counted `failed=1`
and exited 1; the page was then reverted byte-identical.

`wrap` is modeled with one overload for `deduplicate_by` and one for
`share_job_by`, so the type checker rejects both together. Passing both `delay`
and `backoff` to `retry` is rejected the same way.

This is a type model, **not** a scheduler. No example is executed. The newcomer
programs exercise cancellable HTTP GETs, transactional SQLite batches and
per-tenant windows with stdlib logging; `newcomer/round2/` is a second set
written from the current docs, including `sync_day_one.py`, a non-async script
whose worker threads share one limit through anyio's `BlockingPortal`
(`sync.md`). Their URLs are illustrative.

## How the proposal was interpreted

- README and `controller.md` take precedence. `Controller` is the printed
  borrowed-gate protocol (`name` and `run` only); both ungrouped controllers
  must satisfy it structurally. Concrete queries take their page's job options;
  only throughput and dynamic groups accept `cost`. Grouped calls require a
  group; `map` is limited to the two peers per PY-022.
- An unset execution timeout is `None` in signatures, which means no execution
  timeout (D-240). `max_queued` defaults to 1024 (D-240), except in
  `GroupConfig.rate` and `GroupConfig.throughput`, which require it (D-246).
  Since round 2 the
  pages publish the shapes the first stub had to infer: the provider contract
  (`ClaimIdentity`, `SynchronizationClaim`, `GrantedClaim`,
  `DeniedClaim(retry, retry_in)`, `wait_changed()`, `status()`) in
  `synchronization-provider.md`, the quota values and `QuotaSnapshot` in
  `throughput-controller.md`, `Compensation`/`AffectedItem` in
  `async-accumulator.md`, and `map`'s per-controller `max_pending` in
  `controller.md`. Snapshot shapes a page does not list stay private.
- Frozen dataclasses model data, protocols model extension seams. Operations
  raise `NotImplementedError`; overload implementation signatures are not public
  call alternatives. The stub checks the proposed API, not the repository's
  separate Python implementation. It cannot establish timing, delivery,
  cancellation, exception provenance or resource ownership.
