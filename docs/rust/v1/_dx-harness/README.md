# Rust v1 documentation type check

Run **`docs/rust/v1/_dx-harness/check.sh`** from the repository root, or invoke
the script by its absolute path from any directory. Requires Python 3.10+,
Cargo and a recent stable Rust with edition 2024. Tested with 1.100.0:
`rustup toolchain install 1.100.0 --profile minimal` if needed. The script
prefers that installed toolchain unless `RUSTUP_TOOLCHAIN` is set; otherwise
it uses Cargo on PATH. It does not change the default. The integration
dependencies have their own MSRVs; this isn't a test of core on 1.86.

`check.py` extracts every Rust fence in the parent directory's `*.md`
(including the review). Only a directly preceding `<!-- dx: fragment -->`
skips one, and every skipped block is listed on stderr. A Rust fence the
extractor would not see fails the run: one written `rs` or `Rust`, one inside
a quote, and one indented four columns or more. Write it as `rust`, at the
left margin. No imports, wrappers, or application fixtures are added. Under
`examples/` each main is an executable target; under `tests/` each other
block is a separate integration test crate so Cargo checks test bodies too.
`dx_*.rs` files there are generated and replaced on the next run.
`cargo check --all-targets --keep-going` also checks the three `newcomer/`
programs and the three round-2 programs under `newcomer/round2/`
(`round2_http`, `round2_inserts`, `round2_tenants`), written from the docs
alone by the round-2 tester. Every extracted block must also be formatter-clean: the script
runs `rustfmt --check --edition 2024` over the generated files and counts an
unformatted block as failed, naming its page and line. The summary counts **documentation blocks only**. Errors include
page, fence line, heading and rustc diagnostics. Missing artifacts, Cargo
failures (including newcomer errors), and empty input fail the command.
Run `python3 -m unittest -v test_check` here for a real failing/passing
fixture, an unformatted-block fixture, fragment parser checks, the fences that
must fail, and page tests that fail or hang in the real mode.

This is **not** an implementation. Do not run the examples or tests as
behavioral tests. The `limitful` and five adapter libraries are proposal-only
stubs (`limitful-telemetry` merges the former `limitful-tracing` and
`limitful-metrics`, RS-022). All third-party dependencies are real, including
`asyncband`, which only `building-blocks.md` uses: it is private to core
(RS-020). Cargo uses the combined
dependency set, not just the README install snippet. Type checking cannot
prove scheduling, error disposition, cancellation, or shutdown behavior.

Where prose is incomplete, README/controller win, followed by the owning
page and RS records. Inferred types include builder names,
opaque IDs, event field widths (`usize` counts, `u32` policy
capacities), `adjust_quota`'s signed delta, an async `flush` barrier, and
boxed compensation failures. `Clock` uses RS-015; `CancellationToken` is
tokio-util's type. `RedisAdapter` is a marker pending a method contract;
the documented `fred` feature is modeled using `fred::clients::Client`.
Round 2 corrected three guesses: the metrics and
OpenTelemetry listeners return `impl Fn(&ControllerEvent)` (a bare
`fn` pointer cannot carry the documented component label or meter), the reqwest
`Rejected` carries the `limitful::Error<Infallible>` it wraps, and
`InMemorySynchronization` has the `close`/`closed` the provider table lists.
Rejected DR alternatives are not public API.

## Against the real crates: `check.sh --real`

`check.sh --real` compiles the same examples against the crates in `rust/`
instead of the stubs, from the `real/` package, and runs the tests among them.
It proves that the v1 pages and the published API agree, and that the tests
shown on the pages pass.

- A block without a `main` that holds a `#[test]` or `#[tokio::test]` is run
  with `cargo test`. A failing test fails its block, and tests that have not
  ended after 300 seconds are stopped and fail the run. The line
  `tests: blocks=.. passed=.. failed=..` counts them, before the summary.
- A block with a `main` is compiled and never run.
- Pages about later releases are left out: `adaptive-capacity-policy.md`,
  `probe.md`, `synchronization-provider.md` and `redis-synchronization.md`,
  and the two historical reviews, `dx-review.md` and `research.md`. Only the
  stubs can carry them.
- An example of a later API on a v1 page gets `<!-- dx: after-v1 -->` on the
  line directly before its fence. The real mode skips it and the stub mode
  still checks it.
- `real/Cargo.toml` names `limitful` and its adapter crates by path, and the
  third-party crates the examples use. Add a crate there when a v1 example
  needs one.

Both modes must pass. CI runs `test_check` and the real mode in the
`docs-examples` job of `ci-rust.yml`. The stub mode is run by hand. It stays,
because the stubs are the only place where the later APIs are type checked.
