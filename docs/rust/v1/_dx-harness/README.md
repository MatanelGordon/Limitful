# Rust v1 documentation type check

Run **`docs/rust/v1/_dx-harness/check.sh`** from the repository root, or invoke
the script by its absolute path from any directory. Requires Python 3.10+,
Cargo and a recent stable Rust with edition 2024. Tested with 1.100.0:
`rustup toolchain install 1.100.0 --profile minimal` if needed. The script
prefers that installed toolchain unless `RUSTUP_TOOLCHAIN` is set; otherwise
it uses Cargo on PATH. It does not change the default. The integration
dependencies have their own MSRVs; this isn't a test of core on 1.85.

`check.py` extracts every Rust fence in the parent directory's `*.md`
(including the review). Only a directly preceding `<!-- dx: fragment -->`
skips one. No imports, wrappers, or application fixtures are added. Under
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
fixture, an unformatted-block fixture, and fragment parser checks.

This is **not** an implementation. Do not run the examples or tests as
behavioral tests. The `limitful` and six adapter libraries are proposal-only
stubs. All third-party dependencies are real. Cargo uses the combined
dependency set, not just the README install snippet. Type checking cannot
prove scheduling, error disposition, cancellation, or shutdown behavior.

Where prose is incomplete, README/controller win, followed by the owning
page and RS records. Inferred types include builder names, the intermediate
retry state, opaque IDs, event field widths (`usize` counts, `u32` policy
capacities), `adjust_quota`'s signed delta, an async `flush` barrier, and
boxed compensation failures. `Clock` uses RS-015; `CancellationToken` is
tokio-util's type. `RedisAdapter` is a marker pending a method contract;
the documented `fred` feature is modeled using `fred::clients::Client`.
Round 2 corrected three guesses: the `limitful-metrics` and
`limitful-opentelemetry` listeners return `impl Fn(&ControllerEvent)` (a bare
`fn` pointer cannot carry the documented component label or meter), the reqwest
`Rejected` carries the `limitful::Error<Infallible>` it wraps, and
`InMemorySynchronization` has the `close`/`closed` the provider table lists.
Rejected DR alternatives are not public API.
