# Gates: Limitful Rust v1

Run from `rust/` (for example with the repository's `get-the-job-done` checker and a long `--timeout`).
`CARGO` may name a wrapper script; it defaults to `cargo`. Lints and rustdoc use 1.101.0, the stable
toolchain CI had when these gates were written; the MSRV of `limitful` is 1.86.

- [ ] Formatting is clean
      CHECK: cargo +1.101.0 fmt --all --check
- [ ] Clippy reports nothing with warnings denied
      CHECK: ${CARGO:-cargo} +1.101.0 clippy --workspace --all-targets --all-features --locked -- -D warnings
- [ ] Every test and doc test passes
      CHECK: ${CARGO:-cargo} test --workspace --all-features --locked
- [ ] Rustdoc builds without warnings
      CHECK: RUSTDOCFLAGS="-D warnings" ${CARGO:-cargo} +1.101.0 doc --workspace --all-features --no-deps --locked
- [ ] Core builds on its declared MSRV
      CHECK: ${CARGO:-cargo} +1.86 check -p limitful --all-features --locked
- [ ] Core packages for crates.io
      CHECK: ${CARGO:-cargo} publish -p limitful --dry-run --locked
- [ ] The three v1 adapter crates are workspace members
      CHECK: for c in limitful-tower limitful-telemetry limitful-opentelemetry; do ${CARGO:-cargo} pkgid -p "$c" || exit 1; done
- [ ] Line coverage of the workspace is at least 80%
      CHECK: ${CARGO:-cargo} llvm-cov --workspace --all-features --locked --fail-under-lines 80
- [ ] Core never listens for process signals (owner decision, 2027-01-02)
      CHECK: ! grep -rnE 'tokio::signal|signal_hook|ctrlc|"signal"' main/src main/Cargo.toml
- [ ] No placeholder and no silenced dead code is left in library sources
      CHECK: ! grep -rnE 'todo!\(|unimplemented!\(|(expect|allow)\(dead_code' --include='*.rs' */src
- [ ] No test is ignored
      CHECK: ! grep -rnE '#\[ignore' --include='*.rs' --exclude-dir=target .
- [ ] The crate README describes the library, not a scaffold
      CHECK: ! grep -n 'scaffold' main/README.md
- [ ] No private path reached the branch
      CHECK: ! git diff origin/feature/csharp-rate-control...HEAD | grep -nE '^\+.*(C:[\\/]+Users|/ro[o]t/|/home/[a-z]+/)'
