# Round 1: Test docs/rust/v1

Run from the repository root. A failing *example* is a finding, not grounds
to change the example or weaken the stub.

- [x] The extractor recognizes only adjacent fragment markers and reports compiler failures
      CHECK: cd docs/rust/v1/_dx-harness && python3 -m unittest -v test_check
      EVIDENCE: 2026-12-19, two tests passed, including a real E0308 and a subsequent clean run.
- [x] Every independent example is accounted for when launched outside the harness
      CHECK: docs/rust/v1/_dx-harness/check.sh
      EVIDENCE: 2026-12-19, exit 0, checked=172 passed=172 failed=0 skipped=37.
- [x] All three newcomer programs type-check independently
      CHECK: cd docs/rust/v1/_dx-harness && cargo +1.100.0 check --example http --example inserts --example tenants
      EVIDENCE: 2026-12-19, exit 0, three example artifacts.
- [x] The review contains one Round 1 and records the checked totals
      CHECK: cd docs/rust/v1 && test "$(grep -c '^## Round 1 ' dx-review.md)" = 1 && grep '^Harness: .*checked=172 .*skipped=37' dx-review.md
      EVIDENCE: 2026-12-19, exit 0, one matching section and summary.

# Round 2 (author): formatting is part of the compile gate

- [x] An unformatted but compiling block fails the harness
      CHECK: cd docs/rust/v1/_dx-harness && python3 -m unittest -v test_check
      EVIDENCE: 2026-12-19, three tests passed, including test_a_compiling_but_unformatted_block_fails.
- [x] Every extracted example compiles and is rustfmt-clean
      CHECK: docs/rust/v1/_dx-harness/check.sh
      EVIDENCE: 2026-12-19 (author, after DX round 2), exit 0, checked=186 passed=186 failed=0 skipped=39.

# Round 2 (tester): independent re-verification

- [x] The rustfmt gate is real on the live harness, not only in the unit test
      CHECK: append a compiling but unformatted ```rust block to README.md, run docs/rust/v1/_dx-harness/check.sh, then `git checkout -- docs/rust/v1/README.md`
      EVIDENCE: 2026-12-19, exit 1, checked=181 passed=180 failed=1 skipped=37, stderr named `README.md:430 ... not rustfmt-clean`; page reverted, tree clean.
- [x] Every option named in an "Options and defaults" table exists on the stub with that name
      CHECK: scratch script comparing first-column names of every option table against stub `fn`/field names (see dx-review.md Round 2)
      EVIDENCE: 2026-12-19, no drift; only false positives (tokio-stream `chunks_timeout`, Effect `Schedule`/`TestClock`, a brace shorthand).
- [x] The three round-2 newcomer programs type-check and are rustfmt-clean
      CHECK: cd docs/rust/v1/_dx-harness && cargo +1.100.0 check --example round2_http --example round2_inserts --example round2_tenants && rustfmt --check --edition 2024 newcomer/round2/*.rs
      EVIDENCE: 2026-12-19, both exit 0.
- [x] The full harness is green with the round-2 programs registered
      CHECK: docs/rust/v1/_dx-harness/check.sh
      EVIDENCE: 2026-12-19, exit 0, checked=180 passed=180 failed=0 skipped=37.
