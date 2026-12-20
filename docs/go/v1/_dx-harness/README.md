# Go v1 DX harness

```sh
docs/go/v1/_dx-harness/check.sh
```

Runs from any directory. It extracts every fenced `go` block from
`docs/go/v1/*.md` (including the review), writes each block **unchanged** to its own package under
`gen/`, and checks it against a stub of the documented API. The last line is
`checked=<n> passed=<n> failed=<n> skipped=<n>`; the script exits non-zero if
any block or newcomer program fails.

## What a block must pass

1. **gofmt** — `gofmt -l` from the go1.27.5 GOROOT on the raw block. No
   autoformatting, no `goimports`, no skipping: a block must be a complete,
   gofmt-clean file.
2. **go vet** — type-checks the package with the go1.27.5 toolchain. Blocks
   that declare `Test*`, `Example*`, `Benchmark*` or `Fuzz*` are written as
   `block_test.go`, so vet's `tests` analyzer also checks them.
3. **Example output** — a block that does not import Limitful and contains
   `// Output:` is run with `go test -run '^Example'`.
4. **Required settings** — `tools/dxcheck/required.go` parses every block
   (except the historical code in `dx-review.md`) and every newcomer program,
   and fails any construction that omits a setting whose portable default is
   `Undecided` (GO-004): `WithMaxQueued` on every queue owner and dynamic
   child, `Group.MaxQueued` on static groups, batch size, accumulation
   interval and over-max policy on the accumulators, and attempts plus a
   delay or backoff on `Retry`, `RetryDo` and `DeferredRetryQueue`. The stub
   cannot express a required variadic option in the type system, so this is
   where the "no hidden default" rule is enforced.

A block whose fence is directly preceded by `<!-- dx: fragment -->` is skipped
and counted in `skipped`.

Informational (not counted): every passing block is re-checked with the
**go1.26.12** toolchain in a throwaway `go 1.26.0` module, so both the 1.26
language and the 1.26 standard library are enforced. Only blocks that need
1.27 are listed. Today that is the rejected GO-009 option C (generic method).

The script also gofmt-checks and vets the stubs, the extractor and
`newcomer/`, and runs a self-test (`tools/dxcheck/testdata/fixture.md`) that
proves the pipeline rejects a gofmt failure, a type error, a wrong example
output and a missing required setting, and skips a marked fragment.

## Layout

| Path | Purpose |
| --- | --- |
| `check.sh` | Entry point (forces `GOTOOLCHAIN=go1.27.5`, `GOWORK=off`, `-mod=readonly`) |
| `go.mod`, `go.sum` | Harness module (`go 1.27.0`). Real third-party modules: go-redis v9, grpc, conc, x/sync, client_golang, otel |
| `stub/limitful` | Module `github.com/MatanelGordon/Limitful/go` (`go 1.26.0`): every documented type, function, option, error and event; bodies `panic("unimplemented")`. Includes the `limitfultest` package (`ManualClock`) |
| `stub/redis`, `stub/opentelemetry`, `stub/grpc`, `stub/prometheus` | The separate adapter modules from GO-016 |
| `tools/dxcheck` | Extractor and checker, with its self-test |
| `tools/deps` | Blank imports that pin the real third-party modules in `go.mod` |
| `newcomer/` | Round-1 programs (`flakyhttp`, `batchinsert`, `tenants`), updated by the author to the current API, plus `round2/` with the three programs the round-2 tester wrote from the docs alone (see `dx-review.md`). Both trees are gofmt-checked, vetted and run through the required-settings check |
| `gen/` | Generated, git-ignored |

## Stub rules

- The stub follows the docs exactly. Where pages disagree, the README and
  `controller.md` win and the disagreement is a finding in `dx-review.md`.
- The stub must not be more permissive than the options tables. Round 2
  removed `WithObserver` from `Retry`/`RetryDo` (no table grants it); an
  option an example uses that its page's table omits is a finding, not a
  reason to widen the stub.
- Options are sealed per utility. Typed batch hooks preserve the input and
  output parameters independently of reusable options (S9).
- Snapshot types match the owner table in `observability.md` (S6).

The harness proves signatures, not behavior. It cannot establish scheduling,
cancellation or timing semantics.

## Maintenance

Do not run `go mod tidy` without `gen/` present unless `tools/deps` lists
every third-party package the docs import. To refresh dependencies:

```sh
cd docs/go/v1/_dx-harness
GOTOOLCHAIN=go1.27.5 GOWORK=off go run ./tools/dxcheck -docs .. -gen ./gen -lang126=false
GOTOOLCHAIN=go1.27.5 GOWORK=off go mod tidy
```
