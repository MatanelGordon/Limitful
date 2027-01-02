# Go v1 DX harness

```sh
docs/go/v1/_dx-harness/check.sh
```

Runs from any directory. It extracts every fenced `go` block from
`docs/go/v1/*.md` (including the review), writes each block **unchanged** to its own package under
`gen/`, and checks it against the library in [`go/`](../../../../go). The last line is
`checked=<n> passed=<n> failed=<n> skipped=<n>`; the script exits non-zero if
any block or newcomer program fails.

## What a block must pass

1. **gofmt** — `gofmt -l` from the go1.27.5 GOROOT on the raw block. No
   autoformatting, no `goimports`, no skipping: a block must be a complete,
   gofmt-clean file.
2. **go vet** — type-checks the package with the go1.27.5 toolchain. Blocks
   that declare `Test*`, `Example*`, `Benchmark*` or `Fuzz*` are written as
   `block_test.go`, so vet's `tests` analyzer also checks them.
3. **go test** — a block that is a test, or prints a documented output
   (`// Output:`), is run. So is a block that names a test from `testdata/`.

Required settings need no check of their own: every setting without a
default is a positional parameter (GO-004), so a missing one fails go vet.

A comment directly before the fence says more about a block. Commas separate
several directives, as in `<!-- dx: uses joined, test grpc_local -->`:

| Directive | Meaning |
| --- | --- |
| `fragment` | Not a whole file: skipped, and counted in `skipped` |
| `helper NAME` | Defines a helper |
| `uses NAME` | Checked with a copy of that helper in its package. For a page that calls a helper which another page shows in full; link to that page in the text |
| `test NAME` | Run with `testdata/NAME_test.go` in its package. For a recipe whose behavior matters but whose test would only distract the reader |

Informational (not counted): every passing block is vetted again with the
**go1.26.12** toolchain and the 1.26 language version, the oldest that the
library supports. Only blocks that need 1.27 are listed. Today that is the
rejected GO-009 option C (generic method).

The script also gofmt-checks and vets the extractor and `newcomer/`, and runs
a self-test (`tools/dxcheck/testdata/fixture.md`) that proves the pipeline
rejects a gofmt failure, a type error, a wrong example output and a failing
test, and skips a marked fragment.

## Pending tests

`pending.txt` names the tests on the pages whose behavior `go/` does not have
yet. They are type-checked and run like the others, but their failure only
prints a `PENDING` line. When one passes, the line says so: delete its name.
A name that no block declares is an error.

## Layout

| Path | Purpose |
| --- | --- |
| `check.sh` | Entry point (forces `GOTOOLCHAIN=go1.27.5`, `GOWORK=off`, `-mod=readonly`) |
| `go.mod`, `go.sum` | Harness module (`go 1.27.0`). Real third-party modules: go-redis v9, grpc, conc, x/sync, client_golang, otel. Every Limitful module comes from `go/` through a `replace` |
| `pending.txt` | Tests that may still fail |
| `testdata/` | The tests that blocks name |
| `tools/dxcheck` | Extractor and checker, with its self-test |
| `tools/deps` | Blank imports that pin the real third-party modules in `go.mod` |
| `newcomer/` | Round-1 programs (`flakyhttp`, `batchinsert`, `tenants`), plus `round2/` with the three programs the round-2 tester wrote from the docs alone (see `dx-review.md`). Both sets are kept up to date with the current API. Both trees are gofmt-checked and vetted |
| `gen/` | Generated, git-ignored |

## What it does not prove

A block that is not run is only type-checked: a constructor in it may still
return an error, and a sentence next to it may still be wrong. The behavior
itself is tested in `go/`.

## Maintenance

Do not run `go mod tidy` without `gen/` present unless `tools/deps` lists
every third-party package the docs import. To refresh dependencies:

```sh
cd docs/go/v1/_dx-harness
GOTOOLCHAIN=go1.27.5 GOWORK=off go run ./tools/dxcheck -docs .. -gen ./gen -lang126=false
GOTOOLCHAIN=go1.27.5 GOWORK=off go mod tidy
```
