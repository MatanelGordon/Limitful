# Gates: Limitful Go v1

Run from `go/` on a machine with a C compiler (the race detector needs one). Each claim is ticked only after a run.

- [x] Every module is formatted
      CHECK: test -z "$(gofmt -l .)"
- [x] Every module is tidy and vets cleanly
      CHECK: for m in . redis grpc opentelemetry prometheus; do (cd "$m" && go mod tidy -diff && go vet ./...) || exit 1; done
- [x] golangci-lint, staticcheck included, reports nothing
      CHECK: for m in . redis grpc opentelemetry prometheus; do (cd "$m" && golangci-lint run --config "$(git rev-parse --show-toplevel)/go/.golangci.yml" ./...) || exit 1; done
- [x] Every test passes under the race detector, in random order
      CHECK: for m in . redis grpc opentelemetry prometheus; do (cd "$m" && go test -race -shuffle=on ./...) || exit 1; done
- [x] Every module covers at least 80% of its statements
      CHECK: for m in . redis grpc opentelemetry prometheus; do (cd "$m" && go test -coverprofile=/tmp/cover.out ./... >/dev/null && go tool cover -func=/tmp/cover.out | awk '/^total:/ {sub("%","",$3); exit !($3 + 0 >= 80)}') || exit 1; done
- [x] The core module depends only on the standard library
      CHECK: ! grep -qE '^(require|replace)' go.mod
- [x] Every example in the documentation compiles against the real modules
      CHECK: ../docs/go/v1/_dx-harness/check.sh
- [x] Every Ready case of the shared matrix that applies to Go is named in a test, or listed as left out
      CHECK: ./scripts/case-ids.sh
- [x] No test is skipped, and only tests in virtual time (testing/synctest) sleep
      CHECK: ! grep -rn 't\.Skip' --include='*_test.go' . && test -z "$(grep -rl 'time\.Sleep' --include='*_test.go' . | xargs -r grep -L 'testing/synctest')"
- [x] No placeholder is left in library sources
      CHECK: ! grep -rnEi 'todo|fixme|unimplemented|not supported yet' --include='*.go' --exclude='*_test.go' .
- [x] The README describes the library, not a scaffold
      CHECK: ! grep -niE 'scaffold|not yet available' README.md doc.go
