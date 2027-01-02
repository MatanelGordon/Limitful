#!/usr/bin/env bash
# Checks every ```go block in docs/go/v1/*.md against the library in go/ and runs
# the blocks that are tests.
# Usage: docs/go/v1/_dx-harness/check.sh   (works from any directory)
set -euo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
docs="$(cd "$here/.." && pwd)"

export GOTOOLCHAIN=go1.27.5
export GOWORK=off
export GOFLAGS=-mod=readonly

cd "$here"
gofmt_bin="$(go env GOROOT)/bin/gofmt"

# Sanity: the harness itself must build and be gofmt-clean.
unformatted="$("$gofmt_bin" -l stub tools testdata)"
if [[ -n "$unformatted" ]]; then
	echo "FAIL harness sources need gofmt:"
	echo "$unformatted"
	exit 1
fi
go vet github.com/MatanelGordon/Limitful/go/redis ./tools/...

# Self-test: the pipeline must reject a known-bad fixture (tools/dxcheck/testdata).
DXCHECK_GOFMT="$gofmt_bin" go test -count=1 ./tools/dxcheck

exec go run ./tools/dxcheck \
	-docs "$docs" \
	-tests testdata \
	-gen "$here/gen" \
	-gofmt "$gofmt_bin" \
	-newcomer newcomer
