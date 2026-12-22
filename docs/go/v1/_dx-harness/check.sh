#!/usr/bin/env bash
# Type-checks every ```go block in docs/go/v1/*.md against the stub API.
# Usage: docs/go/v1/_dx-harness/check.sh   (works from any directory)
set -euo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
docs="$(cd "$here/.." && pwd)"

export GOTOOLCHAIN=go1.27.5
export GOWORK=off
export GOFLAGS=-mod=readonly

cd "$here"
gofmt_bin="$(go env GOROOT)/bin/gofmt"

# Sanity: the stub modules themselves must build and be gofmt-clean.
stub_fmt="$("$gofmt_bin" -l stub tools)"
if [[ -n "$stub_fmt" ]]; then
	echo "FAIL harness sources need gofmt:"
	echo "$stub_fmt"
	exit 1
fi
go vet github.com/MatanelGordon/Limitful/go/... \
	github.com/MatanelGordon/Limitful/go/grpc \
	github.com/MatanelGordon/Limitful/go/prometheus \
	github.com/MatanelGordon/Limitful/go/redis \
	github.com/MatanelGordon/Limitful/go/opentelemetry ./tools/...

# Self-test: the pipeline must reject a known-bad fixture (tools/dxcheck/testdata).
DXCHECK_GOFMT="$gofmt_bin" go test -count=1 ./tools/dxcheck >/dev/null

exec go run ./tools/dxcheck \
	-docs "$docs" \
	-gen "$here/gen" \
	-gofmt "$gofmt_bin" \
	-newcomer newcomer
