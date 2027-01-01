#!/bin/sh
# Type-checks the examples of the TypeScript guide against the real package, and
# runs the one-request example. Needs only `npm --prefix typescript ci`.
set -eu
cd "$(dirname "$0")"
exec node check.mjs
