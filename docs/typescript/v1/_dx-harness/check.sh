#!/bin/sh
# Type-checks the examples of the TypeScript guide against the real package, and
# runs the examples that are marked for it. The same as
# `npm --prefix typescript run check:docs`. Needs only `npm --prefix typescript ci`.
set -eu
cd "$(dirname "$0")"
exec node check.mjs
