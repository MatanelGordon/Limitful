#!/bin/sh
set -eu
cd "$(dirname "$0")"
# Prefer the toolchain used for this review, never install or change a default.
if [ -z "${RUSTUP_TOOLCHAIN:-}" ] && [ -n "$(command -v rustup)" ] &&
   rustup toolchain list | grep -q '^1\.100\.0-'; then
    export RUSTUP_TOOLCHAIN=1.100.0
fi
exec python3 check.py "$@"
