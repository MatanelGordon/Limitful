#!/bin/sh
# Type-checks the examples of the React and Node design pages against the real
# `limitful` package of origin/feat/typescript-v1. Needs git, Node.js 20 or
# later, tar, and npm with network access on the first run.
#
#   LIMITFUL_CORE_REF   the git ref of the core. Default: origin/feat/typescript-v1
#   LIMITFUL_CHECK_DIR  the work folder. Default: a folder in the system temp folder
set -eu
cd "$(dirname "$0")"
exec node check.mjs
