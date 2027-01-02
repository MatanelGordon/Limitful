#!/bin/sh
set -eu
unset CDPATH PYTHONPATH PYTHONHOME
cd "$(dirname "$0")"
if [ ! -x .venv/bin/python ] || ! .venv/bin/python -c 'import sys; sys.exit(sys.version_info[:2] != (3, 11))'; then
    uv venv --python 3.11 .venv
fi
uv pip install --python .venv/bin/python -r requirements.txt
exec .venv/bin/python check.py
