#!/usr/bin/env bash
set -euo pipefail
# Build the openhop-influxdb-plugin wheel into dist/.
cd "$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)"
PYTHON=".venv/bin/python"
[[ -x "$PYTHON" ]] || PYTHON="python3"
"$PYTHON" -m build --version >/dev/null 2>&1 || {
  echo "Install the 'build' module first: $PYTHON -m pip install build" >&2
  exit 1
}
rm -rf dist build
"$PYTHON" -m build --wheel
ls -1 dist/*.whl
