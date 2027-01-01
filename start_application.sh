#!/usr/bin/env bash
set -Eeuo pipefail
ROOT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)"
PYTHON=/opt/market-arbitrage/.venv/bin/python
if [[ ! -x "$PYTHON" ]]; then
  mkdir -p "$ROOT/runtime/operator_control"
  echo 'START RESULT: FAIL: missing /opt/market-arbitrage/.venv/bin/python' | tee -a "$ROOT/runtime/operator_control/operator.log" >&2
  exit 1
fi
exec "$PYTHON" "$ROOT/deploy/operator_control.py" start --mode prod --platform linux --root "$ROOT" --python "$PYTHON"
