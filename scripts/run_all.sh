#!/usr/bin/env bash
# 端到端试跑：串报 -> 在途修复 -> 回退。
# 本地（无 Docker）用法：scripts/run_all.sh
# 容器内用法：     docker compose run --rm demo
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
PY="${PYTHON:-}"
if [ -z "$PY" ]; then
  if [ -x "$ROOT/.venv/bin/python" ]; then
    PY="$ROOT/.venv/bin/python"
  else
    PY="$(command -v python3)"
  fi
fi

export RX_BASE="${RX_BASE:-http://127.0.0.1:8000}"
export FIFO_PATH="${FIFO_PATH:-$ROOT/runs/data/handover.fifo}"
export PYTHON="$PY"

echo "===== 场景 1：串报复现 ====="
"$PY" -I "$ROOT/scripts/demo1_cross.py"
echo
echo "===== 场景 2：在途修复 ====="
"$PY" -I "$ROOT/scripts/demo2_inflight_fix.py"
echo
echo "===== 场景 3：回退 ====="
"$PY" -I "$ROOT/scripts/demo3_rollback.py"
echo
echo "全部场景通过。"
