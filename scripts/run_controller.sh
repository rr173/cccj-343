#!/usr/bin/env bash
# 启动通话控制后端（独立进程 + 独立 SQLite）。
set -euo pipefail
cd "$(dirname "$0")/.."
export CONTROLLER_DB="${CONTROLLER_DB:-/tmp/warm-transfer/controller.db}"
export SIMULATOR_URL="${SIMULATOR_URL:-http://127.0.0.1:8100}"
mkdir -p "$(dirname "$CONTROLLER_DB")"
PORT="${CONTROLLER_PORT:-8000}"
exec .venv/bin/python -m uvicorn controller.app:app --host 127.0.0.1 --port "$PORT"
