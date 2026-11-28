#!/usr/bin/env bash
# 启动本地电话模拟器（独立进程 + 独立 SQLite，不接真实电话网）。
set -euo pipefail
cd "$(dirname "$0")/.."
export SIMULATOR_DB="${SIMULATOR_DB:-/tmp/warm-transfer/simulator.db}"
mkdir -p "$(dirname "$SIMULATOR_DB")"
PORT="${SIMULATOR_PORT:-8100}"
exec .venv/bin/python -m uvicorn simulator.app:app --host 127.0.0.1 --port "$PORT"
