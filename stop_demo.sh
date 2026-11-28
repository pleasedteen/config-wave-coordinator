#!/usr/bin/env bash
# 停止演示集群（发布端 + 全部夹具）。
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
BASE_DIR="${1:-$ROOT/.demo-cluster}"

cd "$ROOT"
python3 -I -c "import sys; sys.path.insert(0, '.'); \
from release_svc.launcher import main; \
raise SystemExit(main(['launcher', 'ignored', '$BASE_DIR', 'stop']))"
