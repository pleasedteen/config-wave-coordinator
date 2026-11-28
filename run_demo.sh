#!/usr/bin/env bash
# 启动本地配置发布演示：拉起 3 个夹具 + 1 个发布端，并走一遍
# 规划 -> 发布 -> 暂停/续发 -> 回退的完整流程。
# 仅依赖 Python 3 标准库，无需安装任何第三方包。
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
BASE_DIR="${1:-$ROOT/.demo-cluster}"

cd "$ROOT"
python3 -I examples/demo_walk.py "$BASE_DIR"
