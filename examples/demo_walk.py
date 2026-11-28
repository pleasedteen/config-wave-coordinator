"""端到端演示：启动本地集群 -> 规划 -> 发布 -> 暂停/续发 -> 回退。

由 run_demo.sh 调用，也可单独运行：
    python3 -I examples/demo_walk.py <集群基目录>
"""

import json
import os
import sys
import tempfile
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from release_svc import launcher  # noqa: E402
from release_svc.client import request  # noqa: E402
from tests.helpers import load_spec  # noqa: E402


def wait_url(api, *phases, timeout=30):
    deadline = time.time() + timeout
    while time.time() < deadline:
        st = request(api, "GET", "/status")
        if st["phase"] in phases:
            return st
        time.sleep(0.1)
    raise RuntimeError(f"等待 {phases} 超时")


def show(title, status):
    versions = json.dumps(status.get("live_versions", {}),
                          ensure_ascii=False)
    print(f"\n--- {title} ---")
    print(f"阶段: {status['phase']}  实际版本: {versions}")
    result = (status.get("rollback") or {}).get("result")
    if result:
        print("回退结果:", json.dumps(result, ensure_ascii=False))


def main():
    base_dir = sys.argv[1] if len(sys.argv) > 1 else tempfile.mkdtemp(
        prefix="relsvc-demo-")
    spec = load_spec("spec_demo.json")
    layout, layout_path = launcher.build_cluster_config(
        spec, base_dir, switch_delay=0.05)
    print(f"集群工作目录: {base_dir}")
    launcher.start_cluster(layout)
    print(f"发布端: {layout['orchestrator_url']}")
    print(f"夹具: {json.dumps(layout['fixture_urls'], ensure_ascii=False)}")
    api = layout["orchestrator_url"]

    try:
        # 1. 提交计划并确认双上限可同时满足
        plan = request(api, "POST", "/plan", {
            "spec": spec, "max_batches": 6,
            "max_rollback_switches": 6})["plan"]
        print("\n=== 发布计划（双上限同时满足才允许启动）===")
        print(f"批次上限 6 / 回退切换上限 6；"
              f"实际需要 {plan['total_batches']} 批、"
              f"{plan['total_switches']} 次切换")
        for i, batch in enumerate(plan["batches"]):
            moves = json.dumps(batch["services"], ensure_ascii=False)
            print(f"  批次 {i}: {moves}")

        # 2. 启动前先受理暂停请求（请求持久化）：首批切换查清结果后即挂起，
        #    绝不打开第二批
        request(api, "POST", "/pause")
        request(api, "POST", "/start")
        st = wait_url(api, "paused")
        show("已暂停：不会开新批，已发操作结果已查清", st)

        # 3. 续发直至完成，每批收尾都做兼容性实证
        request(api, "POST", "/resume")
        st = wait_url(api, "done")
        show("发布完成", st)
        verify = request(api, "GET", "/verify")
        print("兼容性实证:", "全部通过" if verify["ok"] else verify)

        # 4. 完成后回退，切换次数不超过受理上限
        request(api, "POST", "/rollback")
        st = wait_url(api, "rolled_back")
        show("回退完成，已恢复发布前实际版本", st)

        launcher.save_layout(layout, layout_path)
        print("\n演示结束，集群仍在运行。")
        print(f"查看进度: curl -s {api}/status | python3 -m json.tool")
        print(f"停止集群: python3 -I run_demo.py stop {base_dir}")
    except Exception:
        launcher.stop_cluster(layout)
        raise


if __name__ == "__main__":
    main()
