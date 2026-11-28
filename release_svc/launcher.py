"""在本机拉起一组独立夹具进程与一个发布端进程。

- 每个夹具：独立工作目录、独立版本状态文件、独立端口；
- 发布端：独立状态目录，重启后从状态文件接手；
- 提供 start / stop / restart_orchestrator 编程接口，供演示脚本与测试使用。
"""

import json
import os
import signal
import socket
import subprocess
import sys
import time
from urllib.parse import urlparse

from .client import LostResponse, request

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def free_port():
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def _wait_healthy(url, timeout=8.0):
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        try:
            request(url, "GET", "/health", timeout=1.0)
            return
        except LostResponse as exc:
            last = exc
            time.sleep(0.05)
    raise RuntimeError(f"服务 {url} 未在 {timeout}s 内就绪: {last}")


def build_cluster_config(spec, base_dir, switch_delay=0.02):
    """把发布规格翻译成夹具与发布端的进程配置（自动分配端口）。"""
    base_dir = os.path.abspath(base_dir)
    os.makedirs(base_dir, exist_ok=True)
    fixture_dir = os.path.join(base_dir, "fixtures")
    orch_dir = os.path.join(base_dir, "orchestrator")
    os.makedirs(fixture_dir, exist_ok=True)
    os.makedirs(orch_dir, exist_ok=True)

    names = [s["name"] for s in spec["services"]]
    ports = {name: free_port() for name in names}
    bases = {name: f"http://127.0.0.1:{ports[name]}" for name in names}

    fixture_configs = {}
    for svc in spec["services"]:
        name = svc["name"]
        workdir = os.path.join(fixture_dir, name)
        os.makedirs(workdir, exist_ok=True)
        cfg = {
            "name": name,
            "port": ports[name],
            "initial": svc["initial"],
            "allowed_jumps": svc.get("allowed_jumps", []),
            "state_file": os.path.join(workdir, "version.json"),
            "switch_delay": switch_delay,
            "peers": {n: bases[n] for n in names if n != name},
            "calls": [edge for edge in spec["calls"]
                      if edge["caller"] == name or edge["callee"] == name],
        }
        cfg_path = os.path.join(workdir, "fixture.json")
        with open(cfg_path, "w", encoding="utf-8") as fh:
            json.dump(cfg, fh, ensure_ascii=False, indent=2)
        fixture_configs[name] = cfg_path

    orch_port = free_port()
    orch_config = {
        "port": orch_port,
        "state_file": os.path.join(orch_dir, "state.json"),
        "services": bases,
    }
    orch_cfg_path = os.path.join(orch_dir, "orchestrator.json")
    with open(orch_cfg_path, "w", encoding="utf-8") as fh:
        json.dump(orch_config, fh, ensure_ascii=False, indent=2)

    layout = {
        "base_dir": base_dir,
        "spec_path": os.path.join(base_dir, "spec.json"),
        "fixture_configs": fixture_configs,
        "orchestrator_config": orch_cfg_path,
        "orchestrator_url": f"http://127.0.0.1:{orch_port}",
        "fixture_urls": bases,
        "pids": {},
    }
    with open(layout["spec_path"], "w", encoding="utf-8") as fh:
        json.dump(spec, fh, ensure_ascii=False, indent=2)
    layout_path = os.path.join(base_dir, "cluster_layout.json")
    with open(layout_path, "w", encoding="utf-8") as fh:
        json.dump(layout, fh, ensure_ascii=False, indent=2)
    return layout, layout_path


def _spawn(module_main, config_path, env_extra=None):
    env = dict(os.environ)
    env["PYTHONPATH"] = ROOT + os.pathsep + env.get("PYTHONPATH", "")
    if env_extra:
        env.update(env_extra)
    proc = subprocess.Popen(
        [sys.executable, "-m", module_main, config_path],
        cwd=ROOT, env=env,
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    return proc


def start_cluster(layout):
    for name, cfg_path in layout["fixture_configs"].items():
        proc = _spawn("release_svc.fixture", cfg_path,
                      {"FIXTURE_CONFIG": cfg_path})
        layout["pids"][f"fixture:{name}"] = proc.pid
        _wait_healthy(layout["fixture_urls"][name])
    proc = _spawn("release_svc.orchestrator",
                  layout["orchestrator_config"])
    layout["pids"]["orchestrator"] = proc.pid
    _wait_healthy(layout["orchestrator_url"])
    return layout


def stop_cluster(layout):
    # 先停发布端，再停夹具
    for key in sorted(layout["pids"], reverse=True):
        pid = layout["pids"][key]
        try:
            os.kill(pid, signal.SIGTERM)
        except ProcessLookupError:
            pass
    deadline = time.time() + 5
    while time.time() < deadline:
        alive = False
        for pid in layout["pids"].values():
            try:
                os.kill(pid, 0)
                alive = True
            except ProcessLookupError:
                pass
        if not alive:
            break
        time.sleep(0.05)
    for pid in layout["pids"].values():
        try:
            os.kill(pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
    layout["pids"] = {}


def restart_orchestrator(layout):
    """杀掉发布端进程并原样重启（夹具与状态文件保持不动），验证重启接手。"""
    pid = layout["pids"].get("orchestrator")
    if pid:
        try:
            os.kill(pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        deadline = time.time() + 3
        while time.time() < deadline:
            try:
                os.kill(pid, 0)
            except ProcessLookupError:
                break
            time.sleep(0.03)
    proc = _spawn("release_svc.orchestrator",
                  layout["orchestrator_config"])
    layout["pids"]["orchestrator"] = proc.pid
    _wait_healthy(layout["orchestrator_url"])
    return layout


def save_layout(layout, path):
    with open(path, "w", encoding="utf-8") as fh:
        json.dump(layout, fh, ensure_ascii=False, indent=2)


def load_layout(path):
    with open(path, "r", encoding="utf-8") as fh:
        return json.load(fh)


def main(argv):
    """命令行入口：launcher.py <spec.json> <base_dir> start|stop|restart"""
    if len(argv) != 4:
        print("用法: python -m release_svc.launcher <spec.json> <base_dir> "
              "start|stop|restart", file=sys.stderr)
        return 2
    spec_path, base_dir, action = argv[1], argv[2], argv[3]
    layout_path = os.path.join(base_dir, "cluster_layout.json")
    if action == "start":
        with open(spec_path, "r", encoding="utf-8") as fh:
            spec = json.load(fh)
        layout, layout_path = build_cluster_config(spec, base_dir)
        start_cluster(layout)
        save_layout(layout, layout_path)
        print(json.dumps({
            "orchestrator": layout["orchestrator_url"],
            "fixtures": layout["fixture_urls"],
            "layout": layout_path,
        }, ensure_ascii=False, indent=2))
        return 0
    layout = load_layout(layout_path)
    if action == "stop":
        stop_cluster(layout)
        save_layout(layout, layout_path)
        print("集群已停止")
        return 0
    if action == "restart":
        restart_orchestrator(layout)
        save_layout(layout, layout_path)
        print(json.dumps({"orchestrator": layout["orchestrator_url"]},
                         ensure_ascii=False))
        return 0
    print(f"未知动作 {action}", file=sys.stderr)
    return 2


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
