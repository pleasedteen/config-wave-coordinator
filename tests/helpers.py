"""测试辅助：在临时目录拉起整套本地集群，并提供轮询工具。"""

import json
import os
import sys
import tempfile
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from release_svc import launcher  # noqa: E402
from release_svc.client import (  # noqa: E402
    LostResponse, ServiceError, request)


class Cluster:
    def __init__(self, spec, switch_delay=0.01):
        self.base_dir = tempfile.mkdtemp(prefix="relsvc-test-")
        self.layout, self.layout_path = launcher.build_cluster_config(
            spec, self.base_dir, switch_delay=switch_delay)
        launcher.start_cluster(self.layout)
        self.orch = self.layout["orchestrator_url"]
        self.fixtures = self.layout["fixture_urls"]

    def api(self, method, path, payload=None):
        return request(self.orch, method, path, payload, timeout=5.0)

    def fixture(self, name, method, path, payload=None):
        return request(self.fixtures[name], method, path, payload, timeout=5.0)

    def wait_phase(self, *phases, timeout=30.0):
        deadline = time.time() + timeout
        last = None
        while time.time() < deadline:
            last = self.api("GET", "/status")
            if last["phase"] in phases:
                return last
            time.sleep(0.05)
        raise AssertionError(f"等待阶段 {phases} 超时，最后状态: "
                             f"{json.dumps(last, ensure_ascii=False)}")

    def versions(self):
        return self.api("GET", "/versions")["versions"]

    def arm_fault(self, name):
        return self.fixture(name, "POST", "/fault", {"armed": True})

    def restart_orchestrator(self):
        launcher.restart_orchestrator(self.layout)

    def stop(self):
        launcher.stop_cluster(self.layout)

    def read_orch_state(self):
        with open(self.layout["orchestrator_config"], encoding="utf-8") as fh:
            cfg = json.load(fh)
        with open(cfg["state_file"], encoding="utf-8") as fh:
            return json.load(fh)

    def read_fixture_version_file(self, name):
        with open(self.layout["fixture_configs"][name],
                  encoding="utf-8") as fh:
            cfg = json.load(fh)
        with open(cfg["state_file"], encoding="utf-8") as fh:
            return json.load(fh)


def load_spec(name):
    path = os.path.join(os.path.dirname(os.path.dirname(
        os.path.abspath(__file__))), "examples", name)
    with open(path, encoding="utf-8") as fh:
        return json.load(fh)
