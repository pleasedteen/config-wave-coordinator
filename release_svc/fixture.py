"""本地服务夹具。

每个夹具是一个独立 HTTP 进程，各自把“实际生效版本”保存在独立的 JSON
状态文件里（原子写入）。能力：

- GET  /state   查询自身实际版本
- POST /switch  按 allowed_jumps 校验后切换实际版本；可注入“写盘成功后、
                响应返回前进程重启”的故障，复现发布端收不到结果的场景
- GET  /verify  按调用关系向对端夹具发起本地调用，核对当前版本组合是否
                落在 supported_pairs 内
- POST /fault   武装/解除一次性重启故障（仅内存态，重启即清除）
- POST /reset   测试辅助：直接重置实际版本
"""

import json
import os
import sys
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from .store import JsonStore


class Fixture:
    def __init__(self, config):
        self.name = config["name"]
        self.port = int(config["port"])
        self.allowed = set()
        for jump in config.get("allowed_jumps", []):
            self.allowed.add((jump["from"], jump["to"]))
        # 无向邻接：前向发布走有向边，回退沿已走路径反向（同一跳的逆边）
        self.neighbors = {}
        for src, dst in self.allowed:
            self.neighbors.setdefault(src, set()).add(dst)
            self.neighbors.setdefault(dst, set()).add(src)
        self.peers = dict(config.get("peers", {}))
        self.edges = list(config.get("calls", []))
        self.switch_delay = float(config.get("switch_delay", 0.0))
        self.store = JsonStore(config["state_file"],
                               {"service": self.name,
                                "version": config["initial"]})
        self.fault_armed = False
        self._httpd = None

    # ---- 版本与故障 ----
    def current_version(self):
        return self.store.load()["version"]

    def arm_fault(self, armed):
        self.fault_armed = bool(armed)
        return self.fault_armed

    def switch(self, target):
        current = self.current_version()
        if target == current:
            return {"service": self.name, "from": current,
                    "to": target, "noop": True}
        if target not in self.neighbors.get(current, set()):
            raise ValueError(
                f"服务 {self.name} 不允许从 {current} 跳到 {target}；"
                f"allowed_jumps 允许的相邻版本: "
                f"{sorted(self.neighbors.get(current, set()))}")
        if self.switch_delay:
            time.sleep(self.switch_delay)
        # 先持久化实际生效版本，再决定是否在响应前“死掉”
        self.store.mutate(lambda d: {**d, "version": target})
        if self.fault_armed:
            self.fault_armed = False  # 一次性故障
            self._restart_without_response()
        return {"service": self.name, "from": current,
                "to": target, "noop": False}

    def reset(self, version):
        self.store.mutate(lambda d: {**d, "version": version})
        return {"service": self.name, "version": version}

    def _restart_without_response(self):
        """写盘成功后立刻替换进程，客户端只会看到连接中断，收不到响应。

        用 -m 方式重启以保留包上下文（相对导入可用），PYTHONPATH 由
        launcher 注入并通过环境继承。
        """
        config_path = os.environ["FIXTURE_CONFIG"]
        env = dict(os.environ)
        os.execve(sys.executable,
                  [sys.executable, "-m", "release_svc.fixture", config_path],
                  env)

    # ---- 本地兼容性调用 ----
    def verify(self):
        from .client import request, LostResponse, ServiceError  # 局部导入避免环
        checks = []
        ok_all = True
        my_version = self.current_version()
        for edge in self.edges:
            pairs = {(p["caller"], p["callee"])
                     for p in edge.get("supported_pairs", [])}
            peer_name = (edge["callee"] if edge["caller"] == self.name
                         else edge["caller"])
            try:
                peer_state = request(self.peers[peer_name], "GET",
                                     "/state", timeout=2.0)
                peer_version = peer_state["version"]
            except (LostResponse, ServiceError, KeyError) as exc:
                checks.append({"edge": f'{edge["caller"]}->{edge["callee"]}',
                               "ok": False, "reason": f"调用对端失败: {exc}"})
                ok_all = False
                continue
            if edge["caller"] == self.name:
                pair = (my_version, peer_version)
            else:
                pair = (peer_version, my_version)
            ok = pair in pairs
            ok_all = ok_all and ok
            checks.append({
                "edge": f'{edge["caller"]}->{edge["callee"]}',
                "ok": ok,
                "self_version": my_version,
                "peer": peer_name,
                "peer_version": peer_version,
                "pair": list(pair),
            })
        return {"service": self.name, "ok": ok_all, "checks": checks}


def make_handler(fixture: Fixture):
    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *args):  # 安静运行，需要排查时可打开
            pass

        def _send(self, status, payload):
            body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def _body(self):
            length = int(self.headers.get("Content-Length", 0))
            if not length:
                return {}
            return json.loads(self.rfile.read(length).decode("utf-8"))

        def do_GET(self):
            if self.path == "/health":
                self._send(200, {"ok": True, "service": fixture.name})
            elif self.path == "/state":
                self._send(200, {"service": fixture.name,
                                 "version": fixture.current_version()})
            elif self.path == "/verify":
                self._send(200, fixture.verify())
            else:
                self._send(404, {"error": "no such endpoint"})

        def do_POST(self):
            try:
                payload = self._body()
                if self.path == "/switch":
                    result = fixture.switch(payload["version"])
                    self._send(200, result)
                elif self.path == "/fault":
                    armed = fixture.arm_fault(payload.get("armed", True))
                    self._send(200, {"service": fixture.name,
                                     "fault_armed": armed})
                elif self.path == "/reset":
                    self._send(200, fixture.reset(payload["version"]))
                else:
                    self._send(404, {"error": "no such endpoint"})
            except KeyError as exc:
                self._send(400, {"error": f"缺少字段 {exc}"})
            except ValueError as exc:
                self._send(400, {"error": str(exc)})
            except Exception as exc:  # 夹具自身异常要显式暴露
                self._send(500, {"error": f"{type(exc).__name__}: {exc}"})

    return Handler


def main(config_path):
    with open(config_path, "r", encoding="utf-8") as fh:
        config = json.load(fh)
    fixture = Fixture(config)
    httpd = ThreadingHTTPServer(("127.0.0.1", fixture.port),
                                make_handler(fixture))
    httpd.daemon_threads = True
    fixture._httpd = httpd
    httpd.serve_forever()


if __name__ == "__main__":
    main(sys.argv[1])
