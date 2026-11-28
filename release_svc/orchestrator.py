"""发布编排端。

职责：
1. 受理发布计划（双上限可行性在启动发布前确认，不可行则拒绝启动）；
2. 按批驱动夹具切换，每批全部到达计划版本后才推进下一批；
3. 所有生效状态（含批内只切了一部分）由规划器的全子集校验保证兼容，
   并在每批边界、回退完成后调用夹具本地 /verify 实证；
4. 暂停 / 续发 / 回退：受理后先停开新批，查清已发操作结果再处理；
5. 每次“发起切换”前先持久化意图，发布端重启后凭意图与夹具实际版本
   对账补做，补做仍计入原批；暂停/回退请求同样持久化，重启不丢失；
6. 回退按已执行批次逆序、沿每个服务实际走过的路径反向切回，切换次数
   不超过受理发布时确认的上限。
"""

import json
import os
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from . import planner
from .client import LostResponse, ServiceError, request
from .store import JsonStore

TICK_SECONDS = 0.1


def _initial_state():
    return {
        "phase": "idle",                # idle|planned|releasing|paused|rolling_back|done|rolled_back|failed
        "spec": None,
        "plan": None,
        "limits": None,
        "batch_index": -1,              # 当前/最后处理的发布批次
        "in_flight": [],                # 已持久化意图、结果未确认的切换
        "executed_switches": [],        # 已确认生效的前向切换（含批次号）
        "service_history": {},          # 各服务实际走过的版本（含起点）
        "pause_requested": False,
        "rollback_requested": False,
        "rollback": None,               # 回退计划与结果
        "failure": None,
        "started_at": None,
        "updated_at": None,
    }


class Orchestrator:
    def __init__(self, state_file, services):
        self.store = JsonStore(state_file, _initial_state())
        # services: {name: "http://127.0.0.1:port"}
        self.services = dict(services)
        self._wake = threading.Event()
        self._lock = threading.RLock()
        self._stop = threading.Event()
        self._pool = ThreadPoolExecutor(max_workers=8,
                                        thread_name_prefix="switch")
        self._httpd = None
        self.port = None

    # ---------- 持久化小工具 ----------
    def _snapshot(self):
        return self.store.load()

    def _update(self, fn):
        def wrapped(data):
            fn(data)
            data["updated_at"] = time.time()
            return data
        return self.store.mutate(wrapped)

    def _wake_worker(self):
        self._wake.set()

    # ---------- 对外受理接口 ----------
    def submit_plan(self, spec, max_batches, max_rollback_switches):
        plan = planner.build_plan(spec, max_batches, max_rollback_switches)
        with self._lock:
            state = self._snapshot()
            if state["phase"] not in ("idle", "done", "rolled_back", "failed"):
                raise ValueError(
                    f"当前阶段 {state['phase']} 不接受新计划，"
                    "请先回退到初始版本或 /reset")
            self._update(lambda d: d.update({
                "phase": "planned",
                "spec": spec,
                "plan": plan,
                "limits": {"max_batches": max_batches,
                           "max_rollback_switches": max_rollback_switches},
                "batch_index": -1,
                "in_flight": [],
                "executed_switches": [],
                "service_history": {
                    svc["name"]: [svc["initial"]]
                    for svc in spec["services"]
                },
                "pause_requested": False,
                "rollback_requested": False,
                "rollback": None,
                "failure": None,
                "started_at": None,
            }))
        self._wake_worker()
        return plan

    def start_release(self):
        with self._lock:
            state = self._snapshot()
            if state["phase"] != "planned":
                raise ValueError(f"只有 planned 阶段可启动发布，当前 {state['phase']}")
            # 启动前再次确认两项上限可同时满足（submit_plan 已校验，此处防御）
            plan = state["plan"]
            if (plan["total_batches"] > state["limits"]["max_batches"]
                    or plan["total_switches"]
                    > state["limits"]["max_rollback_switches"]):
                raise ValueError("两项上限无法同时满足，拒绝启动发布")
            self._update(lambda d: d.update(
                phase="releasing", started_at=time.time()))
        self._wake_worker()
        return {"ok": True, "message": "发布已启动"}

    def request_pause(self):
        with self._lock:
            state = self._snapshot()
            if state["phase"] not in ("planned", "releasing", "paused"):
                raise ValueError(f"阶段 {state['phase']} 下没有可暂停的发布")
            self._update(lambda d: d.update(pause_requested=True))
        self._wake_worker()
        if state["phase"] == "planned":
            return {"ok": True,
                    "message": "已预受理暂停：启动后首批查清结果即挂起，不开新批"}
        return {"ok": True, "message": "已受理暂停：停开新批，当前批查清结果后挂起"}

    def resume(self):
        with self._lock:
            state = self._snapshot()
            if state["phase"] != "paused":
                raise ValueError(f"只有 paused 阶段可续发，当前 {state['phase']}")
            if state["rollback_requested"]:
                raise ValueError("已受理回退请求，续发被禁止；将进入回退")
            self._update(lambda d: d.update(
                phase="releasing", pause_requested=False))
        self._wake_worker()
        return {"ok": True, "message": "已续发"}

    def request_rollback(self):
        with self._lock:
            state = self._snapshot()
            if state["phase"] not in ("releasing", "paused", "done"):
                raise ValueError(f"阶段 {state['phase']} 下没有可回退的发布")
            self._update(lambda d: d.update(
                rollback_requested=True, pause_requested=True))
        self._wake_worker()
        return {"ok": True,
                "message": "已受理回退：停开新批，查清已发操作结果后逆序回退"}

    def reset(self):
        with self._lock:
            state = self._snapshot()
            if state["phase"] in ("releasing", "rolling_back"):
                raise ValueError("发布/回退进行中不能 reset")
            self._update(lambda d: d.update(_initial_state(),
                                            updated_at=time.time()))
        self._wake_worker()
        return {"ok": True}

    def live_versions(self):
        result = {}
        for name, base in self.services.items():
            result[name] = request(base, "GET", "/state")["version"]
        return result

    def verify_all(self):
        checks = []
        for name, base in self.services.items():
            checks.append(request(base, "GET", "/verify"))
        return {"ok": all(c["ok"] for c in checks), "checks": checks}

    def status(self):
        state = self._snapshot()
        plan = state["plan"]
        live = {}
        live_errors = {}
        for name, base in self.services.items():
            try:
                live[name] = request(base, "GET", "/state",
                                     timeout=1.5)["version"]
            except (LostResponse, ServiceError) as exc:
                live_errors[name] = str(exc)
        out = {
            "phase": state["phase"],
            "pause_requested": state["pause_requested"],
            "rollback_requested": state["rollback_requested"],
            "batch_index": state["batch_index"],
            "in_flight": state["in_flight"],
            "executed_switches": state["executed_switches"],
            "service_history": state["service_history"],
            "live_versions": live,
            "live_query_errors": live_errors,
            "failure": state["failure"],
            "rollback": state["rollback"],
        }
        if plan:
            out["plan"] = {
                "total_batches": plan["total_batches"],
                "total_switches": plan["total_switches"],
                "limits": state["limits"],
                "batches": plan["batches"],
                "service_paths": plan["service_paths"],
                "initial_versions": plan["initial_versions"],
                "target_versions": plan["target_versions"],
            }
            done_batches = max(state["batch_index"] + 1, 0)
            out["progress"] = {
                "batches_done": min(done_batches, plan["total_batches"]),
                "batches_total": plan["total_batches"],
                "switches_confirmed": len(state["executed_switches"]),
            }
        return out

    # ---------- 工作循环 ----------
    def run_worker(self):
        while not self._stop.is_set():
            try:
                self._tick()
            except Exception as exc:  # 状态机异常落盘，避免静默卡死
                self._update(lambda d: d.update(
                    phase="failed",
                    failure=f"{type(exc).__name__}: {exc}"))
            self._wake.wait(TICK_SECONDS)
            self._wake.clear()

    def _tick(self):
        state = self._snapshot()
        phase = state["phase"]
        if phase in ("idle", "planned", "rolled_back", "failed"):
            return
        if phase in ("paused", "done"):
            # paused/done 下仍需对账在途操作，并处理挂起的回退请求
            self._reconcile_in_flight(state)
            state = self._snapshot()
            if state["in_flight"]:
                return
            if state["rollback_requested"]:
                self._enter_rollback()
            return
        if phase == "releasing":
            self._tick_releasing()
        elif phase == "rolling_back":
            self._tick_rollback()

    # ---------- 发布 ----------
    def _reconcile_in_flight(self, state):
        """查清所有已发切换的结果：生效则补记，未生效则保留意图待补做。"""
        if not state["in_flight"]:
            return False
        still_pending = []
        newly_done = []
        for item in state["in_flight"]:
            name, target = item["service"], item["to"]
            try:
                actual = request(self.services[name], "GET",
                                 "/state", timeout=1.5)["version"]
            except LostResponse:
                still_pending.append(item)  # 连不上，下轮再查
                continue
            if actual == target:
                if not any(s["service"] == name and s["to"] == target
                           and s["batch_index"] == item["batch_index"]
                           for s in state["executed_switches"]):
                    newly_done.append({**item, "confirmed_at": time.time()})
            else:
                still_pending.append(item)  # 未生效，保留意图后补做

        if newly_done or len(still_pending) != len(state["in_flight"]):
            def apply(d):
                d["in_flight"] = still_pending
                d["executed_switches"].extend(newly_done)
                for sw in newly_done:
                    history = d["service_history"].setdefault(
                        sw["service"], [])
                    if not history or history[-1] != sw["to"]:
                        history.append(sw["to"])
            self._update(apply)
            return True
        return False

    def _tick_releasing(self):
        state = self._snapshot()
        # 1) 先查清在途操作
        self._reconcile_in_flight(state)
        state = self._snapshot()
        if state["in_flight"]:
            return  # 结果未查清前不发新动作

        # 2) 已受理暂停/回退：本批不能再开新动作
        if state["pause_requested"] or state["rollback_requested"]:
            if state["rollback_requested"]:
                self._enter_rollback()
                return
            self._update(lambda d: d.update(phase="paused"))
            return

        plan = state["plan"]
        idx = state["batch_index"]

        # 3) 当前批次还有未完成的切换：补做（重启后仍属原批）
        if idx >= 0 and idx < plan["total_batches"]:
            batch = plan["batches"][idx]["services"]
            done_names = {s["service"] for s in state["executed_switches"]
                          if s["batch_index"] == idx}
            pending = [(name, ver) for name, ver in batch.items()
                       if name not in done_names]
            if pending:
                self._dispatch(idx, pending)
                return
            # 本批全部到达计划版本 -> 实证兼容后才允许推进
            self._checkpoint_batch(idx)
            state = self._snapshot()
            if state["phase"] == "failed":
                return

        # 4) 推进下一批
        next_idx = state["batch_index"] + 1
        if next_idx >= plan["total_batches"]:
            self._finish_release()
            return
        if state["pause_requested"] or state["rollback_requested"]:
            return
        batch = plan["batches"][next_idx]["services"]
        pending = [(name, batch[name]) for name in batch]

        def open_batch(d):
            d["batch_index"] = next_idx
            d["in_flight"] = [
                {"service": name, "to": ver,
                 "batch_index": next_idx, "issued_at": time.time()}
                for name, ver in pending]
        self._update(open_batch)
        self._dispatch(next_idx, pending)

    def _dispatch(self, batch_index, pending):
        """并发发起一批切换；每个意图已先持久化。"""
        def one(name, target):
            try:
                request(self.services[name], "POST", "/switch",
                        {"version": target}, timeout=5.0)
            except ServiceError as exc:
                if exc.status == 400:
                    # 明确拒绝（如非法跳转）：交对账逻辑查实际版本后决定
                    pass
                # 其余异常与 LostResponse 一样，靠 /state 对账，不臆断结果
            except LostResponse:
                pass
        futures = [self._pool.submit(one, name, ver)
                   for name, ver in pending]
        for fut in futures:
            fut.add_done_callback(lambda _f: self._wake_worker())

    def _checkpoint_batch(self, idx):
        live = self.live_versions()
        expected = self._snapshot()["plan"]["batches"][idx]["services"]
        mismatched = {name: (live.get(name), ver)
                      for name, ver in expected.items()
                      if live.get(name) != ver}
        if mismatched:
            self._update(lambda d: d.update(
                phase="failed",
                failure=f"批次 {idx} 收尾时实际版本与计划不符: {mismatched}"))
            return
        verified = self.verify_all()
        if not verified["ok"]:
            self._update(lambda d: d.update(
                phase="failed",
                failure=f"批次 {idx} 兼容性实证失败: {verified}"))
            return
        self._update(lambda d: d.update(last_verified_batch=idx))

    def _finish_release(self):
        state = self._snapshot()
        plan = state["plan"]
        live = self.live_versions()
        if live != plan["target_versions"]:
            self._update(lambda d: d.update(
                phase="failed",
                failure=f"发布收尾版本不符: 实际={live} "
                        f"目标={plan['target_versions']}"))
            return
        self._update(lambda d: d.update(phase="done"))
        # 完成瞬间若已受理回退（暂停期间挂起的请求），立即进入回退
        if state["rollback_requested"]:
            self._enter_rollback()

    # ---------- 回退 ----------
    def _build_rollback_batches(self, state):
        """按已执行批次逆序生成回退批次；每服务沿实际走过的版本反向切。

        回退目标版本取自 service_history（发布端重启后从对账记录重建的
        实际轨迹），不依赖夹具是否还保留历史，因此对任意发布进度都成立。
        """
        history = {name: list(seq)
                   for name, seq in state["service_history"].items()}
        # 每个服务当前已前向走到的步数
        pos = {name: len(seq) - 1 for name, seq in history.items()}
        groups = {}
        for sw in state["executed_switches"]:
            groups.setdefault(sw["batch_index"], []).append(sw)
        rollback_batches = []
        for idx in sorted(groups, reverse=True):
            move = {}
            for sw in groups[idx]:
                name = sw["service"]
                step = pos[name]
                if step <= 0:
                    raise ValueError(f"回退轨迹异常：{name} 已无更早版本")
                move[name] = history[name][step - 1]
                pos[name] -= 1
            if move:
                rollback_batches.append({"services": move,
                                         "from_forward_batch": idx})
        return rollback_batches

    def _enter_rollback(self):
        state = self._snapshot()
        if state["in_flight"]:
            return  # 已发操作尚未查清，不能进入回退
        if state["phase"] == "rolling_back":
            return
        try:
            rb_batches = self._build_rollback_batches(state)
            live = self.live_versions()
            # 没有任何已生效切换：无需动作，确认当前就是发布前版本即可
            if not rb_batches:
                if live != state["plan"]["initial_versions"]:
                    raise ValueError(
                        f"无回退动作但实际版本 {live} 不是发布前版本")
                self._update(lambda d: d.update(
                    phase="rolled_back",
                    rollback={"batches": [], "cursor": -1, "in_flight": [],
                              "switches_done": 0,
                              "switches_limit": state["limits"]
                              ["max_rollback_switches"],
                              "result": {"restored_versions": live,
                                         "switches_used": 0,
                                         "within_limit": True,
                                         "verified": True}}))
                return
            # 逐批做全子集兼容校验（回退顺序同样由服务自定）
            cursor = dict(live)
            for rb in rb_batches:
                if not planner.assert_rollback_safety(
                        state["spec"], rb["services"], cursor):
                    raise ValueError(
                        f"回退批次 {rb} 在当前状态 {cursor} 下存在不兼容中间态")
                cursor.update(rb["services"])
            total = sum(len(b["services"]) for b in rb_batches)
            limit = state["limits"]["max_rollback_switches"]
            if total > limit:
                raise ValueError(
                    f"回退需要 {total} 次切换，超过受理上限 {limit}")
        except Exception as exc:
            self._update(lambda d: d.update(
                phase="failed", failure=f"回退规划失败: {exc}"))
            return
        self._update(lambda d: d.update(
            phase="rolling_back",
            rollback={"batches": rb_batches,
                      "cursor": -1,
                      "in_flight": [],
                      "switches_done": 0,
                      "switches_limit": state["limits"]
                      ["max_rollback_switches"],
                      "result": None}))

    def _tick_rollback(self):
        state = self._snapshot()
        rb = state["rollback"]
        # 对账在途回退切换
        if rb["in_flight"]:
            still = []
            done = []
            for item in rb["in_flight"]:
                try:
                    actual = request(self.services[item["service"]],
                                     "GET", "/state", timeout=1.5)["version"]
                except LostResponse:
                    still.append(item)
                    continue
                if actual == item["to"]:
                    done.append(item)
                else:
                    still.append(item)
            if done or len(still) != len(rb["in_flight"]):
                def apply(d):
                    d["rollback"]["in_flight"] = still
                    d["rollback"]["switches_done"] += len(done)
                self._update(apply)
                if not still:
                    self._wake_worker()
            return

        next_cursor = rb["cursor"] + 1
        if next_cursor >= len(rb["batches"]):
            self._finish_rollback()
            return
        batch = rb["batches"][next_cursor]["services"]
        # 再次校验本批中间态兼容
        live = self.live_versions()
        if not planner.assert_rollback_safety(state["spec"], batch, live):
            self._update(lambda d: d.update(
                phase="failed",
                failure=f"回退批次 {next_cursor} 兼容性校验失败: {batch} @ {live}"))
            return
        items = [{"service": name, "to": ver,
                  "rollback_batch": next_cursor, "issued_at": time.time()}
                 for name, ver in batch.items()]
        self._update(lambda d: (
            d["rollback"].update(cursor=next_cursor, in_flight=items)))
        self._dispatch(next_cursor, list(batch.items()))

    def _finish_rollback(self):
        state = self._snapshot()
        initial = state["plan"]["initial_versions"]
        live = self.live_versions()
        if live != initial:
            self._update(lambda d: d.update(
                phase="failed",
                failure=f"回退收尾版本不符: 实际={live} 发布前={initial}"))
            return
        verified = self.verify_all()
        if not verified["ok"]:
            self._update(lambda d: d.update(
                phase="failed", failure=f"回退后兼容性实证失败: {verified}"))
            return
        switches = state["rollback"]["switches_done"]
        limit = state["rollback"]["switches_limit"]
        self._update(lambda d: (
            d["rollback"].update(
                result={"restored_versions": initial,
                        "switches_used": switches,
                        "within_limit": switches <= limit,
                        "verified": True}),
            d.update(phase="rolled_back")))

    # ---------- HTTP 服务 ----------
    def serve(self, port):
        self.port = port
        httpd = ThreadingHTTPServer(("127.0.0.1", port),
                                    make_http_handler(self))
        httpd.daemon_threads = True
        self._httpd = httpd
        worker = threading.Thread(target=self.run_worker,
                                  name="orchestrator-worker", daemon=True)
        worker.start()
        httpd.serve_forever()

    def shutdown(self):
        self._stop.set()
        if self._httpd:
            self._httpd.shutdown()
        self._pool.shutdown(wait=False)


def make_http_handler(orch: Orchestrator):
    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *args):
            pass

        def _send(self, status, payload):
            body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type",
                             "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def _body(self):
            length = int(self.headers.get("Content-Length", 0))
            if not length:
                return {}
            return json.loads(self.rfile.read(length).decode("utf-8"))

        def _handle(self, method):
            path = self.path.split("?", 1)[0]
            try:
                if method == "GET" and path == "/health":
                    return self._send(200, {"ok": True})
                if method == "GET" and path == "/status":
                    return self._send(200, orch.status())
                if method == "GET" and path == "/versions":
                    return self._send(200, {"versions": orch.live_versions()})
                if method == "GET" and path == "/verify":
                    return self._send(200, orch.verify_all())
                if method == "POST" and path == "/plan":
                    body = self._body()
                    plan = orch.submit_plan(
                        body["spec"],
                        int(body["max_batches"]),
                        int(body["max_rollback_switches"]))
                    return self._send(200, {"ok": True, "plan": plan})
                if method == "POST" and path == "/start":
                    return self._send(200, orch.start_release())
                if method == "POST" and path == "/pause":
                    return self._send(200, orch.request_pause())
                if method == "POST" and path == "/resume":
                    return self._send(200, orch.resume())
                if method == "POST" and path == "/rollback":
                    return self._send(200, orch.request_rollback())
                if method == "POST" and path == "/reset":
                    return self._send(200, orch.reset())
                self._send(404, {"error": "no such endpoint"})
            except KeyError as exc:
                self._send(400, {"error": f"缺少字段 {exc}"})
            except (ValueError, planner.PlanError) as exc:
                self._send(409, {"error": str(exc)})
            except (LostResponse, ServiceError) as exc:
                self._send(502, {"error": f"夹具通信失败: {exc}"})
            except Exception as exc:
                self._send(500, {"error": f"{type(exc).__name__}: {exc}"})

        def do_GET(self):
            self._handle("GET")

        def do_POST(self):
            self._handle("POST")

    return Handler


def main(config_path):
    with open(config_path, "r", encoding="utf-8") as fh:
        config = json.load(fh)
    orch = Orchestrator(config["state_file"], config["services"])
    orch.serve(int(config["port"]))


if __name__ == "__main__":
    import sys
    main(sys.argv[1])
