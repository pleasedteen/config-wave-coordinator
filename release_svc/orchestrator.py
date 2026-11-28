"""发布编排端。

职责：
1. 受理发布计划（双上限可行性在启动发布前确认，不可行则拒绝启动）；
2. 按批驱动夹具切换，每批全部到达计划版本后才推进下一批；
3. 所有生效状态（含批内只切了一部分）由规划器的全子集校验保证兼容，
   并在每批边界、回退完成后调用夹具本地 /verify 实证；
4. 暂停 / 续发 / 回退：受理后先停开新批，查清已发操作结果再处理；
5. 每次“发起切换”前先持久化意图，发布端重启后凭意图与夹具实际版本
   对账补做，补做仍计入原批；暂停/回退请求同样持久化，重启不丢失；
6. 回退在受理后从**查明的实际生效状态**出发，沿 allowed_jumps 的显式
   方向、在回退切换限额内找最短兼容路径；可以使用前向未走过的过渡版本
   或额外的服务切换；每步切换按实际生效记账，发布端重启后从实际状态
   接着执行，不会重复计数。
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
RETRY_SECONDS = 1.0        # 回退切换无回执时的补发重试窗口
MAX_STEP_ATTEMPTS = 5      # 同一回退步补发上限，超过即判失败，避免无限重试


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
        # 发布前先查清各服务“实际生效版本”，规划与实际回退都以它为起点
        live = self.live_versions()
        plan = planner.build_plan(
            spec, max_batches, max_rollback_switches,
            initial_versions=live)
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
                    name: [ver]
                    for name, ver in plan["initial_versions"].items()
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
            # 启动前用“当前实际版本”重新确认双预算仍同时满足；若夹具实际
            # 版本已不同于受理计划时的起点，旧计划不再可信，要求重新提交。
            spec = state["spec"]
            limits = state["limits"]
            live = self.live_versions()
            if live != state["plan"]["initial_versions"]:
                raise ValueError(
                    f"夹具实际版本 {live} 已不同于受理计划时的起点 "
                    f"{state['plan']['initial_versions']}，请重新提交计划")
            plan = planner.build_plan(
                spec, limits["max_batches"],
                limits["max_rollback_switches"],
                initial_versions=live)
            self._update(lambda d: d.update(
                plan=plan, phase="releasing",
                service_history={name: [ver]
                                 for name, ver in live.items()},
                started_at=time.time()))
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
                "message": "已受理回退：停开新批，查清已发操作结果后从实际状态回退"}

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
    def _plan_rollback_steps(self, state, live, done):
        """从查明的实际生效状态出发，规划剩余回退步（沿显式有向边）。

        返回 steps：尚未执行的回退切换序列，每步形如
        {"service": name, "to": ver}。done 是已生效回退切换数，用于扣除
        预算——回退途中发布端重启时，已生效的切换必须计入已用次数，不能
        因重新规划而重复消耗预算。剩余预算不足即视为失败。
        """
        initial = state["plan"]["initial_versions"]
        if live == initial:
            return []
        limit = state["limits"]["max_rollback_switches"]
        remaining = limit - done
        if remaining < 0:
            raise ValueError(f"已回退切换 {done} 次已超过上限 {limit}")
        path = planner.find_rollback_path(
            state["spec"], live, initial, remaining)
        if path is None:
            raise ValueError(
                f"从实际状态 {live} 出发，在剩余回退预算 {remaining} 次内"
                f"找不到沿显式方向回到 {initial} 的兼容路径")
        return path

    def _enter_rollback(self):
        state = self._snapshot()
        if state["in_flight"]:
            return  # 已发操作尚未查清，不能进入回退
        if state["phase"] == "rolling_back":
            return
        limit = state["limits"]["max_rollback_switches"]
        try:
            live = self.live_versions()
            steps = self._plan_rollback_steps(state, live, 0)
        except Exception as exc:
            self._update(lambda d: d.update(
                phase="failed", failure=f"回退规划失败: {exc}"))
            return
        if not steps:
            # 无需回退动作（实际已是发布前版本）：先落盘回退记录再收尾
            self._update(lambda d: d.update(
                phase="rolling_back",
                rollback={"steps": [], "in_flight": [], "steps_done": [],
                          "switches_done": 0, "switches_limit": limit,
                          "start_versions": dict(live), "result": None}))
            self._finish_rollback(restored=live, switches_used=0, limit=limit)
            return
        self._update(lambda d: d.update(
            phase="rolling_back",
            rollback={"steps": steps,
                      "in_flight": [],
                      "steps_done": [],
                      "switches_done": 0,
                      "switches_limit": limit,
                      "start_versions": dict(live),
                      "result": None}))

    def _tick_rollback(self):
        state = self._snapshot()
        rb = state["rollback"]
        limit = rb["switches_limit"]

        # 1) 对账在途回退切换：按“实际版本是否已离开发起时版本”记账。
        #    这样即使发布端在切换已生效、尚未记账时重启，也不会漏记或
        #    重复计数；请求丢失（重启）则按原目标补发。
        if rb["in_flight"]:
            now = time.time()
            still = []
            done = []
            retry = []
            exhausted = []
            for item in rb["in_flight"]:
                try:
                    actual = request(self.services[item["service"]], "GET",
                                     "/state", timeout=1.5)["version"]
                except LostResponse:
                    actual = None
                if actual is not None and actual != item["from"]:
                    done.append({**item, "actual": actual})
                elif now - item["issued_at"] < RETRY_SECONDS:
                    still.append(item)  # 窗口内：等结果，不补发
                elif actual is not None and item.get(
                        "attempts", 0) < MAX_STEP_ATTEMPTS:
                    # 窗口外仍未生效：按原目标补发一次，刷新计时
                    retry.append({**item, "issued_at": now,
                                  "attempts": item.get("attempts", 0) + 1})
                elif actual is not None:
                    exhausted.append(item)  # 重试用尽仍未生效
                else:
                    still.append(item)  # 连不上：保留原项，下轮再查

            if exhausted:
                self._update(lambda d: d.update(
                    phase="failed",
                    failure=f"回退切换补发 {MAX_STEP_ATTEMPTS} 次仍未生效: "
                            f"{[(i['service'], i['to']) for i in exhausted]}"))
                return
            if done or len(still) != len(rb["in_flight"]):
                def apply(d):
                    d["rollback"]["in_flight"] = still + retry
                    d["rollback"]["switches_done"] += len(done)
                    for item in done:
                        d["rollback"]["steps_done"].append(
                            {"service": item["service"],
                             "to": item["actual"]})
                self._update(apply)
            if retry:
                self._dispatch(-1, [(item["service"], item["to"])
                                    for item in retry])
            return

        # 2) 每轮都从实际生效状态重算剩余回退步：中途重启、某步被拒或
        #    实际状态偏离计划时都以真实状态为准；已用次数继续计入预算。
        live = self.live_versions()
        initial = state["plan"]["initial_versions"]
        if live == initial:
            self._finish_rollback(
                restored=live,
                switches_used=rb["switches_done"],
                limit=limit)
            return
        try:
            steps = self._plan_rollback_steps(state, live, rb["switches_done"])
        except Exception as exc:
            self._update(lambda d: d.update(
                phase="failed", failure=f"回退重规划失败: {exc}"))
            return
        if not steps:
            self._finish_rollback(
                restored=live, switches_used=rb["switches_done"], limit=limit)
            return
        step = steps[0]
        name, ver = step["service"], step["to"]
        after = dict(live)
        after[name] = ver
        edges = [{**e, "_supported": planner._supported(e)}
                 for e in state["spec"]["calls"]]
        if not planner.batch_is_safe(live, after, edges):
            self._update(lambda d: d.update(
                phase="failed",
                failure=f"回退切换 {name}->{ver} 在 {live} 下存在"
                        "不兼容中间态"))
            return
        items = [{"service": name, "to": ver, "from": live[name],
                  "issued_at": time.time()}]
        self._update(lambda d: (
            d["rollback"].update(steps=steps, in_flight=items)))
        self._dispatch(-1, [(name, ver)])


    def _finish_rollback(self, restored, switches_used, limit):
        state = self._snapshot()
        initial = state["plan"]["initial_versions"]
        if restored != initial:
            self._update(lambda d: d.update(
                phase="failed",
                failure=f"回退收尾版本不符: 实际={restored} 发布前={initial}"))
            return
        verified = self.verify_all()
        if not verified["ok"]:
            self._update(lambda d: d.update(
                phase="failed", failure=f"回退后兼容性实证失败: {verified}"))
            return
        self._update(lambda d: (
            d["rollback"].update(
                result={"restored_versions": initial,
                        "switches_used": switches_used,
                        "within_limit": switches_used <= limit,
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
