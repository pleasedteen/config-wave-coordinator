"""端到端自动化测试。

运行：python3 -I tests/run_all_tests.py
要求 80 秒内输出可读结果（依赖仅标准库，无安装步骤）。
"""

import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from release_svc import planner  # noqa: E402
from release_svc.client import ServiceError  # noqa: E402
from tests.helpers import Cluster, load_spec  # noqa: E402

RESULTS = []


def case(name):
    def deco(fn):
        fn.case_name = name
        return fn
    return deco


# ---------------------------------------------------------------- 1. 规划器
@case("1. 规划器：过渡版本/批内全子集安全/双上限可行性")
def test_planner():
    spec = load_spec("spec_demo.json")
    plan = planner.build_plan(spec, max_batches=6, max_rollback_switches=6)
    assert plan["total_batches"] <= 6
    assert plan["total_switches"] <= 6
    # 每批都是“每服务最多一次”
    for batch in plan["batches"]:
        assert len(batch["services"]) <= len(spec["services"])
    # 起点与终点正确
    live = dict(plan["initial_versions"])
    for batch in plan["batches"]:
        live.update(batch["services"])
    assert live == plan["target_versions"]
    # 每批的任意中间子集都显式过一遍安全校验
    edges = [{**e, "_supported": planner._supported(e)} for e in spec["calls"]]
    cursor = dict(plan["initial_versions"])
    for batch in plan["batches"]:
        after = dict(cursor)
        after.update(batch["services"])
        assert planner.batch_is_safe(cursor, after, edges), batch
        cursor = after
    # 过紧上限必须被拒绝（启动前确认双上限同时满足）
    for tight in ((2, 6), (6, 3), (1, 6)):
        try:
            planner.build_plan(spec, *tight)
        except planner.PlanError:
            pass
        else:
            raise AssertionError(f"上限 {tight} 本应不可行却通过了")
    # 非法跳转规格要报错
    bad = {
        "services": [{"name": "s", "initial": "1", "target": "3",
                      "allowed_jumps": [{"from": "1", "to": "2"}]}],
        "calls": [],
    }
    try:
        planner.build_plan(bad, 5, 5)
    except planner.PlanError:
        pass
    else:
        raise AssertionError("不可达目标规格本应报错")


# -------------------------------------------------- 2. 完整发布 + 完成后回退
@case("2. 完整发布：批次推进、每批兼容实证、完成后回退到发布前版本")
def test_full_release_and_rollback():
    spec = load_spec("spec_demo.json")
    cluster = Cluster(spec)
    try:
        cluster.api("POST", "/plan", {
            "spec": spec, "max_batches": 6, "max_rollback_switches": 6})
        cluster.api("POST", "/start")
        status = cluster.wait_phase("done")
        assert status["live_versions"] == {
            "a": "3.0.0", "b": "3.0.0", "c": "3.0.0"}
        assert status["progress"]["batches_done"] == 4
        verified = cluster.api("GET", "/verify")
        assert verified["ok"], verified
        # 每个夹具独立保存实际版本
        for name in ("a", "b", "c"):
            data = cluster.read_fixture_version_file(name)
            assert data["version"] == "3.0.0"
        # 完成后回退
        cluster.api("POST", "/rollback")
        status = cluster.wait_phase("rolled_back")
        assert status["live_versions"] == {
            "a": "1.0.0", "b": "1.0.0", "c": "1.0.0"}
        rb = status["rollback"]["result"]
        assert rb["switches_used"] <= 6
        assert rb["within_limit"] and rb["verified"]
        assert cluster.api("GET", "/verify")["ok"]
    finally:
        cluster.stop()


# -------------------------------------------------- 3. 暂停 / 续发 / 重启接手
@case("3. 暂停续发：发布端重启后接手，保留暂停请求，补做仍算原批")
def test_pause_resume_restart():
    spec = load_spec("spec_demo.json")
    cluster = Cluster(spec)
    try:
        cluster.api("POST", "/plan", {
            "spec": spec, "max_batches": 6, "max_rollback_switches": 6})
        cluster.api("POST", "/start")
        cluster.wait_phase("releasing")
        cluster.api("POST", "/pause")
        status = cluster.wait_phase("paused")
        # 受理暂停后绝不开新批
        paused_batch = status["batch_index"]
        time.sleep(0.4)
        again = cluster.api("GET", "/status")
        assert again["phase"] == "paused"
        assert again["batch_index"] == paused_batch
        # 发布端重启：暂停请求持久化，重启后仍处于暂停
        cluster.restart_orchestrator()
        status = cluster.wait_phase("paused")
        assert status["pause_requested"] is True
        # 续发后完成发布
        cluster.api("POST", "/resume")
        status = cluster.wait_phase("done")
        assert status["live_versions"] == {
            "a": "3.0.0", "b": "3.0.0", "c": "3.0.0"}
    finally:
        cluster.stop()


# ----------------------------- 4. 夹具“已切换未回执”+ 发布端重启 + 批内回退
@case("4. 故障注入：已切换未回执即重启，发布端对账补做并在回退上限内恢复")
def test_lost_response_and_partial_rollback():
    spec = load_spec("spec_two.json")
    cluster = Cluster(spec, switch_delay=0.0)
    try:
        cluster.api("POST", "/plan", {
            "spec": spec, "max_batches": 3, "max_rollback_switches": 4})
        cluster.api("POST", "/start")
        # 武装 y 的一次性故障：写盘成功、响应前进程自我重启
        cluster.arm_fault("y")
        status = cluster.wait_phase("releasing")
        # 立刻杀掉发布端：它可能已发出切换但还没完成对账
        time.sleep(0.05)
        cluster.restart_orchestrator()
        # 等发布端把批次对账完（y 实际已是 2.0.0，x 视进度补做）
        deadline = time.time() + 15
        while time.time() < deadline:
            st = cluster.api("GET", "/status")
            if st["phase"] == "done":
                break
            time.sleep(0.05)
        else:
            raise AssertionError("重启接手后发布未完成")
        assert cluster.versions() == {"x": "2.0.0", "y": "2.0.0"}
        # 夹具版本文件证明 y 确实在“无回执”情况下已生效
        assert cluster.read_fixture_version_file("y")["version"] == "2.0.0"
        # 回退到发布前版本，切换次数不超过上限
        cluster.api("POST", "/rollback")
        status = cluster.wait_phase("rolled_back")
        assert status["live_versions"] == {"x": "1.0.0", "y": "1.0.0"}
        assert status["rollback"]["result"]["switches_used"] <= 4
        assert status["rollback"]["result"]["verified"]
    finally:
        cluster.stop()


# ------------------------------------------- 5. 批内部分生效状态下直接回退
@case("5. 批内部分生效：只切了一部分时回退，中间状态保持兼容")
def test_partial_batch_rollback():
    spec = load_spec("spec_two.json")
    cluster = Cluster(spec, switch_delay=0.15)
    try:
        cluster.api("POST", "/plan", {
            "spec": spec, "max_batches": 3, "max_rollback_switches": 4})
        cluster.api("POST", "/start")
        # 同批 x/y 并发切换，等待出现“只切了一个”的中间状态
        observed_partial = False
        deadline = time.time() + 10
        while time.time() < deadline:
            versions = cluster.versions()
            distinct = set(versions.values())
            if len(distinct) > 1:
                # 中间状态也必须兼容
                assert cluster.api("GET", "/verify")["ok"]
                observed_partial = True
                cluster.api("POST", "/rollback")
                break
            time.sleep(0.01)
        assert observed_partial, "未观察到批内部分生效状态"
        status = cluster.wait_phase("rolled_back")
        assert status["live_versions"] == {"x": "1.0.0", "y": "1.0.0"}
        assert status["rollback"]["result"]["switches_used"] <= 4
    finally:
        cluster.stop()


# ------------------------------------------- 6. 回退重启：回退意图持久化
@case("6. 回退重启：回退途中发布端重启，请求与进度不丢失，最终恢复")
def test_rollback_survives_restart():
    spec = load_spec("spec_demo.json")
    cluster = Cluster(spec)
    try:
        cluster.api("POST", "/plan", {
            "spec": spec, "max_batches": 6, "max_rollback_switches": 6})
        cluster.api("POST", "/start")
        cluster.wait_phase("done")
        cluster.api("POST", "/rollback")
        cluster.wait_phase("rolling_back")
        # 回退进行中再杀发布端
        time.sleep(0.05)
        cluster.restart_orchestrator()
        status = cluster.wait_phase("rolled_back")
        assert status["live_versions"] == {
            "a": "1.0.0", "b": "1.0.0", "c": "1.0.0"}
        assert status["rollback_requested"] is True
        assert status["rollback"]["result"]["verified"]
    finally:
        cluster.stop()


# ------------------------------------------- 7. HTTP 级前置校验与操作入口
@case("7. 操作入口：上限不可行拒绝启动；/status、/versions、/verify 可读")
def test_http_preflight_and_endpoints():
    spec = load_spec("spec_demo.json")
    cluster = Cluster(spec)
    try:
        # 双上限无法同时满足时，/plan 直接 409，发布不会启动
        rejected = False
        try:
            cluster.api("POST", "/plan", {
                "spec": spec, "max_batches": 1,
                "max_rollback_switches": 6})
        except ServiceError as exc:
            rejected = exc.status == 409
        assert rejected, "不可行计划本应被拒绝"
        # 可行计划
        cluster.api("POST", "/plan", {
            "spec": spec, "max_batches": 6, "max_rollback_switches": 6})
        status = cluster.api("GET", "/status")
        assert status["phase"] == "planned"
        assert status["plan"]["total_batches"] == 4
        versions = cluster.api("GET", "/versions")["versions"]
        assert versions == {"a": "1.0.0", "b": "1.0.0", "c": "1.0.0"}
        verified = cluster.api("GET", "/verify")
        assert verified["ok"]
    finally:
        cluster.stop()

    # 无调用关系的单服务规格（过渡版本）：两跳即可完成
    single = {
        "services": [{"name": "solo", "initial": "1", "target": "3",
                      "allowed_jumps": [
                          {"from": "1", "to": "2"},
                          {"from": "2", "to": "3"}]}],
        "calls": [],
    }
    solo_cluster = Cluster(single)
    try:
        solo_cluster.api("POST", "/plan", {
            "spec": single, "max_batches": 2, "max_rollback_switches": 2})
        solo_cluster.api("POST", "/start")
        st = solo_cluster.wait_phase("done")
        assert st["live_versions"] == {"solo": "3"}
    finally:
        solo_cluster.stop()


CASES = [test_planner, test_full_release_and_rollback,
         test_pause_resume_restart, test_lost_response_and_partial_rollback,
         test_partial_batch_rollback, test_rollback_survives_restart,
         test_http_preflight_and_endpoints]


def main():
    start = time.time()
    print("=" * 68)
    print("本地配置发布服务 自动化测试（仅标准库，80 秒限时）")
    print("=" * 68)
    failures = 0
    for fn in CASES:
        t0 = time.time()
        try:
            fn()
        except Exception as exc:
            failures += 1
            print(f"[FAIL] {fn.case_name} ({time.time() - t0:.1f}s)")
            import traceback
            traceback.print_exc()
        else:
            print(f"[PASS] {fn.case_name} ({time.time() - t0:.1f}s)")
    elapsed = time.time() - start
    print("-" * 68)
    total = len(CASES)
    if failures == 0:
        print(f"全部通过：{total}/{total}，用时 {elapsed:.1f}s（限时 80s）")
        rc = 0
    else:
        print(f"失败 {failures}/{total}，用时 {elapsed:.1f}s")
        rc = 1
    assert elapsed < 80, f"测试耗时 {elapsed:.1f}s 超过 80s 要求"
    print("=" * 68)
    return rc


if __name__ == "__main__":
    raise SystemExit(main())
