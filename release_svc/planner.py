"""离线发布规划器。

输入规格（见 examples/spec_demo.json）：
{
  "services": [
    {
      "name": "a",
      "initial": "1.0.0",
      "target": "3.0.0",
      "allowed_jumps": [{"from": "1.0.0", "to": "2.0.0"}, ...]
    }, ...
  ],
  "calls": [
    {"caller": "a", "callee": "b",
     "supported_pairs": [{"caller": "1.0.0", "callee": "1.0.0"}, ...]}
  ]
}

规划目标（两条硬约束，缺一不可）：
- 每个服务沿 allowed_jumps（**有向**）走路径，允许经过过渡版本；
- 每一批里每个服务最多切换一次，切换顺序由服务自己决定，因此批内
  “任意先后顺序、任意中间子集”都必须满足全部调用关系的支持组合；
- 批次数不超过 max_batches；
- 对每一批**可能部分生效**的任意状态，以及发布完成态，都必须能在
  max_rollback_switches 次**有向**切换内、全程兼容地回到发布前的实际
  版本。回退可以使用前向没有走过的过渡版本，但同样只允许走
  allowed_jumps 显式声明的方向。

双预算是两个独立维度：前向切换总数只受批数（每批每服务至多一次）约束，
不再被回退切换上限直接限制；回退成本只取决于“从某个状态沿有向边回到
发布前版本”的最短兼容路径长度。因此前向切换数高于回退成本仍可能可发布。

找不到同时满足上述条件的批次安排时抛 PlanError。
"""

from collections import deque
from heapq import heappop, heappush


class PlanError(Exception):
    """规格非法或在两项上限内找不到可行发布计划。"""


# --------------------------------------------------------------- 规格解析
def _validate(spec):
    services = spec.get("services")
    calls = spec.get("calls", [])
    if not services or not isinstance(services, list):
        raise PlanError("spec.services 必须是非空列表")
    names = []
    for svc in services:
        name = svc.get("name")
        if not name:
            raise PlanError("每个服务都必须有 name")
        if name in names:
            raise PlanError(f"服务名重复: {name}")
        names.append(name)
        if not svc.get("initial") or not svc.get("target"):
            raise PlanError(f"服务 {name} 缺少 initial/target")
        for jump in svc.get("allowed_jumps", []):
            if "from" not in jump or "to" not in jump:
                raise PlanError(f"服务 {name} 的 allowed_jumps 条目缺少 from/to")
    for edge in calls:
        if edge.get("caller") not in names or edge.get("callee") not in names:
            raise PlanError(f"调用关系引用了未知服务: {edge}")
        for pair in edge.get("supported_pairs", []):
            if "caller" not in pair or "callee" not in pair:
                raise PlanError(f"调用关系 {edge.get('caller')}->{edge.get('callee')} "
                                "的 supported_pairs 条目缺少 caller/callee")
    return names


def _adjacency(svc):
    """有向邻接表：只保留 allowed_jumps 显式声明的方向。"""
    adj = {}
    for jump in svc.get("allowed_jumps", []):
        adj.setdefault(jump["from"], set()).add(jump["to"])
    return adj


def _supported(edge):
    return {(p["caller"], p["callee"]) for p in edge.get("supported_pairs", [])}


def _context(spec):
    """一次解析出名称、服务表、有向邻接表与带支持集的调用边。"""
    names = _validate(spec)
    services = {s["name"]: s for s in spec["services"]}
    adj = {name: _adjacency(services[name]) for name in names}
    edges = [{**e, "_supported": _supported(e)} for e in spec["calls"]]
    return names, services, adj, edges


def _make_compatible(names, edges):
    def compatible(state):
        versions = dict(zip(names, state))
        for edge in edges:
            pair = (versions[edge["caller"]], versions[edge["callee"]])
            if pair not in edge["_supported"]:
                return False
        return True
    return compatible


def enumerate_paths(svc, start=None):
    """列出从 start（默认 initial）到 target 的全部无环有向路径。

    只使用 allowed_jumps 显式声明的方向；允许经过过渡版本。
    """
    adj = _adjacency(svc)
    start = svc["initial"] if start is None else start
    goal = svc["target"]
    results = []

    def dfs(node, path):
        if node == goal:
            results.append(list(path))
            return
        for nxt in sorted(adj.get(node, ())):
            if nxt in path:  # 有向图里成环的边不参与可行路径
                continue
            path.append(nxt)
            dfs(nxt, path)
            path.pop()

    dfs(start, [start])
    if not results:
        raise PlanError(f"服务 {svc['name']} 从 {start} 到 {goal} 不存在符合 "
                        "allowed_jumps 的路径（可借助过渡版本）")
    return results


# ------------------------------------------------------------ 兼容性校验
def batch_is_safe(versions_before, versions_after, edges):
    """校验一个批次的全部中间状态都兼容。

    批内每个服务最多切一次、切换顺序由服务自行决定，因此要求新老版本
    构成的任意子集组合（共 2**k 个状态）下，每条调用关系的两端版本组合
    都在 supported_pairs 中。edges 中每条需带 "_supported" 集合。
    """
    names = list(versions_before)
    choices = [(versions_before[n], versions_after[n]) for n in names]
    for mask in range(1 << len(names)):
        # 每个服务独立决定取老版本(0)还是新版本(1)，覆盖批内任意切换顺序
        # 产生的全部 2**k 个中间状态
        state = {
            name: choices[i][1 if (mask >> i) & 1 else 0]
            for i, name in enumerate(names)
        }
        for edge in edges:
            pair = (state[edge["caller"]], state[edge["callee"]])
            if pair not in edge["_supported"]:
                return False
    return True


# -------------------------------------------------------- 回退可达性（有向）
def _rollback_distances(adj, edges, names, target_state, limit):
    """反向 BFS：算出各状态沿**显式有向边**回到 target_state 的最少切换数。

    反向搜索时把声明边 from->to 当作 to->from 遍历，因此每个前驱状态到
    target_state 恰好对应一条由声明方向组成的前向回退路径。只有路径上
    每个状态都兼容才会被收录；返回 {state: switches}，仅含次数 <= limit
    且全程兼容的状态。target_state 本身不兼容时返回空表。

    回退允许经过前向未走过的版本，也能先把某服务继续往前切到带返回边的
    过渡版本，只要最终沿声明方向回到 target。
    """
    compatible = _make_compatible(names, edges)
    if not compatible(target_state):
        return {}

    radj = {name: {} for name in names}
    for name in names:
        for src, dsts in adj[name].items():
            for dst in dsts:
                radj[name].setdefault(dst, set()).add(src)

    dist = {target_state: 0}
    queue = deque([target_state])
    while queue:
        state = queue.popleft()
        depth = dist[state]
        if depth >= limit:
            continue
        for i, name in enumerate(names):
            for prev in radj[name].get(state[i], ()):
                pred = state[:i] + (prev,) + state[i + 1:]
                if pred in dist or not compatible(pred):
                    continue
                dist[pred] = depth + 1
                queue.append(pred)
    return dist


def find_rollback_path(spec, from_versions, target_versions, max_switches):
    """从实际生效状态出发，找一条回到 target_versions 的回退路径。

    只使用 allowed_jumps 显式声明的方向；允许经过前向未走过的过渡版本；
    路径上的所有状态都必须兼容。返回最短路径，每步形如
    {"service": name, "to": ver}；在 max_switches 内无路可走、起止状态
    不兼容或字段缺失时返回 None。
    """
    if not isinstance(max_switches, int) or max_switches < 0:
        return None
    names, _services, adj, edges = _context(spec)
    if any(n not in from_versions or n not in target_versions for n in names):
        return None
    start = tuple(from_versions[n] for n in names)
    goal = tuple(target_versions[n] for n in names)
    compatible = _make_compatible(names, edges)
    if not compatible(start) or not compatible(goal):
        return None
    if start == goal:
        return []

    parent = {start: None}
    move = {}
    dist = {start: 0}
    queue = deque([start])
    while queue:
        state = queue.popleft()
        depth = dist[state]
        if depth >= max_switches:
            continue
        for i, name in enumerate(names):
            for nxt in sorted(adj[name].get(state[i], ())):
                nxt_state = state[:i] + (nxt,) + state[i + 1:]
                if nxt_state in dist or not compatible(nxt_state):
                    continue
                dist[nxt_state] = depth + 1
                parent[nxt_state] = state
                move[nxt_state] = (name, nxt)
                if nxt_state == goal:
                    steps = []
                    cursor = goal
                    while parent[cursor] is not None:
                        svc_name, ver = move[cursor]
                        steps.append({"service": svc_name, "to": ver})
                        cursor = parent[cursor]
                    steps.reverse()
                    return steps
                queue.append(nxt_state)
    return None


# ------------------------------------------------------------------ 规划器
def _versions_of(names, state):
    return dict(zip(names, state))


def build_plan(spec, max_batches, max_rollback_switches,
               initial_versions=None):
    """返回满足双预算的最优计划。

    最优含义：先批次数最少，再前向切换次数最少。搜索状态是“各服务当前
    实际版本”的元组，一步 = 一个兼容批次（子集服务各沿一条有向 jump
    前进一次）。候选批次必须通过两条校验：
      1. 批内任意中间子集都兼容（batch_is_safe 的语义）；
      2. 批内任意中间子集以及批次终态，都能在 max_rollback_switches 次
         有向切换内、全程兼容地回到发布前实际版本（初始状态）。

    initial_versions 可显式给出“发布前实际版本”（发布端在受理计划时
    直接查夹具得到）；缺省时退回规格里的 initial。

    返回结构：
    {
      "batches": [{"services": {"a": "2.0.0", ...}}, ...],
      "total_batches": int,
      "total_switches": int,
      "service_paths": {"a": ["1.0.0", ...], ...},
      "max_batches": int, "max_rollback_switches": int,
      "initial_versions": {...}, "target_versions": {...},
    }
    找不到时抛 PlanError。
    """
    if not isinstance(max_batches, int) or max_batches < 1:
        raise PlanError("max_batches 必须是 >=1 的整数")
    if not isinstance(max_rollback_switches, int) or max_rollback_switches < 0:
        raise PlanError("max_rollback_switches 必须是 >=0 的整数")

    names, services, adj, edges = _context(spec)
    initial_versions = dict(initial_versions or {})

    def start_version(name):
        return initial_versions.get(name, services[name]["initial"])

    # 可达性校验（也给出更友好的错误信息）：从发布前实际版本出发
    for name in names:
        enumerate_paths(services[name], start=start_version(name))

    init_state = tuple(start_version(name) for name in names)
    goal_state = tuple(services[name]["target"] for name in names)

    def versions_of(state):
        return _versions_of(names, state)

    compatible = _make_compatible(names, edges)
    if not compatible(init_state):
        raise PlanError("发布前的初始状态本身就不满足调用兼容性，拒绝规划")

    # 回退预算预检：一次反向 BFS 得到所有“能在限额内回到初始状态”的状态。
    rollback_dist = _rollback_distances(
        adj, edges, names, init_state, max_rollback_switches)

    n = len(names)

    def batch_states(base_state, picks):
        """枚举批次内每服务取老/新版本的全部 2**k 个中间状态。"""
        for mask in range(1 << len(picks)):
            state = list(base_state)
            for j, (idx, nxt) in enumerate(picks):
                if (mask >> j) & 1:
                    state[idx] = nxt
            yield tuple(state)

    def batch_fully_safe(base_state, picks):
        # 先做兼容性校验，再做有向回退可达性校验；同一组中间状态复用
        for state in batch_states(base_state, picks):
            if state not in rollback_dist:
                return False
        return True

    # best-first：按 (批次数, 前向切换次数) 出队，先到目标即最优
    pq = [(0, 0, init_state)]
    best = {init_state: (0, 0)}
    parent = {init_state: None}
    parent_move = {}

    def consider(base_state, batches_used, switches_used, picked, idx):
        if idx == n:
            if not picked:
                return
            next_state = list(base_state)
            for i, nxt in picked:
                next_state[i] = nxt
            next_state_t = tuple(next_state)
            # 批内任意中间子集既要兼容，也要能在回退限额内回到初始版本
            if not batch_fully_safe(base_state, picked):
                return
            cost = (batches_used + 1, switches_used + len(picked))
            if cost[0] > max_batches:
                return
            if cost < best.get(next_state_t, (10**9, 10**9)):
                best[next_state_t] = cost
                parent[next_state_t] = base_state
                parent_move[next_state_t] = {
                    names[i]: nxt for i, nxt in picked}
                heappush(pq, (cost[0], cost[1], next_state_t))
            return
        # 服务 idx 不参与本批
        consider(base_state, batches_used, switches_used, picked, idx + 1)
        # 服务 idx 参与本批：沿任意一条有向 jump 前进一步
        for nxt in sorted(adj[names[idx]].get(base_state[idx], ())):
            consider(base_state, batches_used, switches_used,
                     picked + [(idx, nxt)], idx + 1)

    found_cost = None
    while pq:
        batches_used, switches_used, state = heappop(pq)
        if best[state] != (batches_used, switches_used):
            continue  # 已被更优条目覆盖
        if state == goal_state:
            found_cost = (batches_used, switches_used)
            break
        if batches_used >= max_batches:
            continue
        consider(state, batches_used, switches_used, [], 0)

    if found_cost is None:
        raise PlanError(
            "在给定上限内找不到兼容的发布计划："
            f"批次上限={max_batches}，回退切换次数上限="
            f"{max_rollback_switches}。需保证每批任意部分生效状态与完成态"
            "都能沿 allowed_jumps 的显式方向、在回退切换限额内兼容回到"
            "发布前版本；请放宽上限、补充带返回方向的有向跳转或兼容组合。"
        )

    # 回溯批次
    batches = []
    cur = goal_state
    while parent[cur] is not None:
        batches.append({"services": parent_move[cur]})
        cur = parent[cur]
    batches.reverse()

    # 推导每个服务计划走过的版本序列
    service_paths = {name: [start_version(name)] for name in names}
    for batch in batches:
        for svc_name, ver in batch["services"].items():
            service_paths[svc_name].append(ver)

    return {
        "batches": batches,
        "total_batches": found_cost[0],
        "total_switches": found_cost[1],
        "service_paths": service_paths,
        "max_batches": max_batches,
        "max_rollback_switches": max_rollback_switches,
        "initial_versions": versions_of(init_state),
        "target_versions": versions_of(goal_state),
    }


def assert_rollback_safety(spec, batch, before_versions):
    """单批切换的全子集兼容校验（保留给外部/测试使用的便捷入口）。"""
    edges = [{**e, "_supported": _supported(e)} for e in spec["calls"]]
    after = dict(before_versions)
    after.update(batch)
    return batch_is_safe(before_versions, after, edges)
