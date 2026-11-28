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

规划目标：
- 每个服务沿 allowed_jumps（有向）走路径，允许经过过渡版本；
- 每一批里每个服务最多切换一次，切换顺序由服务自己决定，因此批内
  “任意先后顺序、任意中间子集”都必须满足全部调用关系的支持组合；
- 批次数不超过 max_batches，完整发布的实际切换次数不超过
  max_rollback_switches（回退沿已走路径反向切回，切换次数与前向相同，
  该上限因此同时约束发布与任何进度下的回退）。
"""

from heapq import heappop, heappush


class PlanError(Exception):
    """规格非法或在两项上限内找不到可行发布计划。"""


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
    adj = {}
    for jump in svc.get("allowed_jumps", []):
        adj.setdefault(jump["from"], set()).add(jump["to"])
    return adj


def _supported(edge):
    return {(p["caller"], p["callee"]) for p in edge.get("supported_pairs", [])}


def enumerate_paths(svc):
    """列出从 initial 到 target 的全部无环有向路径（允许经过过渡版本）。"""
    adj = _adjacency(svc)
    start, goal = svc["initial"], svc["target"]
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


def build_plan(spec, max_batches, max_rollback_switches):
    """返回满足两项上限的最优计划。

    最优含义：先批次数最少，再总切换次数最少。搜索状态是“各服务当前
    实际版本”的元组，一步 = 一个兼容批次（子集服务各沿一条有向 jump
    前进一次）。返回结构：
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

    names = _validate(spec)
    services = {s["name"]: s for s in spec["services"]}
    adj = {name: _adjacency(services[name]) for name in names}
    edges = [{**e, "_supported": _supported(e)} for e in spec["calls"]]

    # 可达性校验（也给出更友好的错误信息）
    for name in names:
        enumerate_paths(services[name])

    init_state = tuple(services[name]["initial"] for name in names)
    goal_state = tuple(services[name]["target"] for name in names)

    def versions_of(state):
        return dict(zip(names, state))

    if not batch_is_safe(versions_of(init_state), versions_of(init_state), edges):
        raise PlanError("发布前的初始状态本身就不满足调用兼容性，拒绝规划")

    # best-first：按 (批次数, 切换次数) 出队，先到目标即最优
    pq = [(0, 0, init_state)]
    best = {init_state: (0, 0)}
    parent = {init_state: None}       # 上一个状态
    parent_move = {}                  # 状态 -> 本批切换 {服务: 新版本}

    n = len(names)

    def consider(base_state, cur_versions, picked, idx):
        """对选定服务子集递归展开“每服务一个候选 jump”的全部组合。"""
        if idx == n:
            if not picked:
                return
            next_state = list(base_state)
            move = {}
            for i, nxt in picked:
                next_state[i] = nxt
                move[names[i]] = nxt
            next_state_t = tuple(next_state)
            next_versions = versions_of(next_state_t)
            if not batch_is_safe(cur_versions, next_versions, edges):
                return
            cost = (batches_used + 1, switches_used + len(picked))
            if cost[0] > max_batches or cost[1] > max_rollback_switches:
                return
            if cost < best.get(next_state_t, (10**9, 10**9)):
                best[next_state_t] = cost
                parent[next_state_t] = base_state
                parent_move[next_state_t] = dict(move)
                heappush(pq, (cost[0], cost[1], next_state_t))
            return
        # 服务 idx 不参与本批
        consider(base_state, cur_versions, picked, idx + 1)
        # 服务 idx 参与本批：沿任意一条有向 jump 前进一步
        for nxt in adj[names[idx]].get(base_state[idx], ()):
            consider(base_state, cur_versions, picked + [(idx, nxt)], idx + 1)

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
        cur_versions = versions_of(state)
        consider(state, cur_versions, [], 0)

    if found_cost is None:
        raise PlanError(
            "在给定上限内找不到兼容的发布计划："
            f"批次上限={max_batches}，回退切换次数上限={max_rollback_switches}。"
            "请放宽上限、补充 allowed_jumps 过渡版本或 supported_pairs 兼容组合。"
        )

    # 回溯批次
    batches = []
    cur = goal_state
    while parent[cur] is not None:
        batches.append({"services": parent_move[cur]})
        cur = parent[cur]
    batches.reverse()

    # 推导每个服务实际走过的版本序列（回退即沿该序列反向）
    service_paths = {name: [services[name]["initial"]] for name in names}
    live = dict(zip(names, init_state))
    for batch in batches:
        for svc_name, ver in batch["services"].items():
            service_paths[svc_name].append(ver)
            live[svc_name] = ver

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
    """回退批次的兼容性校验，供编排端实际回退时调用。

    回退批次同样是“每服务最多切一次、顺序自定”，直接复用批内全子集校验。
    """
    edges = [{**e, "_supported": _supported(e)} for e in spec["calls"]]
    after = dict(before_versions)
    after.update(batch)
    return batch_is_safe(before_versions, after, edges)
