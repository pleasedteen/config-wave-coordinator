"""本地配置发布服务（仅依赖 Python 标准库）。

模块划分：
- planner    : 离线发布规划（过渡版本、兼容批次、双上限可行性）
- fixture    : 本地服务夹具（独立保存实际版本、发起本地兼容性调用）
- store      : 原子写入的 JSON 持久化
- client     : 极简 HTTP 客户端
- orchestrator: 发布编排状态机（暂停 / 续发 / 回退 / 重启接手）
- launcher   : 在本机拉起一组夹具与发布端
"""

__all__ = ["planner", "fixture", "store", "client", "orchestrator", "launcher"]
