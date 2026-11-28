"""极简 HTTP 客户端（标准库 urllib），发布端与测试共用。"""

import json
import socket
import urllib.error
import urllib.request


class ServiceError(Exception):
    """对端返回了明确的错误响应。"""

    def __init__(self, status, message):
        super().__init__(f"HTTP {status}: {message}")
        self.status = status
        self.message = message


class LostResponse(Exception):
    """请求已发出，但无法确认对端处理结果（连接断开/超时/对端重启）。

    这正是“服务已切换、发布端尚未收到结果就重启”场景在运行期的表现：
    调用方不得臆断结果，必须重新查询对端实际版本后再决定补做还是跳过。
    """


def request(base_url, method, path, payload=None, timeout=3.0):
    url = base_url.rstrip("/") + path
    data = None
    headers = {"Accept": "application/json"}
    if payload is not None:
        data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            body = resp.read().decode("utf-8")
            return json.loads(body) if body else {}
    except urllib.error.HTTPError as exc:
        try:
            detail = json.loads(exc.read().decode("utf-8"))
            message = detail.get("error", str(exc))
        except Exception:
            message = str(exc)
        raise ServiceError(exc.code, message) from None
    except (urllib.error.URLError, socket.timeout, ConnectionError,
            json.JSONDecodeError, OSError) as exc:
        raise LostResponse(str(exc)) from None
