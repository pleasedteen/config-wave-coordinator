"""原子写入的 JSON 持久化，供夹具与发布端共用。"""

import json
import os
import tempfile
from threading import RLock


class JsonStore:
    """带进程内锁的 JSON 文件存储；落盘采用同目录临时文件 + os.replace 原子替换。"""

    def __init__(self, path, default):
        self.path = path
        self._lock = RLock()
        os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
        if not os.path.exists(path):
            self._write(default)
        else:
            # 启动时先校验文件可解析，损坏状态直接暴露而不是静默覆盖
            self._read()

    def _read(self):
        with open(self.path, "r", encoding="utf-8") as fh:
            return json.load(fh)

    def _write(self, data):
        directory = os.path.dirname(os.path.abspath(self.path))
        fd, tmp = tempfile.mkstemp(prefix=".tmp-", dir=directory)
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as fh:
                json.dump(data, fh, ensure_ascii=False, indent=2)
                fh.flush()
                os.fsync(fh.fileno())
            os.replace(tmp, self.path)
        except BaseException:
            if os.path.exists(tmp):
                os.unlink(tmp)
            raise

    def load(self):
        with self._lock:
            return self._read()

    def mutate(self, fn):
        """在锁内读取-修改-原子写回，fn 接收旧数据返回新数据。"""
        with self._lock:
            data = self._read()
            new_data = fn(data)
            if new_data is not None:
                self._write(new_data)
                data = new_data
            return data
