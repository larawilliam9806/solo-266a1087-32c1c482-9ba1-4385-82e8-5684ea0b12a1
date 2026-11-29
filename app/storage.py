"""落盘持久化、写盘闸门与事务回滚（纯标准库，不依赖 Flask）。

设计要点
========
1. **先演算后提交**：每个动作在引擎的隔离副本 :meth:`DrainEngine.clone`
   上执行；只有闸门放行且原子落盘成功，副本才替换正式引擎。
   因此写失败时整次操作的影响（Pod 状态、驱逐额度、FIFO 队列、Pod 序号）
   全部保留操作前的值，值班员可原样重试。
2. **读不阻塞写、写不阻塞读**：读请求只看“上一次已落盘”的引擎快照；
   动作在写盘闸门处挂起等待时不持有服务锁，其他标签页仍可轮询到旧状态。
3. **原子且耐久**：先写临时文件再 ``os.replace`` 原子改名，并对文件与
   目录分别 ``fsync``，崩溃/重启后要么是旧快照、要么是新快照，不会出现半写文件。
4. **写盘闸门**：可暂停“下一次写盘”，随后选择继续写入或模拟写入失败；
   闸门状态自身也落盘，重启后仍保持暂停。
"""

import json
import os
import tempfile
import threading
from datetime import datetime

from .engine import DrainEngine

# 写盘闸门模式
GATE_RUNNING = "RUNNING"    # 正常：写盘直接放行
GATE_PAUSED = "PAUSED"      # 已暂停：下一次写盘在闸门处等待
GATE_FAIL_NEXT = "FAIL_NEXT"  # 下一次写盘模拟失败（失败后闸门回到 PAUSED）

GATE_FILE = "gate.json"
STATE_FILE = "state.json"


class WriteFailure(Exception):
    """写盘闸门模拟的落盘失败（HTTP 层映射为 500，动作整体回滚）。"""


class WriteGate:
    """一次性写盘闸门：暂停下一次写盘，再决定继续或失败。

    闸门是可序列化的持久对象，容器重启后暂停状态不丢失。
    """

    def __init__(self, mode=GATE_RUNNING):
        self._cond = threading.Condition()
        self._mode = mode
        # 当前在闸门处等待的写盘请求数（供页面展示“有 N 次写盘等待中”）
        self._pending = 0

    # ------------------------------------------------------------------ #
    # 序列化（闸门状态随状态文件一起持久化）
    # ------------------------------------------------------------------ #
    def to_dict(self):
        with self._cond:
            return {"mode": self._mode, "pending": 0}

    @classmethod
    def from_dict(cls, data):
        if not isinstance(data, dict):
            raise ValueError("闸门快照格式错误")
        return cls(mode=data.get("mode", GATE_RUNNING))

    # ------------------------------------------------------------------ #
    # 值班员操作
    # ------------------------------------------------------------------ #
    def pause(self):
        """暂停下一次写盘；已暂停时保持幂等。"""
        with self._cond:
            self._mode = GATE_PAUSED
            self._cond.notify_all()
            return self.status()

    def resume(self):
        """继续写入：放行所有在闸门处等待的写盘。"""
        with self._cond:
            self._mode = GATE_RUNNING
            self._cond.notify_all()
            return self.status()

    def fail_next(self):
        """让下一次（或当前正等待的）写盘模拟失败。"""
        with self._cond:
            self._mode = GATE_FAIL_NEXT
            self._cond.notify_all()
            return self.status()

    def status(self):
        with self._cond:
            return {
                "mode": self._mode,
                "paused": self._mode == GATE_PAUSED,
                "pending_writes": self._pending,
            }

    # ------------------------------------------------------------------ #
    # 写盘请求侧
    # ------------------------------------------------------------------ #
    def intercept(self):
        """一次写盘到达闸门时调用。

        * RUNNING：直接放行；
        * PAUSED：阻塞，直到值班员“继续写入”（放行）或“模拟失败”；
        * FAIL_NEXT：立即抛 :class:`WriteFailure`，闸门随后回到 PAUSED，
          便于对同一次演练反复制造失败。
        """
        with self._cond:
            if self._mode == GATE_RUNNING:
                return
            self._pending += 1
            self._cond.notify_all()
            try:
                while self._mode == GATE_PAUSED:
                    self._cond.wait()
                if self._mode == GATE_FAIL_NEXT:
                    # 只让当前一次写盘失败：处理完恢复暂停，后续写盘继续等待
                    self._mode = GATE_PAUSED
                    raise WriteFailure("写盘失败（值班员模拟）：本次操作的全部"
                                       "影响已撤销，可重试")
            finally:
                self._pending -= 1
                self._cond.notify_all()

    def wait_pending(self, count=1, timeout=5.0):
        """测试辅助：等待至少 ``count`` 个写盘在闸门处排队。"""
        with self._cond:
            return self._cond.wait_for(
                lambda: self._pending >= count, timeout=timeout
            )


class StateStore:
    """状态文件的原子耐久读写。"""

    def __init__(self, data_dir):
        self.data_dir = data_dir
        os.makedirs(self.data_dir, exist_ok=True)
        self._state_path = os.path.join(self.data_dir, STATE_FILE)
        self._gate_path = os.path.join(self.data_dir, GATE_FILE)

    def load_state(self):
        """读取上次落盘的引擎快照；文件不存在返回 None。"""
        try:
            with open(self._state_path, "r", encoding="utf-8") as fh:
                return json.load(fh)
        except FileNotFoundError:
            return None

    def load_gate(self):
        try:
            with open(self._gate_path, "r", encoding="utf-8") as fh:
                return json.load(fh)
        except FileNotFoundError:
            return None

    def _atomic_write_json(self, path, payload):
        """临时文件 + fsync + 原子改名，保证读者永远只看到完整文件。"""
        directory = os.path.dirname(path)
        fd, tmp_path = tempfile.mkstemp(
            prefix=".tmp-", suffix=".json", dir=directory
        )
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as fh:
                json.dump(payload, fh, ensure_ascii=False, indent=1)
                fh.flush()
                os.fsync(fh.fileno())
            os.replace(tmp_path, path)
            # 目录项变更也要落盘，重启后改名才保证可见
            dir_fd = os.open(directory, os.O_RDONLY)
            try:
                os.fsync(dir_fd)
            finally:
                os.close(dir_fd)
        except BaseException:
            try:
                os.unlink(tmp_path)
            except FileNotFoundError:
                pass
            raise

    def persist_gate(self, gate):
        """只耐久化闸门状态（值班员的暂停/继续/失败指令本身也要抗重启）。"""
        self._atomic_write_json(self._gate_path, gate.to_dict())

    def persist(self, engine, gate, intercept=True):
        """先过写盘闸门，再把引擎快照与闸门状态原子落盘。

        ``intercept=False`` 仅供进程启动时的初始化/恢复落盘使用，
        避免恢复一个 PAUSED 闸门后被自己的闸门阻塞。
        """
        if intercept:
            gate.intercept()
        document = {
            "saved_at": datetime.now().isoformat(timespec="seconds"),
            "engine": engine.to_dict(),
            "gate": gate.to_dict(),
        }
        self._atomic_write_json(self._state_path, document)
        # 闸门单独也存一份：即使状态文件写入被打断，暂停意图也不丢
        self._atomic_write_json(self._gate_path, gate.to_dict())
        return document["saved_at"]


class DrillService:
    """对外的演练服务：事务化执行动作并管理已落盘的引擎。"""

    def __init__(self, data_dir):
        self._store = StateStore(data_dir)
        self._lock = threading.RLock()

        saved = self._store.load_state()
        if saved is not None:
            self._engine = DrainEngine.from_dict(saved["engine"])
            # gate.json 由闸门指令独立耐久化，比 state.json 内嵌的闸门状态更新
            gate_data = self._store.load_gate() or saved.get("gate")
            self._gate = WriteGate.from_dict(gate_data or {})
            with self._engine._lock:  # noqa: SLF001 - 同包受控访问
                self._engine._log(  # noqa: SLF001
                    "SYSTEM", "容器重启后已恢复上次落盘的演练现场"
                )
            # 恢复提示也落盘；启动落盘绕过闸门，避免被持久化的 PAUSED 卡死
            self._saved_at = self._store.persist(
                self._engine, self._gate, intercept=False
            )
        else:
            self._engine = DrainEngine()
            self._gate = WriteGate()
            self._saved_at = self._store.persist(
                self._engine, self._gate, intercept=False
            )

    # ------------------------------------------------------------------ #
    # 只读视图：永远反映“上一次成功落盘”的状态，不被挂起的写盘阻塞
    # ------------------------------------------------------------------ #
    def snapshot(self):
        # 注意：不能获取服务锁——动作可能在写盘闸门处挂起并长期持锁。
        # 已发布的引擎对象此后不再被原地修改（所有变更先作用于隔离副本，
        # 落盘成功后整体替换引用），因此直接读取引用就是线程安全的。
        view = self._engine.snapshot()
        view["gate"] = self._gate.status()
        view["meta"]["saved_at"] = self._saved_at
        return view

    # ------------------------------------------------------------------ #
    # 事务化动作
    # ------------------------------------------------------------------ #
    def _apply(self, action, *args):
        """在引擎副本上执行动作，过闸门并原子落盘后才正式提交。

        业务校验失败（DrainError）在副本上抛出，正式引擎不受影响；
        写盘失败（WriteFailure）时副本被直接丢弃，全部状态保持操作前的值。
        """
        with self._lock:
            candidate = self._engine.clone()
            snapshot = action(candidate, *args)
            # 闸门可能在此处阻塞；阻塞期间本锁仍被持有，但读路径不获取本锁，
            # 因此其他标签页仍能读取上一次落盘的状态。
            saved_at = self._store.persist(candidate, self._gate)
            self._engine = candidate
            self._saved_at = saved_at
            return snapshot

    def drain_node(self, node_id):
        return self._apply(DrainEngine.drain_node, node_id)

    def exit_pod(self, pod_id):
        return self._apply(DrainEngine.exit_pod, pod_id)

    def ready_replacement(self, pod_id):
        return self._apply(DrainEngine.ready_replacement, pod_id)

    def reset(self):
        return self._apply(DrainEngine.reset)

    # ------------------------------------------------------------------ #
    # 写盘闸门控制（指令本身立即耐久化，重启后暂停状态不丢）
    # ------------------------------------------------------------------ #
    def gate_pause(self):
        status = self._gate.pause()
        self._store.persist_gate(self._gate)
        return status

    def gate_resume(self):
        status = self._gate.resume()
        self._store.persist_gate(self._gate)
        return status

    def gate_fail_next(self):
        status = self._gate.fail_next()
        self._store.persist_gate(self._gate)
        return status
