"""排空调度引擎（纯 Python，线程安全，不依赖 Flask）。

双副本配对模型
==============
一次驱逐产生两条记录，并通过 ``replaces`` 一一配对：

* 旧副本（is_replacement=False，始终挂在被排空节点）：
    READY ─核准─▶ EVICTING ─退出─▶ EXITED
* 替代副本（is_replacement=True，挂在其他节点）：
    核准驱逐时创建为 REPLACING ─就绪─▶ READY
* 额度不足时旧副本进入 WAITING：留在原节点、仍就绪、仍计入有效就绪。

就绪计数（等价 PDB minAvailable 视角）
=====================================
对每个应用按“配对”去重，保证同一逻辑副本在任何阶段最多贡献 1 个就绪：

* WAITING、独立 READY 旧副本计入；
* EVICTING / EXITED 旧副本不计（获准驱逐即刻扣除，即使进程尚未退出）；
* 替代副本仅在 READY 时计入，REPLACING 不计；
* 已被 READY 替代副本接替的旧副本不再重复计数。

语义要点
========
1. min_ready 是应用级全局下限，驱逐额度由三台节点共用，而非每节点各一份。
2. 共享额度 = max(0, 有效就绪数 − min_ready)。
3. 获准驱逐的 Pod 立即扣减就绪；额度用完的应用其 Pod 留原节点 WAITING，
   其他应用额度独立、照常驱逐。
4. 替代副本 READY 后就绪数回升，引擎按 FIFO 重判所有等待中的驱逐。
5. 节点上归属的旧副本全部 EXITED 后，节点才进入 MAINTAINABLE（可维护）。
"""

import threading
from collections import deque
from datetime import datetime

from .config import APPS, NODES

# 落盘快照格式版本，反序列化时用于兼容性校验
SNAPSHOT_VERSION = 1

# Pod 状态
READY = "READY"            # 就绪并计入有效就绪数
EVICTING = "EVICTING"      # 旧副本已获准驱逐、终止中：立即不计入就绪
WAITING = "WAITING"        # 驱逐受阻，旧副本留原节点，仍就绪、仍计入
EXITED = "EXITED"          # 旧副本已退出（记录保留在原节点）
REPLACING = "REPLACING"    # 替代副本已创建但尚未就绪

# 节点状态
IDLE = "IDLE"
DRAINING = "DRAINING"
MAINTAINABLE = "MAINTAINABLE"


class DrainError(Exception):
    """业务校验失败（映射为 HTTP 400）。"""


class DrainEngine:
    """线程安全的排空调度引擎。

    引擎自身只负责裁决；落盘、写盘闸门与事务回滚由 app.storage 负责。
    引擎状态可通过 :meth:`to_dict` / :meth:`from_dict` 完整序列化，
    :meth:`clone` 基于序列化往返生成隔离副本，供“先演算后提交”的事务使用。
    """

    def __init__(self):
        self._lock = threading.RLock()
        self.reset()

    # ------------------------------------------------------------------ #
    # 序列化 / 克隆（落盘与事务回滚的基础）
    # ------------------------------------------------------------------ #
    def to_dict(self):
        """完整状态转纯 JSON 数据（deque -> list）。"""
        with self._lock:
            return {
                "version": SNAPSHOT_VERSION,
                "epoch": self._epoch,
                "pod_seq": self._pod_seq,
                "pods": [dict(p) for p in self.pods.values()],
                "nodes": [dict(n) for n in self.nodes.values()],
                "waiting": {app_id: list(q) for app_id, q in self.waiting.items()},
                "logs": list(self.logs),
            }

    @classmethod
    def from_dict(cls, data):
        """由落盘快照重建引擎（容器重启后恢复演练现场）。"""
        if not isinstance(data, dict):
            raise ValueError("快照格式错误：根节点不是对象")
        if data.get("version") != SNAPSHOT_VERSION:
            raise ValueError(
                f"快照版本不兼容：期望 {SNAPSHOT_VERSION}，"
                f"实际 {data.get('version')!r}"
            )
        engine = cls.__new__(cls)
        engine._lock = threading.RLock()
        engine._epoch = int(data["epoch"])
        engine._pod_seq = int(data["pod_seq"])
        engine.pods = {p["id"]: dict(p) for p in data["pods"]}
        engine.nodes = {n["id"]: dict(n) for n in data["nodes"]}
        engine.waiting = {
            app_id: deque(ids) for app_id, ids in data["waiting"].items()
        }
        engine.logs = deque(data["logs"], maxlen=300)
        return engine

    def clone(self):
        """深拷贝引擎（经 JSON 可序列化结构往返，与落盘格式严格一致）。"""
        return type(self).from_dict(self.to_dict())

    # ------------------------------------------------------------------ #
    # 初始化 / 复位
    # ------------------------------------------------------------------ #
    def reset(self):
        with self._lock:
            # 下一个 Pod 编号；同一场演练（epoch）内所有编号只增不复用
            self._pod_seq = 0
            # 演练纪元：每次“复位演练”自增，重启进程不改变
            self._epoch = getattr(self, "_epoch", 0) + 1
            self.pods = {}
            self.nodes = {}
            for node in NODES:
                self.nodes[node["id"]] = {**node, "state": IDLE}
            for app in APPS:
                for node in NODES:
                    for _ in range(app["replicas_per_node"]):
                        pod_id = self._new_pod_id(app["id"])
                        self.pods[pod_id] = {
                            "id": pod_id,
                            "app_id": app["id"],
                            "node_id": node["id"],
                            "state": READY,
                            "is_replacement": False,
                            "replaces": None,   # 替代副本指向旧副本 id
                        }
            # 每个应用一条 FIFO 等待队列，元素为旧副本 pod_id
            self.waiting = {app["id"]: deque() for app in APPS}
            self.logs = deque(maxlen=300)
            self._log("SYSTEM", f"演练环境已就绪：{len(NODES)} 台节点、"
                      f"{len(APPS)} 个应用，共 {len(self.pods)} 个 Pod")
            return self.snapshot()

    def _new_pod_id(self, app_id):
        """分配新编号：旧副本用两位序号，替代副本带 r 前缀。"""
        self._pod_seq += 1
        idx = self._pod_seq
        return f"{app_id}-{idx:02d}"

    def _new_replacement_id(self, app_id):
        self._pod_seq += 1
        return f"{app_id}-r{self._pod_seq:02d}"

    # ------------------------------------------------------------------ #
    # 内部工具
    # ------------------------------------------------------------------ #
    def _log(self, level, message):
        self.logs.appendleft({
            "ts": datetime.now().strftime("%H:%M:%S"),
            "level": level,
            "message": message,
        })

    def _app_pods(self, app_id):
        return [p for p in self.pods.values() if p["app_id"] == app_id]

    def _effective_ready(self, app_id):
        """有效就绪数：按旧/替代配对去重，每对最多计 1。"""
        pods = self._app_pods(app_id)
        ready_replaced_olds = {
            p["replaces"] for p in pods
            if p["is_replacement"] and p["state"] == READY
        }
        total = 0
        for p in pods:
            if p["is_replacement"]:
                if p["state"] == READY:
                    total += 1
            else:
                # 旧副本：READY/WAITING 计入；一旦配对的替代副本已就绪，
                # 无论旧副本是否已退出，都由替代副本代表该逻辑副本，避免重复
                if (p["state"] in (READY, WAITING)
                        and p["id"] not in ready_replaced_olds):
                    total += 1
        return total

    def _min_ready(self, app_id):
        return next(a["min_ready"] for a in APPS if a["id"] == app_id)

    def _app_name(self, app_id):
        return next(a["name"] for a in APPS if a["id"] == app_id)

    def _node_pods(self, node_id):
        return [p for p in self.pods.values() if p["node_id"] == node_id]

    def _pick_target_node(self, app_id, drain_node_id):
        """替代副本落点：优先非排空、不可维护的其他节点，按负载分散。"""
        candidates = [
            nid for nid, n in self.nodes.items()
            if nid != drain_node_id and n["state"] != MAINTAINABLE
        ]
        if not candidates:
            candidates = [nid for nid in self.nodes if nid != drain_node_id]
        if not candidates:
            return drain_node_id

        def load(node_id):
            return sum(
                1 for p in self.pods.values()
                if p["app_id"] == app_id and p["node_id"] == node_id
            )

        return min(candidates, key=lambda nid: (load(nid), nid))

    def _refresh_maintainable(self, node_id):
        node = self.nodes[node_id]
        if node["state"] != DRAINING:
            return False
        # 只看归属本节点的旧副本（替代副本是其他节点承接的）
        owned = [p for p in self._node_pods(node_id) if not p["is_replacement"]]
        if owned and all(p["state"] == EXITED for p in owned):
            node["state"] = MAINTAINABLE
            self._log("NODE", f"节点 {node_id} 上的 Pod 已全部退出，"
                              "现在可以维护")
            return True
        return False

    # ------------------------------------------------------------------ #
    # 核心：FIFO 重判等待队列（额度全节点共享）
    # ------------------------------------------------------------------ #
    def _pump_waiting(self):
        """按 FIFO 重新判定各应用的等待驱逐，返回本次放行的 pod_id 列表。"""
        changed = []
        for app in APPS:
            queue = self.waiting[app["id"]]
            while queue:
                budget = self._effective_ready(app["id"]) - app["min_ready"]
                if budget <= 0:
                    break  # 本应用额度暂时用完，其他应用不受影响
                pod_id = queue.popleft()
                pod = self.pods.get(pod_id)
                if pod is None or pod["state"] != WAITING:
                    continue
                self._grant_eviction(pod)
                changed.append(pod_id)
        return changed

    def _grant_eviction(self, pod):
        """核准驱逐：旧副本转 EVICTING 立即扣额度，并创建 REPLACING 替代副本。"""
        app_id = pod["app_id"]
        pod["state"] = EVICTING
        target = self._pick_target_node(app_id, pod["node_id"])
        repl_id = self._new_replacement_id(app_id)
        self.pods[repl_id] = {
            "id": repl_id,
            "app_id": app_id,
            "node_id": target,
            "state": REPLACING,
            "is_replacement": True,
            "replaces": pod["id"],
        }
        self._log(
            "GRANT",
            f"核准驱逐 {pod['id']}（{self._app_name(app_id)}），"
            "立即扣减就绪计数；替代副本 "
            f"{repl_id} 已在 {target} 创建、尚未就绪",
        )

    # ------------------------------------------------------------------ #
    # 对外动作
    # ------------------------------------------------------------------ #
    def drain_node(self, node_id):
        """对一台节点发起排空；两台并发调用时锁内串行裁决，保证公平。"""
        with self._lock:
            node = self.nodes.get(node_id)
            if node is None:
                raise DrainError(f"未知节点：{node_id}")
            if node["state"] == MAINTAINABLE:
                raise DrainError(f"节点 {node_id} 已可维护，请先复位演练")
            if node["state"] == DRAINING:
                raise DrainError(f"节点 {node_id} 已在排空中")

            node["state"] = DRAINING
            self._log("DRAIN", f"开始排空节点 {node_id}")

            # 只排空当前仍 READY、归属本节点的旧副本
            targets = [
                p for p in self._node_pods(node_id)
                if not p["is_replacement"] and p["state"] == READY
            ]
            targets.sort(key=lambda p: (p["app_id"], p["id"]))

            for pod in targets:
                app_id = pod["app_id"]
                # 循环内每次基于最新就绪快照判定：此前核准的驱逐已扣额度，
                # 继续套用同一公式，天然不会跌破最低就绪。
                budget = self._effective_ready(app_id) - self._min_ready(app_id)
                if budget > 0:
                    self._grant_eviction(pod)
                else:
                    pod["state"] = WAITING
                    self.waiting[app_id].append(pod["id"])
                    self._log(
                        "BLOCK",
                        f"{self._app_name(app_id)} 共享驱逐额度已用完，"
                        f"{pod['id']} 留在 {node_id} 等待（有效就绪 "
                        f"{self._effective_ready(app_id)}/"
                        f"{self._min_ready(app_id)}）",
                    )
            return self.snapshot()

    def exit_pod(self, pod_id):
        """模拟旧 Pod 退出：EVICTING -> EXITED（记录保留在原节点）。"""
        with self._lock:
            pod = self.pods.get(pod_id)
            if pod is None:
                raise DrainError(f"未知 Pod：{pod_id}")
            if pod["is_replacement"]:
                raise DrainError(f"{pod_id} 是替代副本，请使用“就绪”动作")
            if pod["state"] != EVICTING:
                raise DrainError(
                    f"{pod_id} 当前状态为 {pod['state']}，"
                    "只有终止中（EVICTING）的旧副本可以退出"
                )
            pod["state"] = EXITED
            self._log("EXIT", f"旧副本 {pod_id} 已在 {pod['node_id']} 退出")
            self._refresh_maintainable(pod["node_id"])
            return self.snapshot()

    def ready_replacement(self, pod_id):
        """模拟替代 Pod 就绪：REPLACING -> READY，归还额度并 FIFO 重判。"""
        with self._lock:
            pod = self.pods.get(pod_id)
            if pod is None:
                raise DrainError(f"未知 Pod：{pod_id}")
            if not pod["is_replacement"]:
                raise DrainError(f"{pod_id} 不是替代副本")
            if pod["state"] != REPLACING:
                raise DrainError(
                    f"{pod_id} 当前状态为 {pod['state']}，无需重复就绪"
                )
            pod["state"] = READY
            self._log(
                "READY",
                f"替代副本 {pod_id} 在 {pod['node_id']} 就绪，"
                f"接替 {pod['replaces']}，就绪计数回升",
            )
            unlocked = self._pump_waiting()
            if unlocked:
                self._log(
                    "GRANT",
                    "额度归还，FIFO 重判后放行等待中的驱逐："
                    + ", ".join(unlocked),
                )
            for nid in list(self.nodes):
                self._refresh_maintainable(nid)
            return self.snapshot()

    # ------------------------------------------------------------------ #
    # 视图模型
    # ------------------------------------------------------------------ #
    def snapshot(self):
        with self._lock:
            apps_view = []
            for app in APPS:
                app_id = app["id"]
                pods = self._app_pods(app_id)
                effective = self._effective_ready(app_id)
                count = lambda st: sum(1 for p in pods if p["state"] == st)
                apps_view.append({
                    "id": app_id,
                    "name": app["name"],
                    "color": app["color"],
                    "min_ready": app["min_ready"],
                    # 逻辑副本总数只看旧副本（替代副本是其在途形态）
                    "total": sum(1 for p in pods if not p["is_replacement"]),
                    "effective_ready": effective,
                    "shared_budget": max(0, effective - app["min_ready"]),
                    "ready": count(READY),
                    "evicting": count(EVICTING),
                    "waiting": count(WAITING),
                    "replacing": count(REPLACING),
                    "exited": count(EXITED),
                    "waiting_queue": list(self.waiting[app_id]),
                })

            nodes_view = []
            for node in NODES:
                node_id = node["id"]
                owned, hosted = [], []
                blocked_apps = set()
                for p in self._node_pods(node_id):
                    if p["is_replacement"]:
                        hosted.append(dict(p))
                    else:
                        owned.append(dict(p))
                        if p["state"] == WAITING:
                            blocked_apps.add(p["app_id"])
                node_state = self.nodes[node_id]["state"]
                alive = sum(1 for p in owned if p["state"] != EXITED)
                nodes_view.append({
                    "id": node_id,
                    "name": node["name"],
                    "zone": node["zone"],
                    "state": node_state,
                    "maintainable": node_state == MAINTAINABLE,
                    "owned_pods": sorted(owned, key=lambda p: p["id"]),
                    "hosted_replacements": sorted(hosted, key=lambda p: p["id"]),
                    "blocked_apps": sorted(blocked_apps),
                    "alive_count": alive,
                    "exited_count": len(owned) - alive,
                })

            return {
                "apps": apps_view,
                "nodes": nodes_view,
                "logs": list(self.logs),
                "meta": {
                    "epoch": self._epoch,
                    "pod_seq": self._pod_seq,
                    "pod_count": len(self.pods),
                },
                "constants": {
                    "states": {
                        "READY": READY, "EVICTING": EVICTING, "WAITING": WAITING,
                        "EXITED": EXITED, "REPLACING": REPLACING,
                    },
                    "node_states": {
                        "IDLE": IDLE, "DRAINING": DRAINING,
                        "MAINTAINABLE": MAINTAINABLE,
                    },
                },
            }
