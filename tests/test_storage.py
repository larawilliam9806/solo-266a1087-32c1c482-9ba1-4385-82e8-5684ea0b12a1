"""DrillService 持久化、写盘闸门与事务回滚测试（仅标准库）。

运行：python3 -m unittest discover -s tests -t . -v
"""

import json
import os
import tempfile
import threading
import unittest

from app.engine import (
    DRAINING, EVICTING, EXITED, READY, REPLACING, WAITING,
    DrainEngine, DrainError,
)
from app.storage import (
    GATE_FAIL_NEXT, GATE_PAUSED, GATE_RUNNING,
    DrillService, StateStore, WriteFailure, WriteGate,
)


class ServiceTestBase(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.data_dir = self._tmp.name
        self.svc = DrillService(self.data_dir)

    def tearDown(self):
        self._tmp.cleanup()

    def app_view(self, snap, app_id):
        return next(a for a in snap["apps"] if a["id"] == app_id)

    def all_pods(self, snap):
        out = []
        for n in snap["nodes"]:
            out.extend(n["owned_pods"])
            out.extend(n["hosted_replacements"])
        return out

    def find_pod(self, snap, state, app_id=None, replacement=None):
        for p in self.all_pods(snap):
            if p["state"] != state:
                continue
            if app_id is not None and p["app_id"] != app_id:
                continue
            if replacement is not None and p["is_replacement"] != replacement:
                continue
            return p["id"]
        return None

    def state_file(self):
        with open(os.path.join(self.data_dir, "state.json"), encoding="utf-8") as fh:
            return json.load(fh)


class PersistenceTests(ServiceTestBase):
    def test_every_success_is_durable_on_disk(self):
        snap = self.svc.drain_node("node-1")
        # 返回成功时磁盘上的快照必须与内存视图一致（先落盘后返回）
        on_disk = self.state_file()
        disk_node1 = next(
            n for n in on_disk["engine"]["nodes"] if n["id"] == "node-1"
        )
        self.assertEqual(disk_node1["state"], DRAINING)
        disk_pod_ids = {p["id"] for p in on_disk["engine"]["pods"]}
        mem_pod_ids = {p["id"] for p in self.all_pods(snap)}
        self.assertEqual(disk_pod_ids, mem_pod_ids)
        self.assertTrue(os.path.isdir(self.data_dir))
        # 不存在半写临时文件残留
        leftovers = [f for f in os.listdir(self.data_dir) if f.startswith(".tmp-")]
        self.assertEqual(leftovers, [])

    def test_restart_restores_full_drill_scene(self):
        self.svc.drain_node("node-1")
        snap_before = self.svc.drain_node("node-2")
        gw_before = self.app_view(snap_before, "gateway")
        queue_before = list(gw_before["waiting_queue"])
        seq_before = snap_before["meta"]["pod_seq"]
        epoch_before = snap_before["meta"]["epoch"]
        repl_before = {
            p["id"]: (p["replaces"], p["node_id"], p["state"])
            for p in self.all_pods(snap_before) if p["is_replacement"]
        }

        # 模拟容器重启：用同一数据目录重新构造服务
        svc2 = DrillService(self.data_dir)
        snap_after = svc2.snapshot()

        # Pod 编号、接替关系、等待顺序全部沿用
        self.assertEqual(snap_after["meta"]["pod_seq"], seq_before)
        self.assertEqual(snap_after["meta"]["epoch"], epoch_before)
        gw_after = self.app_view(snap_after, "gateway")
        self.assertEqual(gw_after["waiting_queue"], queue_before)
        repl_after = {
            p["id"]: (p["replaces"], p["node_id"], p["state"])
            for p in self.all_pods(snap_after) if p["is_replacement"]
        }
        self.assertEqual(repl_after, repl_before)
        for nid in ("node-1", "node-2"):
            node = next(n for n in snap_after["nodes"] if n["id"] == nid)
            self.assertEqual(node["state"], DRAINING)

    def test_new_replacement_uses_unused_seq_after_restart(self):
        self.svc.drain_node("node-1")
        snap = self.svc.snapshot()
        max_seq = snap["meta"]["pod_seq"]
        used_ids = {p["id"] for p in self.all_pods(snap)}

        svc2 = DrillService(self.data_dir)
        # 让一个替代副本就绪 -> FIFO 放行 -> 核准新驱逐 -> 创建新替代副本
        repl = self.find_pod(svc2.snapshot(), REPLACING, replacement=True)
        snap2 = svc2.ready_replacement(repl)

        new_repls = [
            p for p in self.all_pods(snap2)
            if p["is_replacement"] and p["id"] not in used_ids
        ]
        self.assertTrue(new_repls, "重启后应能继续创建替代 Pod")
        for p in new_repls:
            # 编号严格大于重启前已分配的最大编号，绝不复用
            seq = int(p["id"].rsplit("-r", 1)[1])
            self.assertGreater(seq, max_seq)

    def test_reset_epoch_and_seq_persisted(self):
        self.svc.drain_node("node-1")
        self.svc.reset()
        snap = self.svc.snapshot()
        # 复位后新演练纪元，编号重新从初始拓扑开始
        self.assertEqual(snap["meta"]["epoch"], 2)
        on_disk = self.state_file()
        self.assertEqual(on_disk["engine"]["epoch"], 2)
        # 重启后沿用复位结果，而不是复位前的演练
        svc2 = DrillService(self.data_dir)
        self.assertEqual(svc2.snapshot()["meta"]["epoch"], 2)
        for n in svc2.snapshot()["nodes"]:
            self.assertEqual(n["state"], "IDLE")
            self.assertEqual(n["hosted_replacements"], [])


class GateAndRollbackTests(ServiceTestBase):
    def test_paused_write_blocks_but_reads_keep_serving_old_state(self):
        self.svc.gate_pause()
        done = threading.Event()
        holder = {}

        def do_drain():
            holder["snap"] = self.svc.drain_node("node-1")
            done.set()

        t = threading.Thread(target=do_drain)
        t.start()
        self.assertTrue(self.svc._gate.wait_pending(1, timeout=2))  # noqa: SLF001

        # 写盘在闸门处挂起：磁盘与读取视图都仍是上一次落盘的旧状态
        self.assertFalse(done.is_set())
        snap = self.svc.snapshot()
        node1 = next(n for n in snap["nodes"] if n["id"] == "node-1")
        self.assertEqual(node1["state"], "IDLE")
        self.assertEqual(snap["gate"]["pending_writes"], 1)
        on_disk = self.state_file()
        disk_node1 = next(
            n for n in on_disk["engine"]["nodes"] if n["id"] == "node-1"
        )
        self.assertEqual(disk_node1["state"], "IDLE")

        # 继续写入后，挂起的动作落盘成功
        self.svc.gate_resume()
        self.assertTrue(done.wait(timeout=2))
        t.join()
        node1 = next(n for n in self.svc.snapshot()["nodes"]
                     if n["id"] == "node-1")
        self.assertEqual(node1["state"], DRAINING)
        self.assertEqual(self.svc.snapshot()["gate"]["mode"], GATE_RUNNING)

    def test_write_failure_rolls_back_entire_operation(self):
        # 先排空 node-1 制造 EVICTING / WAITING / 替代副本
        self.svc.drain_node("node-1")
        before = self.svc.snapshot()
        before_pods = {p["id"]: dict(p) for p in self.all_pods(before)}
        before_gw = self.app_view(before, "gateway")
        before_seq = before["meta"]["pod_seq"]

        # 让一个替代副本就绪（会带动 FIFO 放行），但让这次写盘失败
        repl = self.find_pod(before, REPLACING, replacement=True)
        self.svc.gate_pause()

        done = threading.Event()
        holder = {}

        def do_ready():
            try:
                self.svc.ready_replacement(repl)
            except WriteFailure as exc:
                holder["error"] = exc
            done.set()

        t = threading.Thread(target=do_ready)
        t.start()
        self.assertTrue(self.svc._gate.wait_pending(1, timeout=2))  # noqa: SLF001
        self.svc.gate_fail_next()
        self.assertTrue(done.wait(timeout=2))
        t.join()

        self.assertIsInstance(holder.get("error"), WriteFailure)

        after = self.svc.snapshot()
        # 1) Pod 状态全部保持操作前的值（含本应被 FIFO 放行的等待者）
        after_pods = {p["id"]: dict(p) for p in self.all_pods(after)}
        self.assertEqual(set(after_pods), set(before_pods))
        for pid, pod_before in before_pods.items():
            self.assertEqual(
                after_pods[pid]["state"], pod_before["state"],
                msg=f"{pid} 状态在写失败后发生了变化",
            )
        # 2) 驱逐额度（有效就绪数）保持操作前的值
        self.assertEqual(
            self.app_view(after, "gateway")["effective_ready"],
            before_gw["effective_ready"],
        )
        self.assertEqual(
            self.app_view(after, "gateway")["shared_budget"],
            before_gw["shared_budget"],
        )
        # 3) FIFO 等待队列保持操作前的顺序与内容
        self.assertEqual(
            self.app_view(after, "gateway")["waiting_queue"],
            before_gw["waiting_queue"],
        )
        # 4) Pod 序号计数器也回滚，没有新编号泄漏
        self.assertEqual(after["meta"]["pod_seq"], before_seq)

        # 磁盘同样停留在操作前
        on_disk = self.state_file()
        disk_repl = next(
            p for p in on_disk["engine"]["pods"] if p["id"] == repl
        )
        self.assertEqual(disk_repl["state"], REPLACING)

        # 值班员可原样重试：继续写入后同样的动作成功
        self.assertEqual(self.svc.snapshot()["gate"]["mode"], GATE_PAUSED)
        done2 = threading.Event()
        t2 = threading.Thread(
            target=lambda: (self.svc.ready_replacement(repl), done2.set())
        )
        t2.start()
        self.assertTrue(self.svc._gate.wait_pending(1, timeout=2))  # noqa: SLF001
        self.svc.gate_resume()
        self.assertTrue(done2.wait(timeout=2))
        t2.join()
        retry = self.svc.snapshot()
        repl_after = next(p for p in self.all_pods(retry) if p["id"] == repl)
        self.assertEqual(repl_after["state"], READY)

    def test_business_validation_error_does_not_touch_state(self):
        before = self.svc.snapshot()
        with self.assertRaises(DrainError):
            self.svc.exit_pod("payments-99")  # 不存在的 Pod，必然校验失败
        after = self.svc.snapshot()
        self.assertEqual(
            [p["state"] for p in self.all_pods(after)],
            [p["state"] for p in self.all_pods(before)],
        )

    def test_second_write_proceeds_after_first_fails(self):
        # 服务锁串行化：同一时刻只有一个写盘能到达闸门。
        # 第一个写盘失败回滚后，第二个写盘仍能进入闸门并成功提交。
        snap = self.svc.drain_node("node-1")
        evicting = next(
            p for p in self.all_pods(snap)
            if p["state"] == EVICTING and not p["is_replacement"]
        )
        repl = self.find_pod(snap, REPLACING, replacement=True)
        before = self.svc.snapshot()
        before_states = {p["id"]: p["state"] for p in self.all_pods(before)}

        self.svc.gate_pause()
        first = {}
        t1 = threading.Thread(
            target=lambda: first.setdefault(
                "r", self._safe(lambda: self.svc.exit_pod(evicting["id"]))
            )
        )
        t1.start()
        self.assertTrue(self.svc._gate.wait_pending(1, timeout=2))  # noqa: SLF001
        # 第二个写盘在服务锁上排队，尚未进入闸门
        second = {}
        t2 = threading.Thread(
            target=lambda: second.setdefault(
                "r", self._safe(lambda: self.svc.ready_replacement(repl))
            )
        )
        t2.start()
        threading.Event().wait(0.2)
        self.assertEqual(self.svc.snapshot()["gate"]["pending_writes"], 1)

        # 第一个写盘失败回滚
        self.svc.gate_fail_next()
        t1.join()
        self.assertIsInstance(first["r"], WriteFailure)
        on_disk = self.state_file()
        self.assertEqual(
            {p["id"]: p["state"] for p in on_disk["engine"]["pods"]},
            before_states,
        )
        # 第二个写盘随即进入闸门继续等待
        self.assertTrue(self.svc._gate.wait_pending(1, timeout=2))  # noqa: SLF001
        # 继续写入后第二个动作成功
        self.svc.gate_resume()
        t2.join()
        self.assertIsNone(second["r"])
        final = self.svc.snapshot()
        self.assertEqual(
            next(p for p in self.all_pods(final) if p["id"] == repl)["state"],
            READY,
        )

    @staticmethod
    def _safe(fn):
        try:
            fn()
            return None
        except WriteFailure as exc:
            return exc


    def test_gate_pause_survives_restart(self):
        self.svc.gate_pause()
        svc2 = DrillService(self.data_dir)
        self.assertEqual(svc2.snapshot()["gate"]["mode"], GATE_PAUSED)

        done = threading.Event()
        t = threading.Thread(
            target=lambda: (svc2.drain_node("node-1"), done.set())
        )
        t.start()
        self.assertTrue(svc2._gate.wait_pending(1, timeout=2))  # noqa: SLF001
        self.assertFalse(done.is_set())
        svc2.gate_resume()
        self.assertTrue(done.wait(timeout=2))
        t.join()

    def test_gate_state_machine(self):
        gate = WriteGate()
        self.assertEqual(gate.status()["mode"], GATE_RUNNING)
        gate.intercept()  # 运行中直接放行
        gate.pause()
        self.assertEqual(gate.status()["mode"], GATE_PAUSED)
        # 暂停幂等
        gate.pause()
        self.assertEqual(gate.status()["mode"], GATE_PAUSED)

        result = {}

        def first_intercept():
            try:
                gate.intercept()
                result["x"] = "ok"
            except WriteFailure as exc:
                result["x"] = exc

        t = threading.Thread(target=first_intercept)
        t.start()
        self.assertTrue(gate.wait_pending(1, timeout=2))
        gate.fail_next()
        t.join()
        self.assertIsInstance(result["x"], WriteFailure)
        # 一次失败后闸门回到暂停，可继续放行后续写盘
        self.assertEqual(gate.status()["mode"], GATE_PAUSED)
        t2 = threading.Thread(target=lambda: result.setdefault("y", gate.intercept()))
        t2.start()
        self.assertTrue(gate.wait_pending(1, timeout=2))
        gate.resume()
        t2.join()
        self.assertIsNone(result["y"])
        self.assertEqual(gate.status()["pending_writes"], 0)


class EngineSerializationTests(unittest.TestCase):
    def test_clone_is_isolated(self):
        engine = DrainEngine()
        engine.drain_node("node-1")
        clone = engine.clone()
        clone.reset()
        # 副本复位不影响原引擎
        snap = engine.snapshot()
        node1 = next(n for n in snap["nodes"] if n["id"] == "node-1")
        self.assertEqual(node1["state"], DRAINING)
        self.assertEqual(clone.snapshot()["meta"]["epoch"],
                         engine.snapshot()["meta"]["epoch"] + 1)

    def test_round_trip_keeps_waiting_order_and_pairs(self):
        engine = DrainEngine()
        engine.drain_node("node-1")
        engine.drain_node("node-2")
        restored = DrainEngine.from_dict(engine.to_dict())
        self.assertEqual(restored.to_dict(), engine.to_dict())

    def test_corrupt_snapshot_rejected(self):
        with self.assertRaises(ValueError):
            DrainEngine.from_dict({"version": 999})
        with self.assertRaises(ValueError):
            DrainEngine.from_dict(["not", "a", "dict"])


class StateStoreTests(unittest.TestCase):
    def test_load_missing_returns_none(self):
        with tempfile.TemporaryDirectory() as d:
            store = StateStore(d)
            self.assertIsNone(store.load_state())
            self.assertIsNone(store.load_gate())


if __name__ == "__main__":
    unittest.main(verbosity=2)
