"""DrainEngine 语义测试（仅标准库，无需 Flask）。

运行：python3 -m unittest discover -s tests -t . -v
"""

import threading
import unittest

from app.engine import (
    DRAINING, EVICTING, EXITED, MAINTAINABLE, READY, REPLACING, WAITING,
    DrainEngine, DrainError,
)


class EngineTestBase(unittest.TestCase):
    def setUp(self):
        self.e = DrainEngine()

    def app_view(self, snap, app_id):
        return next(a for a in snap["apps"] if a["id"] == app_id)

    def node_view(self, snap, node_id):
        return next(n for n in snap["nodes"] if n["id"] == node_id)

    def assert_invariant(self, snap):
        """有效就绪数永远不低于最低就绪数；额度公式自洽。"""
        for a in snap["apps"]:
            self.assertGreaterEqual(
                a["effective_ready"], a["min_ready"],
                msg=f"应用 {a['id']} 就绪数跌破最低值",
            )
            self.assertEqual(
                a["shared_budget"],
                max(0, a["effective_ready"] - a["min_ready"]),
            )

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

    def replacement_of(self, snap, old_pod_id):
        for p in self.all_pods(snap):
            if p["is_replacement"] and p["replaces"] == old_pod_id:
                return p
        return None


class InitialStateTests(EngineTestBase):
    def test_initial_topology_and_budget(self):
        snap = self.e.snapshot()
        self.assertEqual(len(snap["nodes"]), 3)
        pay = self.app_view(snap, "payments")  # 6 副本 min 4 -> 额度 2
        gw = self.app_view(snap, "gateway")    # 6 副本 min 5 -> 额度 1
        self.assertEqual((pay["total"], pay["effective_ready"],
                          pay["min_ready"], pay["shared_budget"]),
                         (6, 6, 4, 2))
        self.assertEqual((gw["total"], gw["effective_ready"],
                          gw["min_ready"], gw["shared_budget"]),
                         (6, 6, 5, 1))
        for n in snap["nodes"]:
            self.assertEqual(len(n["owned_pods"]), 4)
            self.assertEqual(n["hosted_replacements"], [])
            self.assertEqual(n["state"], "IDLE")
            self.assertFalse(n["maintainable"])
            self.assertEqual(n["blocked_apps"], [])
        self.assert_invariant(snap)


class SingleDrainTests(EngineTestBase):
    def test_drain_grants_and_blocks_within_one_node(self):
        snap = self.e.drain_node("node-1")
        self.assert_invariant(snap)

        n1 = self.node_view(snap, "node-1")
        self.assertEqual(n1["state"], DRAINING)
        owned_states = sorted(p["state"] for p in n1["owned_pods"])
        # payments 额度 2：2 个 EVICTING；gateway 额度 1：1 EVICTING + 1 WAITING
        self.assertEqual(
            owned_states,
            sorted([EVICTING, EVICTING, EVICTING, WAITING]),
        )
        # 受阻清单只含 gateway；额度用完的是 gateway，payments 照常驱逐
        self.assertEqual(n1["blocked_apps"], ["gateway"])

        gw = self.app_view(snap, "gateway")
        pay = self.app_view(snap, "payments")
        # 获准驱逐即刻扣减（EVICTING 不计），WAITING 仍计入，替代副本未就绪不计
        self.assertEqual((gw["effective_ready"], gw["shared_budget"]), (5, 0))
        self.assertEqual((pay["effective_ready"], pay["shared_budget"]), (4, 0))

        # 每个 EVICTING 旧副本都在其他节点配一个 REPLACING 替代副本
        evicting = [p for p in n1["owned_pods"] if p["state"] == EVICTING]
        for old in evicting:
            repl = self.replacement_of(snap, old["id"])
            self.assertIsNotNone(repl)
            self.assertEqual(repl["state"], REPLACING)
            self.assertNotEqual(repl["node_id"], "node-1")

    def test_cannot_drain_same_node_twice(self):
        self.e.drain_node("node-1")
        with self.assertRaises(DrainError):
            self.e.drain_node("node-1")

    def test_illegal_transitions(self):
        with self.assertRaises(DrainError):
            self.e.exit_pod("payments-01")      # 尚未获准驱逐
        with self.assertRaises(DrainError):
            self.e.ready_replacement("payments-01")  # 不是替代副本
        with self.assertRaises(DrainError):
            self.e.drain_node("node-x")
        with self.assertRaises(DrainError):
            self.e.exit_pod("nope")


class ConcurrentDrainTests(EngineTestBase):
    def test_two_nodes_drained_concurrently_share_global_budget(self):
        barrier = threading.Barrier(2)
        errors = []

        def drain(node_id):
            try:
                barrier.wait()
                self.e.drain_node(node_id)
            except BaseException as exc:  # noqa: BLE001 - 记录线程内异常
                errors.append(exc)

        t1 = threading.Thread(target=drain, args=("node-1",))
        t2 = threading.Thread(target=drain, args=("node-2",))
        t1.start(); t2.start(); t1.join(); t2.join()
        self.assertEqual(errors, [])

        snap = self.e.snapshot()
        self.assert_invariant(snap)

        pay = self.app_view(snap, "payments")
        gw = self.app_view(snap, "gateway")
        # 全局额度共享：两节点合计也只能核准 payments 2 个、gateway 1 个
        self.assertEqual((pay["evicting"], pay["waiting"]), (2, 2))
        self.assertEqual((gw["evicting"], gw["waiting"]), (1, 3))
        self.assertEqual(pay["effective_ready"], 4)
        self.assertEqual(gw["effective_ready"], 5)
        self.assertEqual(pay["shared_budget"], gw["shared_budget"])
        # 两个节点都在排空；受锁获取顺序影响，具体哪个节点拦到 payments
        # 并不固定，但每节点的受阻应用集合只能是下述两种合法分布之一
        n1_blocked = self.node_view(snap, "node-1")["blocked_apps"]
        n2_blocked = self.node_view(snap, "node-2")["blocked_apps"]
        self.assertIn(
            (n1_blocked, n2_blocked),
            [
                (["gateway"], ["gateway", "payments"]),
                (["gateway", "payments"], ["gateway"]),
            ],
        )
        # 全局受阻总数：payments 2 个、gateway 3 个，分别落在两台节点
        self.assertEqual(pay["waiting"] + gw["waiting"], 5)
        # FIFO 队列内容随锁获取顺序变化，但数量与来源节点固定可推导
        self.assertEqual(len(pay["waiting_queue"]), 2)
        self.assertEqual(len(gw["waiting_queue"]), 3)
        waiting_pods = {p["id"]: p for p in self.all_pods(snap)
                        if p["state"] == WAITING}
        self.assertEqual(set(waiting_pods),
                         set(pay["waiting_queue"]) | set(gw["waiting_queue"]))
        # payments 的两个等待者必然来自同一台“后裁决”节点
        pay_wait_nodes = {waiting_pods[pid]["node_id"]
                          for pid in pay["waiting_queue"]}
        self.assertEqual(len(pay_wait_nodes), 1)
        # gateway 在两台节点各有等待（额度 1 只能先放行 1 个）
        gw_wait_nodes = {waiting_pods[pid]["node_id"]
                         for pid in gw["waiting_queue"]}
        self.assertEqual(gw_wait_nodes, {"node-1", "node-2"})

    def test_replacement_ready_rejudges_waiting_fifo(self):
        self.e.drain_node("node-1")
        snap = self.e.drain_node("node-2")
        gw = self.app_view(snap, "gateway")
        first_waiting = gw["waiting_queue"][0]
        remaining_after = gw["waiting_queue"][1:]

        # 让已获准的 gateway 替代副本就绪 -> 归还 1 个额度 -> 队首放行
        repl = self.find_pod(snap, REPLACING, "gateway", replacement=True)
        snap = self.e.ready_replacement(repl)
        self.assert_invariant(snap)

        gw = self.app_view(snap, "gateway")
        self.assertEqual(gw["waiting"], 2)
        unlocked = next(
            p for p in self.all_pods(snap) if p["id"] == first_waiting
        )
        self.assertEqual(unlocked["state"], EVICTING)
        # 新核准又立即扣掉额度，预算重回 0，其余等待者保持 WAITING 且顺序不变
        self.assertEqual(gw["shared_budget"], 0)
        self.assertEqual(gw["waiting_queue"], remaining_after)

    def test_app_budgets_are_independent(self):
        snap = self.e.drain_node("node-1")
        n1 = self.node_view(snap, "node-1")
        gw_waiting = [p for p in n1["owned_pods"]
                      if p["app_id"] == "gateway" and p["state"] == WAITING]
        pay_evicting = [p for p in n1["owned_pods"]
                        if p["app_id"] == "payments" and p["state"] == EVICTING]
        self.assertEqual(len(gw_waiting), 1)
        self.assertEqual(len(pay_evicting), 2)

        # gateway 替代副本就绪只放行 gateway 的等待者，不影响 payments
        repl = self.find_pod(snap, REPLACING, "gateway", replacement=True)
        snap = self.e.ready_replacement(repl)
        self.assert_invariant(snap)
        self.assertEqual(self.app_view(snap, "gateway")["waiting"], 0)
        self.assertEqual(self.app_view(snap, "payments")["waiting"], 0)


class LifecycleTests(EngineTestBase):
    def test_full_drain_makes_node_maintainable(self):
        snap = self.e.drain_node("node-3")
        n3 = self.node_view(snap, "node-3")
        self.assertFalse(n3["maintainable"])

        # 反复让替代副本就绪以归还额度，放行走 WAITING 的旧副本；
        # 再让新产生的替代副本就绪，直到节点上没有 WAITING
        for _ in range(20):
            repl = self.find_pod(snap, REPLACING, replacement=True)
            if repl is None:
                break
            snap = self.e.ready_replacement(repl)
            self.assert_invariant(snap)

        n3 = self.node_view(snap, "node-3")
        self.assertTrue(
            all(p["state"] == EVICTING for p in n3["owned_pods"]),
            msg="等待副本应已全部被放行",
        )
        owned_ids = [p["id"] for p in n3["owned_pods"]]

        # 逐个退出旧副本；最后一个退出前不可维护
        for pid in owned_ids[:-1]:
            snap = self.e.exit_pod(pid)
            self.assertFalse(self.node_view(snap, "node-3")["maintainable"])
        snap = self.e.exit_pod(owned_ids[-1])

        n3 = self.node_view(snap, "node-3")
        self.assertEqual(n3["state"], MAINTAINABLE)
        self.assertTrue(n3["maintainable"])
        self.assertEqual(n3["alive_count"], 0)
        # 承接替代副本的其他节点不受影响
        for other in ("node-1", "node-2"):
            self.assertFalse(self.node_view(snap, other)["maintainable"])

        with self.assertRaises(DrainError):
            self.e.drain_node("node-3")

    def test_evicting_pod_deducted_before_exit(self):
        snap = self.e.drain_node("node-1")
        before = {a["id"]: a["effective_ready"] for a in snap["apps"]}

        # EVICTING 旧副本仍未退出，但已不计入有效就绪
        evicting = [p for p in self.all_pods(snap)
                    if p["state"] == EVICTING and not p["is_replacement"]]
        self.assertTrue(evicting)

        # 退出旧副本不改变有效就绪（核准时已扣过）
        snap = self.e.exit_pod(evicting[0]["id"])
        after = {a["id"]: a["effective_ready"] for a in snap["apps"]}
        self.assertEqual(before, after)
        exited = next(p for p in self.all_pods(snap)
                      if p["id"] == evicting[0]["id"])
        self.assertEqual(exited["state"], EXITED)

    def test_replacement_pair_not_double_counted(self):
        snap = self.e.drain_node("node-1")
        app_id = "payments"
        # payments 两个旧副本都 EVICTING：核准时已扣除，替代副本未就绪
        old = next(p for p in self.all_pods(snap)
                   if p["app_id"] == app_id
                   and not p["is_replacement"] and p["state"] == EVICTING)
        repl = self.replacement_of(snap, old["id"])
        before = self.app_view(snap, app_id)["effective_ready"]

        # 替代副本就绪：旧副本已 EVICTING（不计），替代副本贡献 +1，无重复
        snap = self.e.ready_replacement(repl["id"])
        after = self.app_view(snap, app_id)["effective_ready"]
        self.assertEqual(after, before + 1)
        self.assert_invariant(snap)

        # 再让旧副本退出，就绪数保持不变（同一逻辑副本不重复计）
        snap = self.e.exit_pod(old["id"])
        self.assertEqual(
            self.app_view(snap, app_id)["effective_ready"], after
        )
        self.assert_invariant(snap)

    def test_reset_restores_initial_state(self):
        self.e.drain_node("node-1")
        snap = self.e.reset()
        self.assert_invariant(snap)
        for n in snap["nodes"]:
            self.assertEqual(n["state"], "IDLE")
            self.assertEqual(len(n["owned_pods"]), 4)
            self.assertEqual(n["hosted_replacements"], [])
        for a in snap["apps"]:
            self.assertEqual(a["effective_ready"], a["total"])
            self.assertEqual(a["waiting"], 0)
        snap = self.e.drain_node("node-2")
        self.assertEqual(self.node_view(snap, "node-2")["state"], DRAINING)


if __name__ == "__main__":
    unittest.main(verbosity=2)
