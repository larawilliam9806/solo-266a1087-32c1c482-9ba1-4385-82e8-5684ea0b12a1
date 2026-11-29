"""Flask 路由：页面 + JSON API。

所有演练动作都是“先在引擎副本上演算、过写盘闸门、原子落盘成功后才返回成功”：
业务校验失败返回 400 且状态不变；写盘被模拟失败时返回 500 且整次操作回滚。
"""

import os

from flask import Flask, jsonify, render_template, request

from .engine import DrainError
from .storage import DrillService, WriteFailure

DEFAULT_DATA_DIR = os.environ.get(
    "DRAINLAB_DATA_DIR", os.path.join(os.getcwd(), "data")
)


def create_app(data_dir=None):
    app = Flask(__name__)
    service = DrillService(data_dir or DEFAULT_DATA_DIR)

    def ok(snapshot):
        return jsonify({"ok": True, "state": snapshot})

    def fail(message, status=400, state=None):
        payload = {"ok": False, "error": message}
        if state is not None:
            # 带上一次落盘的状态，便于页面失败后立即恢复渲染
            payload["state"] = state
        return jsonify(payload), status

    @app.errorhandler(DrainError)
    def _handle_drain_error(exc):
        return fail(str(exc), 400, service.snapshot())

    @app.errorhandler(WriteFailure)
    def _handle_write_failure(exc):
        # 整次操作已回滚：返回的 state 即操作前已落盘的状态
        return fail(str(exc), 500, service.snapshot())

    @app.get("/")
    def index():
        # 页面为静态骨架，数据全部由 /api/state 异步渲染
        return render_template("index.html")

    @app.get("/api/state")
    def get_state():
        return ok(service.snapshot())

    @app.post("/api/nodes/<node_id>/drain")
    def drain_node(node_id):
        return ok(service.drain_node(node_id))

    @app.post("/api/pods/<pod_id>/exit")
    def exit_pod(pod_id):
        return ok(service.exit_pod(pod_id))

    @app.post("/api/pods/<pod_id>/ready")
    def ready_pod(pod_id):
        return ok(service.ready_replacement(pod_id))

    @app.post("/api/reset")
    def reset():
        return ok(service.reset())

    # ---------------- 写盘闸门 ---------------- #
    @app.post("/api/gate/pause")
    def gate_pause():
        return jsonify({"ok": True, "gate": service.gate_pause(),
                        "state": service.snapshot()})

    @app.post("/api/gate/resume")
    def gate_resume():
        # 若有写盘在闸门处等待，本调用会阻塞到这些写盘全部落盘完成才返回
        return jsonify({"ok": True, "gate": service.gate_resume(),
                        "state": service.snapshot()})

    @app.post("/api/gate/fail-next")
    def gate_fail_next():
        return jsonify({"ok": True, "gate": service.gate_fail_next(),
                        "state": service.snapshot()})

    @app.errorhandler(404)
    def _not_found(_):
        if request.path.startswith("/api/"):
            return fail("接口不存在", 404)
        return _  # 页面走默认 404

    return app
