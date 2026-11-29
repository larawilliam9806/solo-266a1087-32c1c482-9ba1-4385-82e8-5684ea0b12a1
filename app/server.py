"""Flask 路由：页面 + JSON API。"""

from flask import Flask, jsonify, render_template, request

from .engine import DrainEngine, DrainError


def create_engine():
    return DrainEngine()


def create_app():
    app = Flask(__name__)
    engine = create_engine()

    def ok(snapshot):
        return jsonify({"ok": True, "state": snapshot})

    def fail(message, status=400):
        return jsonify({"ok": False, "error": message}), status

    @app.errorhandler(DrainError)
    def _handle_drain_error(exc):
        return fail(str(exc))

    @app.get("/")
    def index():
        # 页面为静态骨架，数据全部由 /api/state 异步渲染
        return render_template("index.html")

    @app.get("/api/state")
    def get_state():
        return ok(engine.snapshot())

    @app.post("/api/nodes/<node_id>/drain")
    def drain_node(node_id):
        return ok(engine.drain_node(node_id))

    @app.post("/api/pods/<pod_id>/exit")
    def exit_pod(pod_id):
        return ok(engine.exit_pod(pod_id))

    @app.post("/api/pods/<pod_id>/ready")
    def ready_pod(pod_id):
        return ok(engine.ready_replacement(pod_id))

    @app.post("/api/reset")
    def reset():
        return ok(engine.reset())

    @app.errorhandler(404)
    def _not_found(_):
        if request.path.startswith("/api/"):
            return fail("接口不存在", 404)
        return _  # 页面走默认 404

    return app
