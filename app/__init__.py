"""DrainLab —— Kubernetes 节点并发排空本地演练台。

Flask 为可选运行时依赖；核心引擎 app.engine 仅依赖标准库，
因此这里不在包初始化时导入 app.server，便于离线单测。
"""

__all__ = ["create_app"]


def create_app(*args, **kwargs):
    from .server import create_app as _create_app

    return _create_app(*args, **kwargs)
