"""演练场景配置：三台模拟节点、两个应用。"""

NODES = [
    {"id": "node-1", "name": "节点 1", "zone": "zone-a"},
    {"id": "node-2", "name": "节点 2", "zone": "zone-b"},
    {"id": "node-3", "name": "节点 3", "zone": "zone-c"},
]

APPS = [
    {
        "id": "payments",
        "name": "支付服务 payments",
        "color": "#4f8cff",
        # 每节点初始副本数（3 节点 × 2 = 6 个副本）
        "replicas_per_node": 2,
        # 最低就绪副本数（对应 PDB minAvailable）
        "min_ready": 4,
    },
    {
        "id": "gateway",
        "name": "网关服务 gateway",
        "color": "#34c98e",
        "replicas_per_node": 2,  # 共 6 个副本
        "min_ready": 5,
    },
]


def summary():
    lines = []
    for app in APPS:
        total = app["replicas_per_node"] * len(NODES)
        lines.append(
            f"{app['name']}：共 {total} 副本，最低就绪 {app['min_ready']}，"
            f"初始共享驱逐额度 {total - app['min_ready']}"
        )
    return lines
