# DrainLab — Kubernetes 节点并发排空本地演练台

一个用 Flask 做的本地演练页，模拟 **PDB（Pod Disruption Budget）语义下，
两台节点同时排空时如何保证每个应用仍留有足够的就绪副本**。内置 3 台模拟节点、
2 个应用，值班员可在页面上并发发起排空，并手动推进“旧 Pod 退出 / 替代 Pod 就绪”。

## 模拟环境

| 节点 | 区域 | 承载 |
| --- | --- | --- |
| node-1 / node-2 / node-3 | zone-a / b / c | 每节点每应用 2 个副本 |

| 应用 | 副本总数 | 最低就绪 `min_ready` | 初始共享驱逐额度 |
| --- | --- | --- | --- |
| payments（支付） | 6 | 4 | 2 |
| gateway（网关） | 6 | 5 | 1 |

驱逐额度是 **应用级、跨所有节点共享** 的（等价 PDB `minAvailable`），
不是每个节点各有一份。

## 核心语义

1. **共享额度** = `max(0, 有效就绪数 − min_ready)`，三台节点共用。
2. **获准驱逐立即扣减**：旧副本进入 `EVICTING`，即使进程还没退出、仍在服务，
   也立刻从有效就绪数中扣除（真实 PDB 对 disruption 的计法）。
3. **额度用完即受阻**：该应用的 Pod 进入 `WAITING` 留在原节点（仍就绪、仍计数）；
   **其他应用额度独立，照常驱逐**。
4. **替代副本配对**：核准时在其他节点创建 `REPLACING` 替代副本（未就绪、不计数）；
   旧/替代副本一一配对，同一逻辑副本任意阶段最多贡献 1 个就绪，杜绝重复计数。
5. **就绪后 FIFO 重判**：替代副本变 `READY` 后额度归还，引擎按先进先出顺序
   重新裁决所有等待中的驱逐，放行队首。
6. **可维护判定**：节点上归属的旧副本 **全部 `EXITED`** 后，节点才显示
   `MAINTAINABLE`（可维护）。

### Pod 状态机

```
READY ──核准驱逐──▶ EVICTING ──旧 Pod 退出──▶ EXITED
                         │
                         └─ 同时在其他节点创建替代副本：REPLACING ──就绪──▶ READY

READY ──额度不足──▶ WAITING（留原节点、仍就绪）──FIFO 重判核准──▶ EVICTING
```

## 快速开始

### 方式一：docker compose（推荐）

```bash
docker compose up --build
# 浏览器打开 http://localhost:8000
```

### 方式二：本地 Python

```bash
pip install -r requirements.txt
python wsgi.py            # 或：flask --app wsgi run --host 0.0.0.0 --port 8000
```

> gunicorn 配置为 **单 worker + 多线程**：演练状态保存在进程内存中，
> 多 worker 会各自持有一份状态。引擎内部用可重入锁保证并发裁决的线程安全。

## 推荐演练剧本（验证两节点并发排空）

1. 几乎同时点击 **node-1、node-2 的「并发发起排空」**。
2. 观察：
   - payments 全集群仅 2 个驱逐额度，两个节点合计也只核准 2 个，其余 `WAITING`；
   - gateway 仅 1 个额度，第 2 个 Pod 立刻 `WAITING`，节点卡片出现「受阻应用」；
   - 两个应用互不影响——gateway 额度耗尽时 payments 仍在正常驱逐。
3. 对 `EVICTING` 旧副本点 **「模拟旧 Pod 退出」**，对 `REPLACING` 替代副本点
   **「模拟替代 Pod 就绪」**。
4. 替代副本就绪后，观察等待队列 FIFO 队首被自动放行、额度重新归零。
5. 重复直到某节点旧副本全部 `EXITED`，节点显示 **「✅ 可以维护」**。
6. 点 **「复位演练」** 回到初始拓扑。

## HTTP API

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/` | 演练页面 |
| GET | `/api/state` | 完整快照（应用额度、节点 Pod、日志） |
| POST | `/api/nodes/<node_id>/drain` | 对节点发起排空 |
| POST | `/api/pods/<pod_id>/exit` | 旧副本 EVICTING → EXITED |
| POST | `/api/pods/<pod_id>/ready` | 替代副本 REPLACING → READY，并 FIFO 重判 |
| POST | `/api/reset` | 复位到初始场景 |

所有动作返回 `{ "ok": true, "state": {...} }`；业务校验失败返回
`{ "ok": false, "error": "..." }` 与 HTTP 400。

## 测试

核心引擎不依赖 Flask，仅用标准库即可测试：

```bash
python3 -m unittest discover -s tests -t . -v
```

覆盖：初始拓扑与额度、单节点排空的核准/受阻、两节点并发共享全局额度、
替代副本就绪后的 FIFO 重判、应用间额度独立、配对不重复计数、
节点可维护判定、非法状态转移与复位。

## 目录结构

```
.
├── app/
│   ├── config.py          # 3 节点、2 应用与 min_ready 配置
│   ├── engine.py          # 线程安全的排空调度引擎（纯标准库）
│   ├── server.py          # Flask 路由与 JSON API
│   ├── templates/index.html
│   └── static/{style.css,app.js}
├── tests/test_engine.py   # 引擎语义测试
├── wsgi.py                # gunicorn / flask 入口
├── Dockerfile
├── docker-compose.yml
└── requirements.txt
```
