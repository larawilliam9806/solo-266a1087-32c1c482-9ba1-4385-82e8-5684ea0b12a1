# DrainLab — Kubernetes 节点并发排空本地演练台

一个用 Flask 做的本地演练页，模拟 **PDB（Pod Disruption Budget）语义下，
两台节点同时排空时如何保证每个应用仍留有足够的就绪副本**。内置 3 台模拟节点、
2 个应用，值班员可在页面上并发发起排空，并手动推进“旧 Pod 退出 / 替代 Pod 就绪”。

**所有演练状态都持久化到磁盘**：每个动作（排空 / 旧 Pod 退出 / 替代 Pod 就绪 /
复位）都在隔离副本上先演算，**等结果原子落盘成功后才返回成功**；容器重启后
值班员能接着做上一次的演练。页面还提供“写盘闸门”，可暂停下一次写盘，再选择
继续写入或模拟写入失败——写失败时整次操作的影响全部撤销，可原样重试。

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

## 落盘持久化与写盘闸门

### 先演算、后落盘、再返回

每个写动作都走同一套事务流程（`app/storage.py` 的 `DrillService._apply`）：

1. 在当前引擎的**隔离深拷贝**上完成全部裁决（含 FIFO 重判、替代 Pod 创建）；
2. 经过**写盘闸门**；
3. 以“临时文件 + `fsync` + `os.replace` 原子改名”把完整快照写入
   `state.json`（同目录另有独立的 `gate.json` 记录闸门状态）；
4. 落盘成功后，副本才替换正式引擎，接口返回成功。

因此：

* **写失败即整次回滚**：副本被直接丢弃，正式引擎与磁盘都保持操作前的值。
  即使一次“替代 Pod 就绪”本应带动等待队列放行，写失败时 Pod 状态、驱逐额度、
  FIFO 队列、Pod 序号计数器也全部回到操作前，值班员可对同一动作重试。
* **业务校验失败不落盘**：非法状态转移在副本上即抛错，连写盘都不会发生。
* **读不阻塞写**：读请求（`/api/state`）只看“上一次成功落盘”的引擎引用，
  不获取写锁。某个标签页的写盘在闸门处挂起时，其他标签页轮询到的仍是
  上一次落盘的状态。
* **重启接着演练**：状态 JSON 里保存了全部 Pod（含编号与 `replaces` 接替
  关系）、节点状态、每个应用的 FIFO 等待顺序、Pod 序号计数器与演练纪元。
  容器重启后从同一数据目录恢复，编号严格递增、不复用历史编号；同一场演练
  里新建的替代 Pod 永远使用尚未用过的编号。

### 写盘闸门（页面顶部面板）

| 模式 | 行为 |
| --- | --- |
| `RUNNING` | 默认。写盘直接放行，动作正常落盘返回 |
| `PAUSED` | 下一次写盘在闸门处阻塞，页面显示“N 次写盘等待中”；读请求不受影响 |
| `FAIL_NEXT` | 下一次写盘抛 `WriteFailure`（HTTP 500），整次操作回滚；处理完闸门回到 `PAUSED`，可反复制造失败 |

闸门状态写入 `gate.json`，**重启后仍保持暂停**。典型演练：暂停 → 发起一个
动作（请求挂起）→ 在另一标签页确认看到的还是旧状态 → 点“模拟写入失败”
看到回滚 → 重试同一动作 → 点“继续写入”使其落盘成功。

## 快速开始

### 方式一：docker compose（推荐）

```bash
docker compose up --build
# 浏览器打开 http://localhost:8000
```

compose 把命名卷 `drainlab-data` 挂载到容器内 `/data`（由环境变量
`DRAINLAB_DATA_DIR` 指定）。`docker compose restart`、容器被 `restart:
unless-stopped` 自动拉起，甚至 `docker compose down && up` 之后，只要卷还在，
值班员就能从上次落盘的现场继续。

### 方式二：本地 Python

```bash
pip install -r requirements.txt
python wsgi.py            # 或：flask --app wsgi run --host 0.0.0.0 --port 8000
```

本地运行默认把状态写到工作目录下的 `data/`（已加入 `.gitignore`），
可用 `DRAINLAB_DATA_DIR=/path/to/dir` 覆盖。

> gunicorn 配置为 **单 worker + 多线程**：正式引擎在进程内只保留一份并以
> 可重入锁保护，多 worker 会各自持有一份状态。worker 超时拉长到 300s，
> 以便写盘闸门暂停时动作请求可以在闸门处等待值班员操作而不被强杀。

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
| GET | `/api/state` | 完整快照（应用额度、节点 Pod、日志、闸门状态、落盘时间） |
| POST | `/api/nodes/<node_id>/drain` | 对节点发起排空 |
| POST | `/api/pods/<pod_id>/exit` | 旧副本 EVICTING → EXITED |
| POST | `/api/pods/<pod_id>/ready` | 替代副本 REPLACING → READY，并 FIFO 重判 |
| POST | `/api/reset` | 复位到初始场景（演练纪元 +1，落盘后返回） |
| POST | `/api/gate/pause` | 暂停下一次写盘（指令本身立即落盘） |
| POST | `/api/gate/resume` | 继续写入，放行闸门处等待的写盘 |
| POST | `/api/gate/fail-next` | 下一次写盘模拟失败并整次回滚 |

所有动作返回 `{ "ok": true, "state": {...} }`；业务校验失败返回
`{ "ok": false, "error": "..." }` 与 HTTP 400（不触发写盘）；
写盘被闸门模拟失败时返回 HTTP 500，响应同样带回操作前的 `state`。

## 测试

核心引擎与持久化层都不依赖 Flask，仅用标准库即可测试：

```bash
python3 -m unittest discover -s tests -t . -v
```

覆盖：初始拓扑与额度、单节点排空的核准/受阻、两节点并发共享全局额度、
替代副本就绪后的 FIFO 重判、应用间额度独立、配对不重复计数、
节点可维护判定、非法状态转移与复位；以及**动作先落盘后返回、重启恢复
Pod 编号/接替关系/等待顺序、重启后新编号不复用、暂停期间读旧状态不阻塞、
写失败全量回滚（Pod 状态/额度/队列/序号）后可重试、闸门状态抗重启、
失败后第二个写盘仍可成功提交**。

## 目录结构

```
.
├── app/
│   ├── config.py          # 3 节点、2 应用与 min_ready 配置
│   ├── engine.py          # 线程安全的排空调度引擎（纯标准库，可序列化/克隆）
│   ├── storage.py         # 原子落盘、写盘闸门、事务回滚与重启恢复
│   ├── server.py          # Flask 路由与 JSON API
│   ├── templates/index.html
│   └── static/{style.css,app.js}
├── tests/
│   ├── test_engine.py     # 引擎语义测试
│   └── test_storage.py    # 持久化、闸门与回滚测试
├── wsgi.py                # gunicorn / flask 入口
├── Dockerfile
├── docker-compose.yml     # 命名卷 drainlab-data -> /data
└── requirements.txt
```

落盘文件（运行期生成，默认 `./data/`，容器内 `/data/`）：

* `state.json`：完整引擎快照（Pod、节点、FIFO 队列、序号计数器、纪元、日志）
  与内嵌闸门状态；
* `gate.json`：闸门的独立耐久副本，暂停/继续/失败指令立即写入。
