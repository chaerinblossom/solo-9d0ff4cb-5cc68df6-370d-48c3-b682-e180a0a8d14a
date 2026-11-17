# 写入切流反向代理（FastAPI + SQLite）

值班工程师更新服务节点时，用本系统把写入流量从旧节点切到备用节点。核心保证：

- **并发切流的确认/生效顺序（围栏令牌）**：每次 `/api/switch` 都登记一个单调递增的
  `decision_id`。健康探测在锁外进行、可任意交错；探测回来时只有**仍是最新有效决定**
  的请求才能改路由表，过期决定一律落 `EXPIRED`、一个字节都不写路由，并返回
  `409 expired` 明确提示"本请求已过期"。因此**较晚发起的有效决定一定保留，过期探测
  不可能覆盖它**（例如旧窗口显示 B 为现役、点切回 A 的同时，另一窗口已发起 A→B）。
- **目标已是现役也算有效决定（noop）**：noop 同样拿到决定令牌并立即 `APPLIED`，
  从而把所有更早、仍在探测中的决定顶成过期；接口会明确说明它取代了哪些在途探测。
- **探测失败不改变现役节点**：探测失败只把该决定落 `BLOCKED` 并返回 `409 blocked`，
  路由表保持不变；`BLOCKED` 与 `EXPIRED` 在响应和页面里明确区分。
- **探测期间写入按当时路由投递一次**：探测期间不碰路由表，新写入仍按 `route` 表里的
  现役节点投递，恰好一次。
- **不中断已送达的写入**：每个写入在投递前快照现役节点并持久化绑定，切流只改路由表，
  不取消在途请求；回执仍从**原送达节点**读取，连续多次/交错切流也不打断它。
- **不重复投递**：代理对任何写入只发一次。连接失败标 `FAILED`、读超时标
  `TIMEOUT_UNCERTAIN`，都**不会**自动改投另一节点；后端两侧写入 ID 集合永不相交。
- **超时显式不确定**：写入已在后端落库但回执超时（读超时）时返回 504 +
  `TIMEOUT_UNCERTAIN`，页面醒目提示，可事后点"向原节点查询"核实，由原节点就地更正状态。

## 目录结构

```
backend/            模拟写入后端（两个实例，各自 SQLite 保存收到的写入）
  app/main.py       慢回执 delay、健康故障注入 /control/fault、探测延迟 /control/probe-delay、
                    /healthz、/records
  Dockerfile
proxy/              FastAPI 反向代理 + 切流控制台
  app/main.py       代理、切流围栏、探测（含按节点串行锁与短 TTL 缓存）、在途/排空跟踪
  app/db.py         SQLite 持久层（nodes / route / switch_decisions / writes / events）
  app/dashboard.html 切流网页（实际路由+最新决定号、每次切流决定结果、排空、写入、事件）
  Dockerfile
docker-compose.yml  一键启动 proxy + backend-a + backend-b（含健康检查与数据卷）
scripts/selftest.py 纯标准库端到端自测（53 项断言，含交错切流围栏场景）
```

## 用 Docker Compose 启动

```bash
docker compose up --build
# 控制台： http://localhost:8080/
```

- 后端各自把写入保存在卷 `backend-a-data` / `backend-b-data` 的 `/data/writes.db`；
  代理状态在卷 `proxy-data` 的 `/data/proxy.db`。
- 想演练回执超时，可把 compose 里 `WRITER_READ_TIMEOUT` 调小（如 `2`）后重建。

## 不用 Docker 的本地运行（开发/自测）

```bash
python -m venv .venv && . .venv/bin/activate
pip install -r proxy/requirements.txt        # 后端依赖相同
mkdir -p .run/data
NODE_NAME=A BACKEND_DB=$PWD/.run/data/a.db \
  python -m uvicorn app.main:app --app-dir backend --port 8001 &
NODE_NAME=B BACKEND_DB=$PWD/.run/data/b.db \
  python -m uvicorn app.main:app --app-dir backend --port 8002 &
NODE_A_NAME=A NODE_B_NAME=B \
BACKEND_A_URL=http://127.0.0.1:8001 BACKEND_B_URL=http://127.0.0.1:8002 \
PROXY_DB=$PWD/.run/data/proxy.db \
  python -m uvicorn app.main:app --app-dir proxy --port 8080
```

## 网页操作演练

1. 慢回执延迟填 `10` 秒，点"投递写入"，在请求返回前立刻点另一节点的"切换流量"；
2. 观察：现役节点立即变更；旧节点卡片显示 **DRAINING 排空中** 与在途写入 ID；
   慢请求结束后仍由旧节点回执，写入只存在于旧节点；
3. 点某节点"注入健康故障"后再向它切流：收到 409 `BLOCKED` 拦截提示，现役节点不变；
4. **交错切流演练（复现并发缺陷）**：给目标节点点"设 5 秒"探测延迟，点"切换流量"后
   立刻在另一个窗口/标签页点切回。先发起的请求探测回来时拿到 409 `EXPIRED`
   "本切流请求已过期"，决定表中它显示 **EXPIRED 已过期** 且"生效后路由=未改动"，
   实际路由只由较晚的有效决定决定；
5. "拉取 A/B 的记录"可对比两个后端各自 SQLite 中保存的写入；
6. 超时写入显示红色 **TIMEOUT_UNCERTAIN**，点"向原节点查询"可核实真实落库情况。

## HTTP 接口（代理 8080）

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| POST | `/api/writes?delay=秒` | 投递写入（代理只投一次，绑定当前现役节点） |
| POST | `/api/switch` | body `{"target":"B"}`；返回带 `decision_id`。成功 `APPLIED`/`noop`；探测失败 `409 blocked`（路由不变）；被更新决定顶掉 `409 expired`（明确提示已过期、路由不变） |
| GET  | `/api/status` | 实际路由 `active`、`latest_decision_id`、近 20 条 `decisions`、健康、排空/在途、全部写入与事件 |
| GET  | `/api/writes/{id}/refresh` | 向**原送达节点**查询回执并就地更新状态 |
| GET  | `/api/nodes/{name}/records` | 透传该后端自己保存的写入记录 |
| POST | `/api/nodes/{name}/fault` | 注入/解除健康故障 `{"on": true|false}` |
| POST | `/api/nodes/{name}/probe-delay` | 让该节点 `/healthz` 人为延迟 `{"seconds": 5}`，`0` 恢复（只影响探测，不影响写入） |

切流响应字段：`decision_id`（本请求令牌）、`latest_decision_id`（当前最新决定）、
`active`（响应时实际现役节点）；失败时 `blocked` 与 `expired` 互斥，便于页面区分提示。

## 自测

```bash
python -I scripts/selftest.py            # 自动拉起 3 个进程，跑完即清理
```

覆盖：普通写入无重复、慢回执在途切流、探测失败保旧路由（BLOCKED）、连续再次切流不打断
在途写入、读超时 504 不确定且不补投（事后向原节点核实可转 ACKED）、两侧后端记录不相交
且与代理一一对应，以及**并发切流围栏**：探测期间写入按当时路由投递、noop/后发起决定
顶掉在途探测、过期决定 409 EXPIRED 且绝不写路由、在途写入在交错切流下仍由原节点回执。

## 关键环境变量

| 变量 | 默认 | 含义 |
| --- | --- | --- |
| `WRITER_READ_TIMEOUT` | 30 | 等回执读超时秒数，超时即结果不确定 |
| `CONNECT_TIMEOUT` | 3 | 连接超时，连接失败视为未送达 `FAILED` |
| `PROBE_TIMEOUT` | 2.5 | 切流健康探测超时 |
| `BACKEND_A_URL` / `BACKEND_B_URL` | 本地 8001/8002 | 两个后端地址 |
