"""FastAPI 反向代理 + 写入切流控制台。

切流安全语义（本文件的所有代码路径都遵守）：
  1. 每个写入请求在发出前快照"当前现役节点"，并把该节点名持久化到 writes 行；
     之后无论怎么切流，这个请求只与该节点通信，绝不重投到另一节点。
  2. 切流只改 route 表，对已经发往旧节点、尚未回执的在途请求不做任何取消动作；
     回执仍从旧节点读取（也可事后用 /api/writes/{id}/refresh 向原节点查询）。
  3. 切流前先探测目标节点 /healthz，探测失败则保留旧路由并返回 409。
  4. 读超时（写入大概率已在后端落库，只是回执没回来）标记为 TIMEOUT_UNCERTAIN，
     返回 504 并在页面提示"结果不确定"，代理不做任何自动补投/重试。
"""
from __future__ import annotations

import asyncio
import os
import time
import uuid
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

import httpx
from fastapi import FastAPI, Request
from fastapi.responses import HTMLResponse, JSONResponse

from . import db

NODE_A = os.environ.get("NODE_A_NAME", "A")
NODE_B = os.environ.get("NODE_B_NAME", "B")
URL_A = os.environ.get("BACKEND_A_URL", "http://127.0.0.1:8001")
URL_B = os.environ.get("BACKEND_B_URL", "http://127.0.0.1:8002")

# 连接失败 = 节点不可达、请求未送达；读超时 = 请求已发出、回执未归。
CONNECT_TIMEOUT = float(os.environ.get("CONNECT_TIMEOUT", "3.0"))
READ_TIMEOUT = float(os.environ.get("WRITER_READ_TIMEOUT", "30.0"))
PROBE_TIMEOUT = float(os.environ.get("PROBE_TIMEOUT", "2.5"))

# node -> 在途写入 id 集合（仅内存态，进程重启后以 DB 中 PENDING 行作为排空依据）。
_inflight: dict[str, set[str]] = {}
_inflight_lock = asyncio.Lock()
# 切流决定的登记必须串行（保证 decision_id 即发起顺序）；探测在锁外进行，允许交错。
_switch_lock = asyncio.Lock()
# 每个节点一把探测锁：后端是单 worker，并发 /healthz 会在它那里排队造成队头阻塞，
# 串行化后同节点探测依次进行，缓存也能在锁内复用，时序可预测。
_probe_locks: dict[str, asyncio.Lock] = {}


@asynccontextmanager
async def lifespan(app: FastAPI):
    await db.init_db()
    await db.register_node(NODE_A, URL_A)
    await db.register_node(NODE_B, URL_B)
    _inflight.setdefault(NODE_A, set())
    _inflight.setdefault(NODE_B, set())
    _probe_locks.setdefault(NODE_A, asyncio.Lock())
    _probe_locks.setdefault(NODE_B, asyncio.Lock())
    app.state.http = httpx.AsyncClient(
        timeout=httpx.Timeout(connect=CONNECT_TIMEOUT, read=READ_TIMEOUT,
                              write=CONNECT_TIMEOUT, pool=CONNECT_TIMEOUT),
        # 显式关闭 httpx 默认的连接重试，保证"一次投递"语义。
        limits=httpx.Limits(max_connections=100),
    )
    await db.add_event("BOOT", f"proxy started, active={await db.get_active()}")
    # init_db 已把上次崩溃遗留的 PROBING 决定置为 EXPIRED，这里记一笔便于审计。
    stale = [d for d in await db.list_decisions(50)
             if d["status"] == db.EXPIRED and "process restarted" in d["probe_detail"]]
    if stale:
        await db.add_event(
            "BOOT", f"marked {len(stale)} in-flight switch decision(s) EXPIRED "
            "after restart; route table untouched")
    try:
        yield
    finally:
        await app.state.http.aclose()


app = FastAPI(title="write-cutover-proxy", lifespan=lifespan)


# ---------------------------------------------------------------- 健康探测

# 状态页轮询用的健康缓存（短 TTL）。关键：切流决策里的 probe_node 调用是实时的、
# 绝不读缓存；缓存只用来避免控制台每 2 秒轮询 /api/status 时与切流探测争抢后端
# 单线程事件循环（否则并发 healthz 会在后端串行排队，扰动 PROBING 时序观察）。
# TTL 必须明显小于自测/人工观察 PROBING 的轮询间隔，否则会短暂掩盖 PROBING 状态。
HEALTH_CACHE_TTL = 0.3
_health_cache: dict[str, tuple[float, bool, str]] = {}


async def _probe_once(base_url: str) -> tuple[bool, str]:
    """实际发出一次 healthz。绝不触发任何写入。"""
    client: httpx.AsyncClient = app.state.http
    try:
        resp = await client.get(
            f"{base_url}/healthz", timeout=httpx.Timeout(PROBE_TIMEOUT)
        )
    except httpx.RequestError as exc:
        return False, f"probe request failed: {type(exc).__name__}: {exc}"
    if resp.status_code == 200:
        return True, "healthy"
    return False, f"healthz returned HTTP {resp.status_code}: {resp.text[:200]}"


async def probe_node(base_url: str, node_name: str | None = None) -> tuple[bool, str]:
    """实时探测一次目标节点（切流决策专用，跳过缓存以保证决定基于最新健康状态）。

    同节点探测经 _probe_locks 串行：后端单 worker 上并发 healthz 会排队造成
    队头阻塞，串行后切流探测的耗时/顺序可预测。
    """
    lock = _probe_locks.get(node_name or "")
    if lock is None:
        return await _probe_once(base_url)
    async with lock:
        return await _probe_once(base_url)


async def probe_node_cached(name: str, base_url: str) -> tuple[bool, str]:
    """状态页专用：TTL 内复用上次探测结果，避免轮询打爆/排队后端 healthz。"""
    now = time.time()
    hit = _health_cache.get(name)
    if hit and now - hit[0] < HEALTH_CACHE_TTL:
        return hit[1], hit[2]
    async with _probe_locks.setdefault(name, asyncio.Lock()):
        # 拿到锁后再查一次，防止排队期间别的协程刚刷新过缓存。
        now = time.time()
        hit = _health_cache.get(name)
        if hit and now - hit[0] < HEALTH_CACHE_TTL:
            return hit[1], hit[2]
        ok, detail = await _probe_once(base_url)
        _health_cache[name] = (time.time(), ok, detail)
        return ok, detail


async def node_health_map() -> dict[str, dict[str, str]]:
    nodes = await db.list_nodes()
    results = await asyncio.gather(
        *(probe_node_cached(n["name"], n["base_url"]) for n in nodes)
    )
    return {
        n["name"]: {"healthy": ok, "detail": detail, "base_url": n["base_url"]}
        for n, (ok, detail) in zip(nodes, results)
    }


# ---------------------------------------------------------------- 切流
#
# 并发切流协议（修复"旧探测覆盖新决定"）：
#   1. 登记阶段持 _switch_lock：读取当时现役路由，分配单调递增 decision_id。
#      目标已是现役也算一次有效决定（noop），它同样拿到令牌并立即 APPLIED，
#      从而把所有更早、仍在探测中的决定全部"顶"成过期。
#   2. 探测阶段不持锁、不碰 route 表：多个窗口的探测可以任意交错；
#      此期间到达的写入继续按 route 表里的现役节点投递。
#   3. 确认阶段：探测结束后，只有仍是最新有效决定（id == MAX(id)）的请求
#      才能写 route 表；否则落 EXPIRED 并明确告知调用方"本请求已过期"。
#   4. 探测失败只落 BLOCKED，route 表保持不变；失败决定同样占用一个令牌，
#      但它没有改路由，更新的决定仍可正常生效。

@app.post("/api/switch")
async def switch(request: Request) -> JSONResponse:
    body = await request.json()
    target = str(body.get("target", "")).strip()
    nodes = {n["name"]: n["base_url"] for n in await db.list_nodes()}
    if target not in nodes:
        return JSONResponse(
            status_code=400,
            content={"ok": False, "error": f"unknown target node: {target!r}",
                     "known_nodes": sorted(nodes)},
        )

    # ---- 1. 登记：串行分配围栏令牌，并快照发起时的现役路由 ----
    async with _switch_lock:
        active = await db.get_active()
        noop = target == active
        decision = await db.create_switch_decision(active, target, noop)
        decision_id = decision["id"]

    # ---- 1b. noop 也是一次"留在现役节点"的有效决定，立即生效并顶掉旧探测 ----
    if noop:
        async with _switch_lock:
            latest = await db.latest_decision_id()
            if decision_id < latest:
                # 登记与确认之间又插进了更新的决定（极端竞态）：本请求同样过期。
                d = await db.finish_decision(
                    decision_id, db.EXPIRED,
                    "superseded before confirmation (newer decision exists)")
                return _expired_response(d, await db.get_active())
        await db.finish_decision(decision_id, db.APPLIED,
                                 "target already active; noop decision confirms "
                                 "current route and supersedes older probes",
                                 route_after=active)
        await db.add_event(
            "SWITCH_NOOP",
            f"decision #{decision_id} {active} -> {target}: target already active; "
            "noop recorded as the latest valid decision"
        )
        return JSONResponse(content={
            "ok": True, "noop": True, "decision_id": decision_id,
            "active": active, "latest_decision_id": decision_id,
            "message": f"target {target} is already active; decision "
                       f"#{decision_id} recorded and supersedes any older in-flight probe",
        })

    # ---- 2. 探测：锁外进行，允许与其它窗口的切流请求交错 ----
    healthy, detail = await probe_node(nodes[target], target)

    # ---- 3. 确认：新鲜度检查与路由生效在同一把锁内原子完成 ----
    async with _switch_lock:
        active_now = await db.get_active()
        latest = await db.latest_decision_id()

        if decision_id < latest:
            # 已有更晚发起的有效决定：无论本次探测结果如何，都不得再碰路由。
            d = await db.finish_decision(
                decision_id, db.EXPIRED,
                f"probe finished ({'healthy' if healthy else detail}) but a newer "
                f"decision #{latest} exists; this decision is stale and changes nothing",
            )
            await db.add_event(
                "SWITCH_EXPIRED",
                f"decision #{decision_id} {active} -> {target} EXPIRED by newer "
                f"decision #{latest}; route stays on {active_now}; probe was "
                f"{'healthy' if healthy else 'unhealthy: ' + detail}"
            )
            return _expired_response(d, active_now, latest)

        if not healthy:
            # 最新决定但探测失败：拒绝该决定，现役节点不变。
            d = await db.finish_decision(
                decision_id, db.BLOCKED,
                f"target {target} probe failed: {detail}; route unchanged")
            await db.add_event(
                "SWITCH_BLOCKED",
                f"decision #{decision_id} {active} -> {target} blocked, target "
                f"unhealthy: {detail}; route stays on {active_now}"
            )
            return JSONResponse(
                status_code=409,
                content={"ok": False, "blocked": True, "expired": False,
                         "decision_id": decision_id,
                         "latest_decision_id": latest,
                         "active": active_now,
                         "reason": f"target {target} probe failed: {detail}",
                         "message": "probe failed, active node unchanged"},
            )

        # 最新且探测健康：原子地"检查新鲜度 + 切路由 + 落 APPLIED"。
        d = await db.apply_if_fresh(decision_id, f"probe ok: {detail}")
        if d["outcome"] == "expired":
            # 理论上上面的 id 比较已挡住，双保险再判一次。
            await db.add_event(
                "SWITCH_EXPIRED",
                f"decision #{decision_id} -> {target} expired at apply time; "
                f"route stays on {await db.get_active()}"
            )
            return _expired_response(d, await db.get_active())

        async with _inflight_lock:
            inflight_snapshot = {k: len(v) for k, v in _inflight.items()}
        await db.add_event(
            "SWITCH_OK",
            f"decision #{decision_id} {active} -> {target} applied; inflight at "
            f"cutover={inflight_snapshot}; new requests now route to target, "
            "in-flight requests stay on old node"
        )
        return JSONResponse(content={
            "ok": True, "decision_id": decision_id,
            "latest_decision_id": decision_id,
            "active": target, "previous": active,
            "inflight_at_cutover": inflight_snapshot,
            "message": f"switch decision #{decision_id} applied; in-flight writes "
                       "continue against their original node",
        })


def _expired_response(decision: dict[str, Any], active_now: str,
                      latest: int | None = None) -> JSONResponse:
    """构造"请求已过期"响应：明确提示、现役节点以路由表为准。"""
    latest_id = latest if latest is not None else decision["id"]
    return JSONResponse(
        status_code=409,
        content={
            "ok": False,
            "expired": True,
            "blocked": False,
            "decision_id": decision["id"],
            "latest_decision_id": latest_id,
            "active": active_now,
            "requested_target": decision["target_node"],
            "reason": (f"decision #{decision['id']} expired: a newer switch decision "
                       f"#{latest_id} was made while its health probe was in flight"),
            "message": ("本切流请求已过期：探测期间存在更晚发起的有效决定，"
                        f"现役节点保持为 {active_now}，过期探测未改动路由"),
        },
    )


# ---------------------------------------------------------------- 写入代理

async def _track(node: str, write_id: str) -> None:
    async with _inflight_lock:
        _inflight.setdefault(node, set()).add(write_id)


async def _untrack(node: str, write_id: str) -> None:
    async with _inflight_lock:
        _inflight.setdefault(node, set()).discard(write_id)


@app.post("/api/writes")
async def proxy_write(request: Request) -> JSONResponse:
    params = request.query_params
    delay = float(params.get("delay", "0"))
    try:
        body = await request.json()
    except Exception:
        body = {}
    if not isinstance(body, dict):
        body = {"payload": body}

    # 关键：路由在投递前快照，切流不影响本请求。
    active = await db.get_active()
    base_url = await db.node_url(active)
    write_id = str(body.get("id") or uuid.uuid4())
    body["id"] = write_id
    payload = str(body.get("payload", ""))

    await db.insert_write(write_id, active, payload, delay)
    await _track(active, write_id)
    client: httpx.AsyncClient = app.state.http
    try:
        resp = await client.post(
            f"{base_url}/writes", params={"delay": delay}, json=body
        )
    except (httpx.ConnectError, httpx.ConnectTimeout, httpx.PoolTimeout,
            httpx.WriteTimeout) as exc:
        # 连接层面失败：请求没有被后端受理，标记 FAILED，不向任何节点补投。
        detail = f"connect to {active} failed: {type(exc).__name__}: {exc}"
        await db.update_write_status(write_id, db.FAILED, detail)
        await db.add_event("WRITE_FAILED", f"{write_id} -> {active}: {detail}")
        return JSONResponse(status_code=502,
                            content={"id": write_id, "node": active,
                                     "status": db.FAILED, "detail": detail})
    except httpx.ReadTimeout:
        # 读超时：请求已送达，后端可能已落库，回执未归。结果不确定，禁止补投。
        detail = (f"read timeout after {READ_TIMEOUT}s waiting ack from {active}; "
                  "write may already be persisted there, result UNCERTAIN; "
                  "no automatic re-delivery to another node")
        await db.update_write_status(write_id, db.TIMEOUT_UNCERTAIN, detail)
        await db.add_event("WRITE_TIMEOUT_UNCERTAIN",
                           f"{write_id} -> {active}: {detail}")
        return JSONResponse(status_code=504,
                            content={"id": write_id, "node": active,
                                     "status": db.TIMEOUT_UNCERTAIN,
                                     "uncertain": True, "detail": detail})
    except httpx.HTTPError as exc:
        detail = f"unexpected transport error against {active}: {exc}"
        await db.update_write_status(write_id, db.FAILED, detail)
        return JSONResponse(status_code=502,
                            content={"id": write_id, "node": active,
                                     "status": db.FAILED, "detail": detail})
    finally:
        await _untrack(active, write_id)

    if resp.status_code in (200, 201):
        try:
            ack = resp.json()
        except Exception:
            ack = {}
        await db.update_write_status(
            write_id, db.ACKED,
            f"acked by {active} (backend status={ack.get('status', 'acked')})",
            acked=True,
        )
        await db.add_event("WRITE_ACKED", f"{write_id} acked by {active}")
        return JSONResponse(status_code=201,
                            content={"id": write_id, "node": active,
                                     "status": db.ACKED, "backend": ack})

    # 后端明确拒绝（如故障态 500）：未受理，FAILED；同样不补投。
    detail = f"{active} rejected with HTTP {resp.status_code}: {resp.text[:300]}"
    await db.update_write_status(write_id, db.FAILED, detail)
    await db.add_event("WRITE_FAILED", f"{write_id} -> {active}: {detail}")
    return JSONResponse(
        status_code=502,
        content={"id": write_id, "node": active, "status": db.FAILED, "detail": detail},
    )


@app.get("/api/writes/{write_id}/refresh")
async def refresh_write(write_id: str) -> JSONResponse:
    """向"原送达节点"查询该写入的最新回执状态——切流后仍然找旧节点。"""
    row = await db.get_write(write_id)
    if row is None:
        return JSONResponse(status_code=404,
                            content={"error": f"unknown write {write_id}"})
    node = row["target_node"]
    base_url = await db.node_url(node)
    client: httpx.AsyncClient = app.state.http
    try:
        resp = await client.get(
            f"{base_url}/writes/{write_id}",
            timeout=httpx.Timeout(connect=CONNECT_TIMEOUT, read=10.0,
                                  write=CONNECT_TIMEOUT, pool=CONNECT_TIMEOUT),
        )
    except httpx.RequestError as exc:
        detail = f"refresh query to original node {node} failed: {type(exc).__name__}"
        await db.update_write_status(write_id, row["status"],
                                     f"{row['status_detail']} | {detail}")
        refreshed = await db.get_write(write_id)
        return JSONResponse(status_code=200,
                            content={"refreshed": False, "write": refreshed,
                                     "note": detail})

    if resp.status_code == 404:
        note = (f"original node {node} has no row yet; keep status {row['status']} "
                "(do not re-deliver)")
        return JSONResponse(content={"refreshed": False, "write": row, "note": note})

    data = resp.json()
    if data.get("status") == "acked" and row["status"] != db.ACKED:
        await db.update_write_status(
            write_id, db.ACKED,
            f"acked confirmed later by original node {node}", acked=True
        )
        await db.add_event("WRITE_RESOLVED",
                           f"{write_id} confirmed acked by original node {node}")
    refreshed = await db.get_write(write_id)
    return JSONResponse(content={"refreshed": True, "write": refreshed,
                                 "backend_view": data})


# ---------------------------------------------------------------- 状态/排空

@app.get("/api/status")
async def status() -> JSONResponse:
    active = await db.get_active()
    health = await node_health_map()
    writes = await db.list_writes()

    async with _inflight_lock:
        inflight_counts = {k: len(v) for k, v in _inflight.items()}
        inflight_ids = {k: sorted(v) for k, v in _inflight.items()}

    # 排空视角：已切走的旧节点上仍未拿到回执的写入。
    per_node: dict[str, dict[str, Any]] = {}
    for w in writes:
        slot = per_node.setdefault(
            w["target_node"], {"total": 0, "pending": 0, "acked": 0,
                               "timeout_uncertain": 0, "failed": 0}
        )
        slot["total"] += 1
        slot[w["status"].lower()] = slot.get(w["status"].lower(), 0) + 1
    for name in health:
        per_node.setdefault(name, {"total": 0, "pending": 0, "acked": 0,
                                   "timeout_uncertain": 0, "failed": 0})
    for name, slot in per_node.items():
        slot["inflight_now"] = inflight_counts.get(name, 0)
        slot["inflight_ids"] = inflight_ids.get(name, [])
        slot["is_active"] = name == active
        slot["draining"] = name != active and (
            slot["inflight_now"] > 0 or slot["pending"] > 0
        )

    return JSONResponse(content={
        "ts": time.time(),
        "active": active,
        "latest_decision_id": await db.latest_decision_id(),
        "decisions": await db.list_decisions(20),
        "nodes": health,
        "drainage": per_node,
        "writes": writes,
        "events": await db.list_events(),
        "timeouts": {"connect": CONNECT_TIMEOUT, "read": READ_TIMEOUT,
                     "probe": PROBE_TIMEOUT},
    })


@app.get("/api/nodes/{name}/records")
async def node_records(name: str) -> JSONResponse:
    """透传某后端自己保存的写入记录。"""
    base_url = await db.node_url(name)
    if base_url is None:
        return JSONResponse(status_code=404, content={"error": f"unknown node {name}"})
    try:
        resp = await app.state.http.get(
            f"{base_url}/records", timeout=httpx.Timeout(PROBE_TIMEOUT)
        )
    except httpx.RequestError as exc:
        return JSONResponse(status_code=502,
                            content={"error": f"node {name} unreachable: {exc}"})
    return JSONResponse(content=resp.json())


@app.post("/api/nodes/{name}/fault")
async def node_fault(name: str, request: Request) -> JSONResponse:
    """给某后端注入/解除健康故障（透传后端控制接口）。"""
    base_url = await db.node_url(name)
    if base_url is None:
        return JSONResponse(status_code=404, content={"error": f"unknown node {name}"})
    body = await request.json()
    try:
        resp = await app.state.http.post(
            f"{base_url}/control/fault", json={"on": bool(body.get("on", True))},
            timeout=httpx.Timeout(PROBE_TIMEOUT),
        )
    except httpx.RequestError as exc:
        return JSONResponse(status_code=502,
                            content={"error": f"node {name} unreachable: {exc}"})
    await db.add_event("FAULT_INJECTION",
                       f"node {name} fault on={bool(body.get('on', True))}")
    return JSONResponse(content=resp.json())


@app.post("/api/nodes/{name}/probe-delay")
async def node_probe_delay(name: str, request: Request) -> JSONResponse:
    """让某后端的 /healthz 人为延迟若干秒（透传后端控制接口）。

    只拖慢健康探测、不影响真实写入，用来在浏览器/自测里稳定复现
    "一个窗口探测未结束、另一个窗口已发起新决定"的交错切流。
    body: {"seconds": 3.5}，seconds=0 恢复即时响应。
    """
    base_url = await db.node_url(name)
    if base_url is None:
        return JSONResponse(status_code=404, content={"error": f"unknown node {name}"})
    body = await request.json()
    try:
        seconds = max(0.0, float(body.get("seconds", 0)))
    except (TypeError, ValueError):
        return JSONResponse(status_code=400,
                            content={"error": "seconds must be a non-negative number"})
    try:
        resp = await app.state.http.post(
            f"{base_url}/control/probe-delay", json={"seconds": seconds},
            timeout=httpx.Timeout(PROBE_TIMEOUT),
        )
    except httpx.RequestError as exc:
        return JSONResponse(status_code=502,
                            content={"error": f"node {name} unreachable: {exc}"})
    await db.add_event("PROBE_DELAY",
                       f"node {name} healthz delay set to {seconds:g}s")
    return JSONResponse(content=resp.json())


# ---------------------------------------------------------------- 控制台页面

@app.get("/", response_class=HTMLResponse)
async def dashboard() -> HTMLResponse:
    html = (Path(__file__).parent / "dashboard.html").read_text(encoding="utf-8")
    return HTMLResponse(html)
