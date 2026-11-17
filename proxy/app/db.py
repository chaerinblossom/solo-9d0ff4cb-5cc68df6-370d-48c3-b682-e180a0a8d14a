"""代理侧 SQLite 持久层：节点配置、当前路由、写入记录、切流事件。

写入记录一旦落库即代表"已送达某节点"，回执状态只能就地向原节点查询更新，
任何状态机代码都不会把同一条写入再投到另一个节点。
"""
from __future__ import annotations

import os
import time
from typing import Any

import aiosqlite

DB_PATH = os.environ.get("PROXY_DB", "/data/proxy.db")

# 写入状态机
PENDING = "PENDING"        # 已送达/投递中，尚未拿到回执
ACKED = "ACKED"            # 已拿到原节点成功回执
TIMEOUT_UNCERTAIN = "TIMEOUT_UNCERTAIN"  # 写入已落库但回执超时，结果不确定
FAILED = "FAILED"          # 节点明确拒绝（连接前失败/5xx），未送达

# 切流决定状态机（并发切流的确认/生效顺序靠 decision_id 这个围栏令牌保证）
PROBING = "PROBING"        # 已登记决定，目标节点 /healthz 探测进行中
APPLIED = "APPLIED"        # 探测通过且本决定仍是最新有效决定，路由已按它生效
BLOCKED = "BLOCKED"        # 探测失败：决定被拒绝，路由表未改动
EXPIRED = "EXPIRED"        # 探测回来时已有更新的有效决定，本决定作废，绝不写路由

# 单连接 + 单写锁，SQLite 写入串行化，避免 lock 竞争。
_conn: aiosqlite.Connection | None = None
_write_lock: Any = None


async def init_db() -> None:
    global _conn, _write_lock
    os.makedirs(os.path.dirname(DB_PATH), exist_ok=True)
    _conn = aiosqlite.connect(DB_PATH)
    await _conn
    _write_lock = asyncio_lock()
    _conn.row_factory = aiosqlite.Row
    await _conn.execute("PRAGMA journal_mode=WAL")
    await _conn.execute(
        """
        CREATE TABLE IF NOT EXISTS nodes (
            name        TEXT PRIMARY KEY,
            base_url    TEXT NOT NULL,
            created_at  REAL NOT NULL
        )
        """
    )
    await _conn.execute(
        """
        CREATE TABLE IF NOT EXISTS route (
            id          INTEGER PRIMARY KEY CHECK (id = 1),
            active      TEXT NOT NULL,
            updated_at  REAL NOT NULL
        )
        """
    )
    await _conn.execute(
        """
        CREATE TABLE IF NOT EXISTS writes (
            id           TEXT PRIMARY KEY,
            target_node  TEXT NOT NULL,
            payload      TEXT NOT NULL,
            delay_hint   REAL NOT NULL DEFAULT 0,
            status       TEXT NOT NULL,
            status_detail TEXT NOT NULL DEFAULT '',
            created_at   REAL NOT NULL,
            updated_at   REAL NOT NULL,
            acked_at     REAL
        )
        """
    )
    await _conn.execute(
        """
        CREATE TABLE IF NOT EXISTS events (
            id          INTEGER PRIMARY KEY AUTOINCREMENT,
            ts          REAL NOT NULL,
            kind        TEXT NOT NULL,
            message     TEXT NOT NULL
        )
        """
    )
    await _conn.execute(
        """
        CREATE TABLE IF NOT EXISTS switch_decisions (
            id            INTEGER PRIMARY KEY AUTOINCREMENT,
            from_node     TEXT NOT NULL,
            target_node   TEXT NOT NULL,
            noop          INTEGER NOT NULL DEFAULT 0,
            status        TEXT NOT NULL,
            probe_detail  TEXT NOT NULL DEFAULT '',
            route_before  TEXT NOT NULL,
            route_after   TEXT,
            created_at    REAL NOT NULL,
            finished_at   REAL
        )
        """
    )
    # 旧版本库升级：已存在但缺新表时上面的 IF NOT EXISTS 已处理，无需额外迁移。
    await _conn.commit()
    # 上次进程异常退出时可能留下 PROBING 决定；它们持有的探测结果永远不会回来，
    # 一律标记为 EXPIRED，路由表（route 表才是现役事实）不受影响。
    await _conn.execute(
        "UPDATE switch_decisions SET status = ?, finished_at = ?, "
        "probe_detail = probe_detail || ' | process restarted before probe returned' "
        "WHERE status = ?",
        (EXPIRED, time.time(), PROBING),
    )
    await _conn.commit()


def asyncio_lock() -> Any:
    import asyncio

    return asyncio.Lock()


async def register_node(name: str, base_url: str) -> None:
    async with _write_lock:
        await _conn.execute(
            "INSERT OR IGNORE INTO nodes (name, base_url, created_at) VALUES (?, ?, ?)",
            (name, base_url, time.time()),
        )
        # 已存在则更新地址（compose 重建容器场景）。
        await _conn.execute(
            "UPDATE nodes SET base_url = ? WHERE name = ?", (base_url, name)
        )
        cur = await _conn.execute("SELECT COUNT(*) AS c FROM route")
        row = await cur.fetchone()
        if row["c"] == 0:
            await _conn.execute(
                "INSERT INTO route (id, active, updated_at) VALUES (1, ?, ?)",
                (name, time.time()),
            )
        await _conn.commit()


async def get_active() -> str:
    cur = await _conn.execute("SELECT active FROM route WHERE id = 1")
    row = await cur.fetchone()
    return row["active"]


async def set_active(name: str) -> None:
    async with _write_lock:
        await _conn.execute(
            "UPDATE route SET active = ?, updated_at = ? WHERE id = 1",
            (name, time.time()),
        )
        await _conn.commit()


# ------------------------------------------------ 切流决定（围栏令牌）
#
# 并发切流的正确性全部落在 switch_decisions 这张表上：
#   * 每个 /api/switch 请求先拿到一个单调递增的 decision_id（围栏令牌）；
#   * 探测（耗时、可交错）期间不碰 route 表，新写入仍按当时现役路由投递；
#   * 探测回来后在同一把写锁里做"我是否仍是最新有效决定"的检查，
#     只有最新决定可以改 route，旧决定只能落 EXPIRED。
# 因此"较晚发起的有效决定一定保留，过期探测不可能覆盖它"。

async def create_switch_decision(from_node: str, target: str, noop: bool) -> dict[str, Any]:
    """登记一个切流决定并返回其围栏令牌。调用方须持有进程内切流锁。"""
    async with _write_lock:
        cur = await _conn.execute(
            "INSERT INTO switch_decisions (from_node, target_node, noop, status, "
            "route_before, created_at) VALUES (?, ?, ?, ?, ?, ?)",
            (from_node, target, 1 if noop else 0, PROBING, from_node, time.time()),
        )
        await _conn.commit()
        decision_id = cur.lastrowid
        row = await get_decision(decision_id)
        return row


async def get_decision(decision_id: int) -> dict[str, Any] | None:
    cur = await _conn.execute(
        "SELECT * FROM switch_decisions WHERE id = ?", (decision_id,)
    )
    row = await cur.fetchone()
    return dict(row) if row else None


async def latest_decision_id() -> int:
    """当前最大决定令牌（即最新一次有效切流申请）。无决定时返回 0。"""
    cur = await _conn.execute("SELECT MAX(id) AS m FROM switch_decisions")
    row = await cur.fetchone()
    return int(row["m"] or 0)


async def apply_if_fresh(decision_id: int, probe_detail: str) -> dict[str, Any]:
    """探测通过后尝试让决定生效。

    在同一把写锁内完成"新鲜度检查 + 改路由 + 落终态"，杜绝交错探测覆盖：
      * 若已存在 id 更大的决定 -> 本决定 EXPIRED，route 表一个字节都不改；
      * 若本决定仍是最新 -> 切到 target 并标记 APPLIED。
    返回带 outcome（applied/expired）的决定行。
    """
    async with _write_lock:
        cur = await _conn.execute(
            "SELECT * FROM switch_decisions WHERE id = ?", (decision_id,)
        )
        row = await cur.fetchone()
        if row is None:
            raise KeyError(f"switch decision {decision_id} not found")
        latest = await latest_decision_id()
        now = time.time()
        if decision_id < latest:
            await _conn.execute(
                "UPDATE switch_decisions SET status = ?, finished_at = ?, "
                "probe_detail = ? WHERE id = ?",
                (EXPIRED, now, probe_detail, decision_id),
            )
            await _conn.commit()
            out = dict(row)
            out.update(status=EXPIRED, finished_at=now, probe_detail=probe_detail)
            out["outcome"] = "expired"
            return out
        target = row["target_node"]
        await _conn.execute(
            "UPDATE route SET active = ?, updated_at = ? WHERE id = 1",
            (target, now),
        )
        await _conn.execute(
            "UPDATE switch_decisions SET status = ?, finished_at = ?, "
            "probe_detail = ?, route_after = ? WHERE id = ?",
            (APPLIED, now, probe_detail, target, decision_id),
        )
        await _conn.commit()
        out = dict(row)
        out.update(status=APPLIED, finished_at=now, probe_detail=probe_detail,
                   route_after=target, outcome="applied")
        return out


async def finish_decision(decision_id: int, status: str, probe_detail: str,
                          route_after: str | None = None) -> dict[str, Any]:
    """落 BLOCKED / EXPIRED 等非生效终态。绝不修改 route 表。"""
    async with _write_lock:
        await _conn.execute(
            "UPDATE switch_decisions SET status = ?, finished_at = ?, "
            "probe_detail = ?, route_after = COALESCE(?, route_after) WHERE id = ?",
            (status, time.time(), probe_detail, route_after, decision_id),
        )
        await _conn.commit()
        row = await get_decision(decision_id)
        return row


async def list_decisions(limit: int = 20) -> list[dict[str, Any]]:
    cur = await _conn.execute(
        "SELECT * FROM switch_decisions ORDER BY id DESC LIMIT ?", (limit,)
    )
    rows = await cur.fetchall()
    return [dict(r) for r in rows]


async def list_nodes() -> list[dict[str, Any]]:
    cur = await _conn.execute("SELECT name, base_url FROM nodes ORDER BY name")
    rows = await cur.fetchall()
    return [dict(r) for r in rows]


async def node_url(name: str) -> str | None:
    cur = await _conn.execute("SELECT base_url FROM nodes WHERE name = ?", (name,))
    row = await cur.fetchone()
    return row["base_url"] if row else None


async def insert_write(
    write_id: str, target_node: str, payload: str, delay_hint: float
) -> None:
    async with _write_lock:
        await _conn.execute(
            "INSERT INTO writes (id, target_node, payload, delay_hint, status, "
            "status_detail, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            (
                write_id,
                target_node,
                payload,
                delay_hint,
                PENDING,
                "delivered, awaiting ack",
                time.time(),
                time.time(),
            ),
        )
        await _conn.commit()


async def update_write_status(
    write_id: str, status: str, detail: str, acked: bool = False
) -> None:
    async with _write_lock:
        acked_at = time.time() if acked else None
        if acked:
            await _conn.execute(
                "UPDATE writes SET status = ?, status_detail = ?, updated_at = ?, "
                "acked_at = ? WHERE id = ?",
                (status, detail, time.time(), acked_at, write_id),
            )
        else:
            await _conn.execute(
                "UPDATE writes SET status = ?, status_detail = ?, updated_at = ? "
                "WHERE id = ?",
                (status, detail, time.time(), write_id),
            )
        await _conn.commit()


async def get_write(write_id: str) -> dict[str, Any] | None:
    cur = await _conn.execute("SELECT * FROM writes WHERE id = ?", (write_id,))
    row = await cur.fetchone()
    return dict(row) if row else None


async def list_writes() -> list[dict[str, Any]]:
    cur = await _conn.execute("SELECT * FROM writes ORDER BY created_at DESC LIMIT 200")
    rows = await cur.fetchall()
    return [dict(r) for r in rows]


async def add_event(kind: str, message: str) -> None:
    async with _write_lock:
        await _conn.execute(
            "INSERT INTO events (ts, kind, message) VALUES (?, ?, ?)",
            (time.time(), kind, message),
        )
        await _conn.commit()


async def list_events(limit: int = 30) -> list[dict[str, Any]]:
    cur = await _conn.execute(
        "SELECT ts, kind, message FROM events ORDER BY id DESC LIMIT ?", (limit,)
    )
    rows = await cur.fetchall()
    return [dict(r) for r in rows]
