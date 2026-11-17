#!/usr/bin/env python3
"""端到端自测（仅依赖标准库）：用临时目录拉起两个后端 + 一个代理并逐项核验。

覆盖：
  1. 普通写入落现役节点，备用节点无该写入（无重复投递）；
  2. 慢回执写入在途时切流：切流立即生效，新请求走新节点，
     在途写入仍由旧节点回执，且只存在于旧节点；
  3. 目标节点健康故障时切流被拦截（409 BLOCKED），旧路由保持，决定号单调递增；
  4. 连续两次切流都不打断各自的在途写入（再次切流安全）；
  5. 回执超时：返回 504 + TIMEOUT_UNCERTAIN，不自动补投；
     事后向"原送达节点"查询可确认其实已落库并回执；
  6. 全量核对：两侧后端写入 ID 集合不相交，每条写入恰好出现一次；
  7. 并发切流围栏：探测期间写入按当时路由投递、noop/后发起决定顶掉在途探测、
     过期决定返回 409 EXPIRED 且绝不写路由、探测失败不改现役节点、
     在途写入在交错切流下仍由原节点回执。

用法:
  python3 -I scripts/selftest.py [--python /path/to/venv/python]
"""
from __future__ import annotations

import argparse
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
PASS, FAIL = 0, 0
RESULTS: list[tuple[bool, str]] = []


def check(cond: bool, name: str, detail: str = "") -> None:
    global PASS, FAIL
    if cond:
        PASS += 1
        RESULTS.append((True, f"PASS  {name}" + (f"  ({detail})" if detail else "")))
        print(f"  \033[32mPASS\033[0m  {name} {detail}")
    else:
        FAIL += 1
        RESULTS.append((False, f"FAIL  {name}  {detail}"))
        print(f"  \033[31mFAIL\033[0m  {name} {detail}")


def http(method: str, url: str, body: dict | None = None, timeout: float = 30):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(url, data=data, method=method,
                                 headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, json.loads(resp.read().decode())
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read().decode())


def wait_ready(url: str, timeout: float = 20) -> bool:
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            with urllib.request.urlopen(url, timeout=2) as resp:
                if resp.status == 200:
                    return True
        except Exception:
            time.sleep(0.3)
    return False


def wait_status(proxy: str, write_id: str, expect: str, timeout: float = 15) -> dict:
    deadline = time.time() + timeout
    while time.time() < deadline:
        _, s = http("GET", f"{proxy}/api/status")
        for w in s["writes"]:
            if w["id"] == write_id:
                if w["status"] == expect:
                    return w
        time.sleep(0.15)
    raise AssertionError(f"write {write_id} never reached status {expect}")


class SlowPost(threading.Thread):
    def __init__(self, proxy: str, delay: float, payload: str):
        super().__init__(daemon=True)
        self.proxy, self.delay, self.payload = proxy, delay, payload
        self.result: tuple[int, dict] | None = None
        self.write_id: str | None = None

    def run(self):
        self.result = http("POST", f"{self.proxy}/api/writes?delay={self.delay}",
                           {"payload": self.payload}, timeout=30)
        if self.result:
            self.write_id = self.result[1].get("id")


class ConcurrentSwitch(threading.Thread):
    """在独立线程里发起一次切流，用于制造交错的并发决定。"""

    def __init__(self, proxy: str, target: str, start_at: float | None = None):
        super().__init__(daemon=True)
        self.proxy, self.target, self.start_at = proxy, target, start_at
        self.result: tuple[int, dict] | None = None

    def run(self):
        if self.start_at is not None:
            delay = self.start_at - time.time()
            if delay > 0:
                time.sleep(delay)
        self.result = http("POST", f"{self.proxy}/api/switch",
                           {"target": self.target}, timeout=30)


def wait_probing(proxy: str, target: str, timeout: float = 9.0) -> dict:
    """轮询直到出现一条指向 target 的 PROBING 决定（探测确实已开始、路由尚未改）。"""
    deadline = time.time() + timeout
    last: dict = {}
    while time.time() < deadline:
        _, st = http("GET", f"{proxy}/api/status")
        last = st
        for d in st["decisions"]:
            if d["status"] == "PROBING" and d["target_node"] == target:
                return st
        time.sleep(0.08)
    raise AssertionError(
        f"no PROBING decision toward {target} observed in {timeout}s; "
        f"recent decisions={[(d['id'], d['status'], d['target_node']) for d in last.get('decisions', [])[:5]]}"
    )


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--python", default=sys.executable)
    args = ap.parse_args()

    work = Path(tempfile.mkdtemp(prefix="cutover-selftest-"))
    logs = work / "logs"
    logs.mkdir()
    procs: list[subprocess.Popen] = []
    ports = {"proxy": 18000, "A": 18001, "B": 18002}
    proxy = f"http://127.0.0.1:{ports['proxy']}"

    def spawn(kind: str, app_dir: Path, env: dict, port: int) -> None:
        log = open(logs / f"{kind}.log", "wb")
        p = subprocess.Popen(
            [args.python, "-I", "-m", "uvicorn", "app.main:app",
             "--host", "127.0.0.1", "--port", str(port), "--app-dir", str(app_dir)],
            env={**os.environ, **env}, stdout=log, stderr=subprocess.STDOUT,
        )
        procs.append(p)

    try:
        print("== 启动两个后端 + 代理（读回执超时 2s，便于演练超时场景） ==")
        spawn("backend-a", ROOT / "backend",
              {"NODE_NAME": "A", "BACKEND_DB": str(work / "a.db")}, ports["A"])
        spawn("backend-b", ROOT / "backend",
              {"NODE_NAME": "B", "BACKEND_DB": str(work / "b.db")}, ports["B"])
        ok_a = wait_ready(f"http://127.0.0.1:{ports['A']}/healthz")
        ok_b = wait_ready(f"http://127.0.0.1:{ports['B']}/healthz")
        check(ok_a and ok_b, "两个后端启动并健康", f"A={ok_a} B={ok_b}")

        spawn("proxy", ROOT / "proxy", {
            "NODE_A_NAME": "A", "NODE_B_NAME": "B",
            "BACKEND_A_URL": f"http://127.0.0.1:{ports['A']}",
            "BACKEND_B_URL": f"http://127.0.0.1:{ports['B']}",
            "PROXY_DB": str(work / "proxy.db"),
            "WRITER_READ_TIMEOUT": "2", "CONNECT_TIMEOUT": "2", "PROBE_TIMEOUT": "8",
        }, ports["proxy"])
        check(wait_ready(proxy + "/"), "代理启动并提供控制台页面")

        _, st = http("GET", f"{proxy}/api/status")
        check(st["active"] == "A", "初始现役节点为 A", f"active={st['active']}")

        print("\n== 场景 1：普通写入只落现役节点 A ==")
        code, w0 = http("POST", f"{proxy}/api/writes?delay=0", {"payload": "base-write"})
        check(code == 201 and w0["status"] == "ACKED", "普通写入成功回执",
              f"id={w0.get('id','')[:8]} node={w0.get('node')}")
        _, rec_a = http("GET", f"{proxy}/api/nodes/A/records")
        _, rec_b = http("GET", f"{proxy}/api/nodes/B/records")
        check(any(r["id"] == w0["id"] for r in rec_a["records"]), "写入存在于 A 的 SQLite")
        check(not any(r["id"] == w0["id"] for r in rec_b["records"]), "B 上没有该写入（未重复投递）")

        print("\n== 场景 2：慢回执在途切流 A -> B，不中断、不重复 ==")
        slow1 = SlowPost(proxy, 1.2, "slow-during-cutover-1")
        slow1.start()
        # 等代理把 PENDING 行落库（请求已送达 A、回执未归）
        deadline = time.time() + 5
        pending_id = None
        while time.time() < deadline:
            _, s = http("GET", f"{proxy}/api/status")
            for row in s["writes"]:
                if row["status"] == "PENDING":
                    pending_id = row["id"]
                    inflight = s["drainage"]["A"]["inflight_now"]
                    check(inflight >= 1, "切流前 A 显示在途写入", f"inflight_now={inflight}")
                    break
            if pending_id:
                break
            time.sleep(0.1)
        check(bool(pending_id), "慢写入已进入 PENDING（已送达、待回执）")

        code, sw = http("POST", f"{proxy}/api/switch", {"target": "B"})
        check(code == 200 and sw["ok"] and sw["active"] == "B", "在途切流 A -> B 成功")
        _, s2 = http("GET", f"{proxy}/api/status")
        check(s2["drainage"]["A"]["draining"] is True, "旧节点 A 进入排空调（DRAINING）")

        slow1.join(timeout=10)
        check(not slow1.is_alive() and slow1.result and slow1.result[0] == 201,
              "在途写入未被切流打断，仍正常拿到回执")
        check(slow1.write_id == pending_id and slow1.result[1]["node"] == "A",
              "回执仍来自原送达节点 A", f"node={slow1.result[1].get('node') if slow1.result else '?'}")
        row = wait_status(proxy, pending_id, "ACKED")
        check(row["target_node"] == "A", "代理记录中该写入始终绑定 A")

        code, w_new = http("POST", f"{proxy}/api/writes?delay=0", {"payload": "after-switch"})
        check(code == 201 and w_new["node"] == "B", "切流后新请求立即走新节点 B",
              f"node={w_new.get('node')}")
        _, rec_a = http("GET", f"{proxy}/api/nodes/A/records")
        _, rec_b = http("GET", f"{proxy}/api/nodes/B/records")
        ids_a, ids_b = {r["id"] for r in rec_a["records"]}, {r["id"] for r in rec_b["records"]}
        check(pending_id in ids_a and pending_id not in ids_b, "慢写入只在 A，未被投到 B")
        check(w_new["id"] in ids_b and w_new["id"] not in ids_a, "新写入只在 B")

        print("\n== 场景 3：目标节点探测失败 -> 保持旧路由 ==")
        http("POST", f"{proxy}/api/nodes/A/fault", {"on": True})
        code, blocked = http("POST", f"{proxy}/api/switch", {"target": "A"})
        check(code == 409 and blocked.get("blocked") and blocked.get("active") == "B",
              "A 故障时切向 A 被 409 拦截，现役仍为 B", blocked.get("reason", "")[:90])
        check(blocked.get("expired") is False and blocked.get("decision_id") is not None,
              "拦截响应明确区分 blocked 与 expired，并带决定号",
              f"decision_id={blocked.get('decision_id')}")
        _, sd = http("GET", f"{proxy}/api/status")
        blk_decision = next(d for d in sd["decisions"] if d["id"] == blocked["decision_id"])
        check(blk_decision["status"] == "BLOCKED" and blk_decision["route_after"] is None,
              "失败决定落库为 BLOCKED 且 route_after 为空（未改路由）")
        http("POST", f"{proxy}/api/nodes/A/fault", {"on": False})
        code, sw2 = http("POST", f"{proxy}/api/switch", {"target": "A"})
        check(code == 200 and sw2["active"] == "A", "故障解除后切流成功，现役回到 A")
        check(sw2["decision_id"] > blocked["decision_id"],
              "新决定号严格大于被拦截决定（围栏令牌单调递增）")

        print("\n== 场景 7：并发切流——较晚有效决定保留，过期探测不得覆盖 ==")

        print("  -- 7.1 探测期间到达的写入按当时现役路由投递一次 --")
        # 先确保现役为 A；让 B 的健康探测慢下来，但 B 本身健康、可正常收写入。
        http("POST", f"{proxy}/api/nodes/B/probe-delay", {"seconds": 6})
        if http("GET", f"{proxy}/api/status")[1]["active"] != "A":
            http("POST", f"{proxy}/api/switch", {"target": "A"})
        sw_thread = ConcurrentSwitch(proxy, "B")
        sw_thread.start()
        # 等 B 的探测真正开始（决定已登记、状态 PROBING），此时路由仍是 A。
        st = wait_probing(proxy, "B")
        check(st["active"] == "A",
              "探测进行中：决定已登记为 PROBING，现役路由仍为 A")
        code, w_during = http("POST", f"{proxy}/api/writes?delay=0",
                              {"payload": "write-during-probe"})
        check(code == 201 and w_during["node"] == "A",
              "探测期间写入按当时现役路由投递给 A（不被未完成的切流影响）",
              f"node={w_during.get('node')}")
        sw_thread.join(timeout=15)
        check(not sw_thread.is_alive() and sw_thread.result
              and sw_thread.result[0] == 200
              and sw_thread.result[1]["active"] == "B",
              "探测结束后切流 A -> B 正常生效")
        _, rec_a = http("GET", f"{proxy}/api/nodes/A/records")
        _, rec_b = http("GET", f"{proxy}/api/nodes/B/records")
        check(any(r["id"] == w_during["id"] for r in rec_a["records"])
              and not any(r["id"] == w_during["id"] for r in rec_b["records"]),
              "探测期间的写入只在 A，恰好投递一次")
        http("POST", f"{proxy}/api/nodes/B/probe-delay", {"seconds": 0})

        print("  -- 7.2 旧窗口 noop 决定顶掉在途探测（题目原始缺陷复现） --")
        # 现役 B。旧窗口仍显示 B 为现役，点"切回 A"；新窗口发起 A -> B。
        http("POST", f"{proxy}/api/nodes/A/probe-delay", {"seconds": 6})
        t_ab = ConcurrentSwitch(proxy, "A")          # 窗口1：B -> A，A 的探测要 6s
        t_ab.start()
        wait_probing(proxy, "A")
        # 窗口2（旧视图，B 还是现役）点"切回/留在 B" -> noop，决定号更大。
        code, noop = http("POST", f"{proxy}/api/switch", {"target": "B"})
        check(code == 200 and noop.get("noop") and noop["active"] == "B",
              "旧窗口请求得到明确 noop 响应，且记录为最新有效决定",
              f"decision_id={noop.get('decision_id')}")
        t_ab.join(timeout=15)
        check(not t_ab.is_alive() and t_ab.result is not None, "窗口1 的探测最终返回")
        c1, r1 = t_ab.result
        check(c1 == 409 and r1.get("expired") is True and r1.get("blocked") is False
              and r1["active"] == "B" and r1["latest_decision_id"] == noop["decision_id"],
              "窗口1 收到 409 明确提示：请求已过期，现役仍为 B",
              r1.get("message", "")[:60])
        _, st = http("GET", f"{proxy}/api/status")
        check(st["active"] == "B", "关键：旧探测没有把路由改成 A，较晚的有效决定保留")
        old_decision = next(d for d in st["decisions"] if d["target_node"] == "A"
                            and d["status"] == "EXPIRED")
        check(old_decision["route_after"] is None,
              "过期决定 route_after 为空：确认它从未写过路由表")
        http("POST", f"{proxy}/api/nodes/A/probe-delay", {"seconds": 0})

        print("  -- 7.3 两个反向真实切流交错：后发起者胜，先发起者过期 --")
        # 现役 B。B -> A 先发起（探测慢），A -> B 后发起（探测快）。
        http("POST", f"{proxy}/api/nodes/A/probe-delay", {"seconds": 6})
        t_ba = ConcurrentSwitch(proxy, "A")
        t_ba.start()
        wait_probing(proxy, "A")
        code, later = http("POST", f"{proxy}/api/switch", {"target": "B"})  # 后发起
        check(code == 200 and later["active"] == "B" and later.get("noop") is True,
              "后发起的 A -> B（目标已是现役，noop 确认）立即成立并成为最新决定",
              f"decision_id={later.get('decision_id')}")
        t_ba.join(timeout=15)
        c_ba, r_ba = t_ba.result
        check(c_ba == 409 and r_ba.get("expired") is True,
              "先发起的 B -> A 探测回来时已过期，返回 409 过期提示")
        _, st = http("GET", f"{proxy}/api/status")
        check(st["active"] == "B", "交错结束后实际路由由较晚决定决定（仍为 B）")
        # 决定表中同方向最早的那条必须是 EXPIRED 且无 route_after
        expired_rows = [d for d in st["decisions"]
                        if d["target_node"] == "A" and d["status"] == "EXPIRED"]
        check(expired_rows and all(d["route_after"] is None for d in expired_rows),
              f"共有 {len(expired_rows)} 条过期决定，均未改动路由")
        http("POST", f"{proxy}/api/nodes/A/probe-delay", {"seconds": 0})

        print("  -- 7.4 慢写入在途 + 交错切流：回执仍取原节点，路由只被新决定改一次 --")
        # 现役 B，向 B 投一个慢写入（1.2s < 2s 读超时，确保能正常拿到回执）；
        # 随后发起一个会过期的切流，再发起有效切流到 A。
        slow74 = SlowPost(proxy, 1.2, "inflight-under-racing-switches")
        slow74.start()
        time.sleep(0.4)  # 确保已送达 B、PENDING 在途
        http("POST", f"{proxy}/api/nodes/A/probe-delay", {"seconds": 5})
        t_exp = ConcurrentSwitch(proxy, "A")       # 先发起，将被顶过期
        t_exp.start()
        wait_probing(proxy, "A")
        # 后发起一个留在 B 的 noop 决定，顶掉前者
        _, noop74 = http("POST", f"{proxy}/api/switch", {"target": "B"})
        check(noop74.get("noop") is True, "在途期间后发起的 noop 决定成为最新决定")
        t_exp.join(timeout=12)
        check(t_exp.result and t_exp.result[0] == 409
              and t_exp.result[1].get("expired") is True,
              "在途写入期间：先发起的切流过期，409 明确提示")
        # 再做一次真实有效的 B -> A（延迟已可解除）
        http("POST", f"{proxy}/api/nodes/A/probe-delay", {"seconds": 0})
        code, sw74 = http("POST", f"{proxy}/api/switch", {"target": "A"})
        check(code == 200 and sw74["active"] == "A", "随后有效切流 B -> A 生效")
        slow74.join(timeout=10)
        check(slow74.result and slow74.result[0] == 201
              and slow74.result[1]["node"] == "B",
              "在途慢写入未被任何切流打断，回执仍来自原送达节点 B")
        _, st = http("GET", f"{proxy}/api/status")
        check(st["active"] == "A", "最终实际路由为 A（只被有效决定改过）")
        row74 = next(w for w in st["writes"] if w["id"] == slow74.write_id)
        check(row74["target_node"] == "B" and row74["status"] == "ACKED",
              "代理记录中该写入始终绑定 B 且已回执")
        _, rec_b = http("GET", f"{proxy}/api/nodes/B/records")
        check(any(r["id"] == slow74.write_id for r in rec_b["records"]),
              "在途写入只落 B，未因交错切流重复投递")

        print("\n== 场景 4：连续再次切流，各自在途写入都绑定原节点 ==")
        t1 = SlowPost(proxy, 1.2, "roundtrip-a")
        t1.start()
        time.sleep(0.35)
        code, _ = http("POST", f"{proxy}/api/switch", {"target": "B"})
        check(code == 200, "第二次切流 A -> B 成功且不打断在途写入")
        t1.join(timeout=10)
        check(t1.result and t1.result[1]["node"] == "A", "切走前送达 A 的写入仍由 A 回执")

        t2 = SlowPost(proxy, 1.2, "roundtrip-b")
        t2.start()
        time.sleep(0.35)
        code, _ = http("POST", f"{proxy}/api/switch", {"target": "A"})
        check(code == 200, "第三次切流 B -> A 成功")
        t2.join(timeout=10)
        check(t2.result and t2.result[1]["node"] == "B",
              "切走前送达 B 的写入仍由 B 回执（再次切流不打断它）")

        print("\n== 场景 5：回执超时 -> 结果不确定，不补投，可事后向原节点核实 ==")
        active_before = http("GET", f"{proxy}/api/status")[1]["active"]
        t0 = time.time()
        code, tout = http("POST", f"{proxy}/api/writes?delay=5",
                          {"payload": "timeout-case"}, timeout=15)
        elapsed = time.time() - t0
        check(code == 504 and tout.get("uncertain") and
              tout["status"] == "TIMEOUT_UNCERTAIN",
              f"读超时返回 504 + TIMEOUT_UNCERTAIN（{elapsed:.1f}s 触发）")
        timeout_id = tout["id"]
        timeout_node = tout["node"]
        _, s3 = http("GET", f"{proxy}/api/status")
        row = next(w for w in s3["writes"] if w["id"] == timeout_id)
        check(row["status"] == "TIMEOUT_UNCERTAIN", "超时状态已落库，页面可见结果不确定")
        _, rec_other = http("GET", f"{proxy}/api/nodes/"
                            f"{'B' if timeout_node == 'A' else 'A'}/records")
        check(not any(r["id"] == timeout_id for r in rec_other["records"]),
              "超时后代理没有向另一节点补投")

        print("   等待后端慢回执结束后，向原送达节点查询核实……")
        time.sleep(4.2)
        code, ref = http("GET", f"{proxy}/api/writes/{timeout_id}/refresh")
        check(code == 200 and ref["write"]["status"] == "ACKED"
              and ref["write"]["target_node"] == timeout_node,
              "向原节点查询后确认：写入其实已落库并回执，状态就地更正，未换节点")

        print("\n== 场景 6：全量核对，两侧后端写入不相交、每条恰好一次 ==")
        _, rec_a = http("GET", f"{proxy}/api/nodes/A/records")
        _, rec_b = http("GET", f"{proxy}/api/nodes/B/records")
        ids_a, ids_b = {r["id"] for r in rec_a["records"]}, {r["id"] for r in rec_b["records"]}
        check(ids_a.isdisjoint(ids_b), "A/B 后端写入 ID 集合不相交（无任何重复投递）")
        _, s_all = http("GET", f"{proxy}/api/status")
        proxy_ids = {w["id"] for w in s_all["writes"]}
        check(proxy_ids == ids_a | ids_b,
              f"代理侧 {len(proxy_ids)} 条写入与后端记录一一对应",
              f"A={len(ids_a)} B={len(ids_b)}")

        # 直接打开后端 SQLite 核对持久化（后端各自保存写入的硬性要求）
        for node, db_path in (("A", work / "a.db"), ("B", work / "b.db")):
            con = sqlite3.connect(db_path)
            n = con.execute("SELECT COUNT(*) FROM writes").fetchone()[0]
            con.close()
            check(n == len(ids_a if node == "A" else ids_b),
                  f"后端 {node} 的 SQLite 持久化写入数 = {n}")

    finally:
        print("\n== 清理进程 ==")
        for p in procs:
            p.terminate()
        for p in procs:
            try:
                p.wait(timeout=8)
            except subprocess.TimeoutExpired:
                p.kill()
        if FAIL:
            print(f"\n日志保留在: {logs}")
        else:
            shutil.rmtree(work, ignore_errors=True)

    print(f"\n================ 自测结果: {PASS} 通过 / {FAIL} 失败 ================")
    return 1 if FAIL else 0


if __name__ == "__main__":
    sys.exit(main())
