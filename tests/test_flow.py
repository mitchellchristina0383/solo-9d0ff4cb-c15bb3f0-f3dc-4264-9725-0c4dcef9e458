#!/usr/bin/env python3
"""端到端实测脚本（对运行中的服务执行）：

场景A 同包并发调阅：合用一次恢复、共用热副本下载、归还未清前副本保留
场景B 恢复失败：清残件与占用、等该副本的单报错、其他已可下载的单照常用、修复后可再调阅
场景C 热卷限额：限额内直接恢复、腾不出空间拒绝、回收闲置后放行、有未归还单的副本保留
场景D 暂停/继续恢复：暂停期间进度停滞、恢复中的副本计入热卷占用、继续后完成
场景E 磁盘读写卡顿监控：
  E1 挂起下一次冷读/热写 → 卡住 → 手动放行，记录含包号/类型/耗时/等待单/结果；
     同一次读写只记一条；卡顿中同包照常接单，期间加入的单进记录、结束后才来的单不补；
  E2 暂停、分块间延时、校验不计入读写耗时（阈值调高后正常恢复零记录）；
  E3 只保留最近 20 条卡顿记录；
  E4 放行并模拟报错 → 记录标 ERROR，等该副本的单失败、占用释放；
  E5 关页不影响记录（服务端内存），重新回查仍在；阈值可运行时调整；挂起冲突 409。

用法：BASE_URL=http://localhost:8080 python3 tests/test_flow.py
"""
import hashlib
import os
import sys
import time

import requests

BASE = os.environ.get("BASE_URL", "http://localhost:8080")
MIB = 1024 * 1024
PKG = {
    "VIB-2026-0001": 8 * MIB,
    "VIB-2026-0002": 16 * MIB,
    "VIB-2026-0003": 24 * MIB,
    "VIB-2026-0004": 32 * MIB,
    "VIB-2026-0005": 40 * MIB,
}

failures = []


def check(name, cond, detail=""):
    print(f"[{'PASS' if cond else 'FAIL'}] {name}" + (f" — {detail}" if detail else ""))
    if not cond:
        failures.append(name)


def status():
    return requests.get(f"{BASE}/api/status", timeout=10).json()


def reset():
    requests.post(f"{BASE}/api/reset", timeout=30).raise_for_status()


def create_order(pid, expect=201):
    r = requests.post(f"{BASE}/api/orders", json={"package_id": pid}, timeout=10)
    if expect is not None:
        assert r.status_code == expect, f"申请 {pid}: {r.status_code} {r.text}"
    return r


def wait_order(oid, want, timeout=90):
    deadline = time.time() + timeout
    while time.time() < deadline:
        for o in status()["orders"]:
            if o["id"] == oid and o["state"] == want:
                return o
        time.sleep(0.3)
    raise TimeoutError(f"调阅单 {oid} 未在 {timeout}s 内变为 {want}")


def wait_copy_ready(pid, timeout=120):
    deadline = time.time() + timeout
    while time.time() < deadline:
        for c in status()["copies"]:
            if c["package_id"] == pid and c["state"] == "READY":
                return c
        time.sleep(0.3)
    raise TimeoutError(f"{pid} 的热副本未在 {timeout}s 内就绪")


def download(oid):
    r = requests.get(f"{BASE}/orders/{oid}/download", timeout=60)
    r.raise_for_status()
    return hashlib.sha256(r.content).hexdigest()


def pkg_sha(pid):
    for p in status()["packages"]:
        if p["id"] == pid:
            return p["sha256"]
    raise KeyError(pid)


def used():
    return status()["used_bytes"]


def scenario_concurrent():
    print("\n== 场景A：同包并发调阅 ==")
    reset()
    pid = "VIB-2026-0002"  # 16 MiB
    o1 = create_order(pid).json()
    o2 = create_order(pid).json()  # 恢复进行中再次申请
    check("两张调阅单均受理", True, f"{o1['id']}, {o2['id']}")
    check("并发调阅合用同一副本", o1["copy_id"] == o2["copy_id"],
          f"{o1['copy_id']} vs {o2['copy_id']}")
    n = len([c for c in status()["copies"] if c["package_id"] == pid])
    check("同包只发起一次恢复", n == 1, f"副本数={n}")
    wait_copy_ready(pid)
    wait_order(o1["id"], "READY")
    wait_order(o2["id"], "READY")
    check("两单均转为可下载", True)
    check("热卷只计一份占用", used() == PKG[pid], f"used={used()}")
    same = download(o1["id"]) == pkg_sha(pid) == download(o2["id"])
    check("两单共用热副本下载且 SHA-256 与清单一致", same)
    requests.post(f"{BASE}/api/orders/{o2['id']}/return", timeout=10).raise_for_status()
    cs = [c for c in status()["copies"] if c["package_id"] == pid]
    check("归还一单后副本仍保留（另一单未归还）",
          len(cs) == 1 and cs[0]["active_orders"] == 1)
    return o1["id"]  # 保持未归还，供场景B/C 验证


def scenario_failure(keep_oid):
    print("\n== 场景B：恢复失败 ==")
    pid = "VIB-2026-0001"  # 8 MiB
    before = used()
    r = requests.post(f"{BASE}/api/packages/{pid}/corrupt", timeout=10)
    check("模拟冷包损坏", r.json().get("corrupted") is True)
    o = wait_order(create_order(pid).json()["id"], "FAILED")
    check("等这份副本的调阅单报错", "校验失败" in o["error"], o["error"])
    time.sleep(0.5)
    check("残件与本次占用已清理", used() == before, f"used={used()}，失败前={before}")
    check("该包无残留热副本", all(c["package_id"] != pid for c in status()["copies"]))
    check("其他已可下载的单照常用", download(keep_oid) == pkg_sha("VIB-2026-0002"))
    requests.post(f"{BASE}/api/packages/{pid}/corrupt", timeout=10)  # 恢复完好
    o2 = wait_order(create_order(pid).json()["id"], "READY")
    check("冷包恢复完好后可重新调阅并下载", download(o2["id"]) == pkg_sha(pid))
    return o2["id"]  # 保持未归还，供场景C 验证


def scenario_quota(keep_oid_a, keep_oid_b):
    print("\n== 场景C：热卷限额、闲置回收与拒绝 ==")
    check("场景A/B 遗留占用累计正确", used() == 24 * MIB, f"used={used()}")
    o5 = create_order("VIB-2026-0004").json()  # 32 MiB → 56 MiB
    wait_order(o5["id"], "READY")
    check("限额内可直接恢复", used() == 56 * MIB, f"used={used()}")
    r = create_order("VIB-2026-0003", expect=None)  # 56+24=80 > 64，且均有未归还单
    check("腾不出空间时拒绝申请", r.status_code == 409, f"{r.status_code} {r.json().get('error', '')[:40]}…")
    requests.post(f"{BASE}/api/orders/{keep_oid_b}/return", timeout=10)  # 释放 8 MiB 为闲置
    r = create_order("VIB-2026-0003", expect=None)  # 回收 8 后 48+24=72 > 64，仍拒绝
    check("只回收 8MiB 闲置仍不够则继续拒绝", r.status_code == 409)
    requests.post(f"{BASE}/api/orders/{o5['id']}/return", timeout=10)  # 再释放 32 MiB 为闲置
    o6 = create_order("VIB-2026-0003").json()       # 回收 8+32 后 16+24=40 ≤ 64
    wait_order(o6["id"], "READY")
    st = status()
    check("自动回收闲置副本后恢复成功", st["used_bytes"] == 40 * MIB,
          f"used={st['used_bytes']}")
    have = {c["package_id"] for c in st["copies"]}
    check("闲置副本（8MiB/32MiB）已被回收",
          "VIB-2026-0001" not in have and "VIB-2026-0004" not in have)
    check("有未归还调阅单的副本被保留", "VIB-2026-0002" in have)
    check("被保留副本上的调阅单仍可下载", download(keep_oid_a) == pkg_sha("VIB-2026-0002"))


def scenario_pause():
    print("\n== 场景D：暂停/继续恢复 ==")
    reset()
    pid = "VIB-2026-0005"  # 40 MiB
    o = create_order(pid).json()
    copy = None
    deadline = time.time() + 30
    while time.time() < deadline:  # 等恢复启动
        cs = [c for c in status()["copies"] if c["package_id"] == pid]
        if cs and cs[0]["state"] == "RESTORING":
            copy = cs[0]
            break
        time.sleep(0.1)
    check("恢复任务已启动", copy is not None)
    r = requests.post(f"{BASE}/api/copies/{copy['id']}/pause", timeout=10).json()
    check("暂停恢复", r.get("paused") is True)
    p1 = [c for c in status()["copies"] if c["id"] == copy["id"]][0]["progress_bytes"]
    time.sleep(2.0)
    c2 = [c for c in status()["copies"] if c["id"] == copy["id"]][0]
    check("暂停期间进度停滞", c2["progress_bytes"] == p1,
          f"{p1} -> {c2['progress_bytes']}")
    check("恢复中的副本计入热卷占用",
          used() == PKG[pid] and c2["progress_bytes"] < PKG[pid],
          f"used={used()}，进度={c2['progress_bytes']}")
    r = requests.post(f"{BASE}/api/copies/{copy['id']}/pause", timeout=10).json()
    check("继续恢复", r.get("paused") is False)
    wait_order(o["id"], "READY", timeout=180)
    check("继续后恢复完成且下载校验一致", download(o["id"]) == pkg_sha(pid))


def wait_ready():
    deadline = time.time() + 60
    while time.time() < deadline:
        try:
            if status()["packages"]:
                return
        except Exception:
            pass
        time.sleep(1)
    raise SystemExit("服务未就绪")


# ---------------- 场景E：磁盘读写卡顿监控 ----------------

def slow_io():
    return requests.get(f"{BASE}/api/slow-io", timeout=10).json()


def set_threshold(sec):
    r = requests.post(f"{BASE}/api/slow-io/threshold",
                      json={"threshold_sec": sec}, timeout=10)
    r.raise_for_status()
    return r.json()["threshold_sec"]


def schedule_block(kind, expect=201):
    r = requests.post(f"{BASE}/api/io-blocks", json={"kind": kind}, timeout=10)
    if expect is not None:
        assert r.status_code == expect, f"挂起 {kind}: {r.status_code} {r.text}"
    return r


def release_block(fail=False, expect=200):
    r = requests.post(f"{BASE}/api/io-blocks/release",
                      json={"fail": fail}, timeout=10)
    if expect is not None:
        assert r.status_code == expect, f"放行: {r.status_code} {r.text}"
    return r


def wait_active_io(kind, timeout=20):
    """等某次指定类型的读写进入卡顿。"""
    deadline = time.time() + timeout
    while time.time() < deadline:
        a = slow_io()["active_io"]
        if a and a["kind"] == kind:
            return a
        time.sleep(0.1)
    raise TimeoutError(f"{kind} 未在 {timeout}s 内进入卡顿")


def wait_no_active_io(timeout=30):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if slow_io()["active_io"] is None:
            return
        time.sleep(0.2)
    raise TimeoutError("卡顿中的读写迟迟未结束")


def find_copy(pid):
    cs = [c for c in status()["copies"] if c["package_id"] == pid]
    return cs[0] if cs else None


def scenario_slow_io_core():
    print("\n== 场景E1：冷读卡顿、卡顿中加单、同一次读写只记一条 ==")
    reset()
    set_threshold(0.3)
    pid = "VIB-2026-0001"  # 8 MiB = 8 块
    schedule_block("COLD_READ")
    o1 = create_order(pid).json()
    active = wait_active_io("COLD_READ")
    check("冷盘读按挂起进入卡顿", active["kind"] == "COLD_READ"
          and active["package_id"] == pid, str(active.get("seq")))
    seq = active["seq"]
    # 卡顿中同包照常接单
    o2 = create_order(pid).json()
    check("卡顿中同包照常接单且合用同一副本",
          o2["state"] == "RESTORING" and o2["copy_id"] == o1["copy_id"])
    time.sleep(0.4)
    active = slow_io()["active_io"]
    check("活动视图实时列出期间等待这份恢复的调阅单（含卡顿中新挂的单）",
          set(active["order_ids"]) == {o1["id"], o2["id"]}, str(active["order_ids"]))
    release_block()
    wait_no_active_io()
    wait_order(o1["id"], "READY")
    wait_order(o2["id"], "READY")
    recs = slow_io()["records"]
    mine = [r for r in recs if r["seq"] == seq]
    check("同一次读写只记一条", len(mine) == 1, f"命中记录数={len(mine)}")
    r = mine[0]
    check("记录标明冷盘读/包号/正常返回",
          r["kind"] == "COLD_READ" and r["package_id"] == pid
          and r["result"] == "OK", str((r["kind"], r["result"])))
    check("记录耗时达到告警阈值且为正数",
          r["elapsed_sec"] >= 0.3, f"elapsed={r['elapsed_sec']}")
    check("记录列出期间曾等这份恢复的两张调阅单",
          set(r["order_ids"]) == {o1["id"], o2["id"]}, str(r["order_ids"]))
    check("卡顿结束后本次恢复不再产生额外冷读记录（只一条 COLD_READ）",
          all(x["seq"] == seq or x["kind"] != "COLD_READ" for x in recs))
    # 读写结束后才来的同包申请：命中已就绪副本，不补进旧记录
    o3 = create_order(pid).json()
    check("读写结束后才来的单直接可下载", o3["state"] == "READY")
    r_after = [x for x in slow_io()["records"] if x["seq"] == seq][0]
    check("结束后才来的单不补进旧记录",
          o3["id"] not in r_after["order_ids"]
          and set(r_after["order_ids"]) == {o1["id"], o2["id"]})


def scenario_slow_io_exclusions():
    print("\n== 场景E2：暂停、分块间延时、校验不计入读写耗时 ==")
    reset()
    # 阈值调高：真实单次读写都是毫秒级，恢复全程不应产生任何卡顿记录
    set_threshold(30.0)
    pid = "VIB-2026-0002"  # 16 MiB
    o = create_order(pid).json()
    copy = None
    deadline = time.time() + 30
    while time.time() < deadline:
        c = find_copy(pid)
        if c and c["state"] == "RESTORING":
            copy = c
            break
        time.sleep(0.1)
    check("恢复任务已启动（用于暂停验证）", copy is not None)
    requests.post(f"{BASE}/api/copies/{copy['id']}/pause", timeout=10).raise_for_status()
    time.sleep(1.5)  # 暂停一段时间
    requests.post(f"{BASE}/api/copies/{copy['id']}/pause", timeout=10).raise_for_status()
    wait_order(o["id"], "READY", timeout=120)
    check("暂停后继续恢复完成且下载校验一致", download(o["id"]) == pkg_sha(pid))
    check("暂停/分块间延时/校验均不计入：高阈值下零卡顿记录",
          slow_io()["records"] == [])
    set_threshold(0.3)  # 恢复后续场景使用的阈值


def scenario_slow_io_hot_write_and_cap():
    print("\n== 场景E3：热卷写卡顿 + 最近 20 条上限 ==")
    reset()
    set_threshold(0.3)
    pid = "VIB-2026-0001"  # 8 块；先验证一次热写卡顿记录
    schedule_block("HOT_WRITE")
    o = create_order(pid).json()
    active = wait_active_io("HOT_WRITE")
    check("热卷写按挂起进入卡顿并标明类型",
          active["kind"] == "HOT_WRITE" and active["package_id"] == pid)
    seq = active["seq"]
    time.sleep(0.6)  # 停留超过 0.3s 告警阈值，确保入列
    release_block()
    wait_no_active_io()
    wait_order(o["id"], "READY")
    rec = [r for r in slow_io()["records"] if r["seq"] == seq][0]
    check("热卷写卡顿记录类型为 HOT_WRITE 且结果正常",
          rec["kind"] == "HOT_WRITE" and rec["result"] == "OK"
          and rec["order_ids"] == [o["id"]], str(rec))

    # 容量验证：单次恢复 40MiB 包共 40 次热写，对每块连续挂起卡顿（不 reset，
    # 避免清记录）；每块停留超阈值 → 产生 40 条，deque 只保留最近 20 条
    big_pid = "VIB-2026-0005"  # 40 MiB = 40 块
    reset()
    set_threshold(0.3)
    first_seq = None
    seqs = []
    for i in range(40):
        schedule_block("HOT_WRITE")
        if i == 0:
            create_order(big_pid)  # 恢复启动后逐块命中挂起
        a = wait_active_io("HOT_WRITE", timeout=30)
        if first_seq is None:
            first_seq = a["seq"]
        seqs.append(a["seq"])
        time.sleep(0.35)  # 超过 0.3s 阈值，保证每次都入列
        release_block()
        wait_no_active_io()
    check("40 次热写各对应一次读写、序号连续",
          seqs == list(range(first_seq, first_seq + 40)),
          f"{seqs[0]}..{seqs[-1]}，共 {len(seqs)}")
    # 等最后一次落记录
    deadline = time.time() + 30
    while time.time() < deadline and len(slow_io()["records"]) != 20:
        time.sleep(0.2)
    recs = slow_io()["records"]
    check("卡顿记录只保留最近 20 条", len(recs) == 20, f"实际={len(recs)}")
    check("记录按最新在前、序号单调",
          [r["seq"] for r in recs] == sorted((r["seq"] for r in recs), reverse=True))
    check("最旧的 20 条已被挤出（首条 seq 不在列）",
          all(r["seq"] != first_seq for r in recs)
          and recs[-1]["seq"] == first_seq + 20)
    check("/api/slow-io 声明历史上限 20", slow_io()["history_limit"] == 20)


def scenario_slow_io_error():
    print("\n== 场景E4：放行并模拟报错 ==")
    reset()
    set_threshold(0.3)
    pid = "VIB-2026-0001"
    before = used()
    schedule_block("COLD_READ")
    o = create_order(pid).json()
    active = wait_active_io("COLD_READ")
    seq = active["seq"]
    time.sleep(0.4)  # 超过 0.3s 阈值，保证入列
    release_block(fail=True)
    o_failed = wait_order(o["id"], "FAILED")
    check("报错结束后等这份副本的调阅单失败",
          "恢复异常" in o_failed["error"], o_failed["error"])
    time.sleep(0.5)
    check("报错后残件与占用已清", used() == before, f"used={used()}")
    rec = [r for r in slow_io()["records"] if r["seq"] == seq][0]
    check("卡顿记录标明报错结果与错误信息",
          rec["result"] == "ERROR" and "模拟磁盘读写故障" in rec["error"],
          rec.get("error", ""))
    check("报错记录同样带包号与等待单",
          rec["package_id"] == pid and rec["order_ids"] == [o["id"]])
    # 恢复后重新调阅正常
    o2 = wait_order(create_order(pid).json()["id"], "READY")
    check("故障清理后可重新调阅并下载", download(o2["id"]) == pkg_sha(pid))


def scenario_slow_io_misc():
    print("\n== 场景E5：关页回查（服务端记录）、阈值调整、挂起冲突 ==")
    reset()
    set_threshold(0.3)
    pid = "VIB-2026-0001"
    schedule_block("COLD_READ")
    o = create_order(pid).json()
    active = wait_active_io("COLD_READ")
    seq = active["seq"]
    time.sleep(0.4)  # 超过 0.3s 阈值，保证入列
    release_block()
    wait_no_active_io()
    wait_order(o["id"], "READY")
    # “关页”：本脚本不持有任何页面会话，仅靠服务端 JSON API 回查
    recs = slow_io()["records"]
    check("网页没开也记录：服务端回查仍能取到卡顿记录",
          any(r["seq"] == seq for r in recs))
    page = requests.get(f"{BASE}/", timeout=10).text
    check("页面渲染卡顿监控区与记录（包号/类型/耗时）",
          "磁盘读写卡顿监控" in page and pid in page and "冷盘读" in page)
    # 阈值运行时调整：非法值 400
    r = requests.post(f"{BASE}/api/slow-io/threshold",
                      json={"threshold_sec": -1}, timeout=10)
    check("非法阈值被拒绝", r.status_code == 400)
    v = set_threshold(9.9)
    check("阈值可运行时调整并在状态中体现",
          v == 9.9 and status()["slow_io_threshold_sec"] == 9.9)
    set_threshold(0.3)
    # 挂起冲突：已挂起时再挂起 → 409；无卡顿放行 → 409
    r1 = schedule_block("COLD_READ", expect=None)
    r2 = schedule_block("HOT_WRITE", expect=None)
    check("已挂起未命中时重复挂起被拒绝（409）",
          r1.status_code == 201 and r2.status_code == 409,
          f"{r1.status_code}/{r2.status_code}")
    r3 = release_block(expect=None)
    check("没有卡顿中的读写时放行被拒绝（409）", r3.status_code == 409)
    reset()
    check("复位清空挂起与卡顿记录",
          slow_io()["records"] == [] and slow_io()["pending_io_block"] is None)


def main():
    print(f"目标服务：{BASE}")
    wait_ready()
    keep_a = scenario_concurrent()
    keep_b = scenario_failure(keep_a)
    scenario_quota(keep_a, keep_b)
    scenario_pause()
    scenario_slow_io_core()
    scenario_slow_io_exclusions()
    scenario_slow_io_hot_write_and_cap()
    scenario_slow_io_error()
    scenario_slow_io_misc()
    print()
    if failures:
        print(f"共 {len(failures)} 项未通过：{failures}")
        sys.exit(1)
    print("全部实测通过 ✅")


if __name__ == "__main__":
    main()
