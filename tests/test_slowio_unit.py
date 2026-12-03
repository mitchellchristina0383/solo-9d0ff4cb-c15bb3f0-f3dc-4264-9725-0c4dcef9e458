#!/usr/bin/env python3
"""卡顿监控单元级自测：直接调用 run_blocking_io，覆盖 HTTP 端到端脚本难以稳定
制造的“自然慢读写”路径（未挂起模拟、但单次读写本身超过告警阈值）。

覆盖点：
1. 自然慢读写（无挂起）超阈值 → 照样落记录，类型/包号/结果/等待单正确，
   scheduled_at 为空、落记录时才分配序号；
2. 快读写低于阈值 → 不落记录（证明暂停/外部等待不会被计入，计时只包住本次调用）；
3. 慢读写真的报错 → 记录标 ERROR 且带错误信息；
4. 同一次调用只产生一条记录。

用法（仓库根目录，需可 import flask）：
  PYTHONPATH=app python3 -I tests/test_slowio_unit.py
可用 COLD_DIR / HOT_DIR 环境变量指定数据目录（导入 app 时会初始化冷盘）。
"""
import os
import sys
import time

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "app"))

import app as A  # noqa: E402

failures = []


def check(name, cond, detail=""):
    print(f"[{'PASS' if cond else 'FAIL'}] {name}" + (f" — {detail}" if detail else ""))
    if not cond:
        failures.append(name)


def reset_state(threshold):
    with A.lock:
        A.slow_io_records.clear()
        A.pending_io_block = None
        A.active_io = None
        A.orders.clear()
        A.copies.clear()
        A.slow_io_threshold = threshold
        A.copies["c1"] = {"id": "c1", "package_id": "P1", "state": "RESTORING",
                          "reserved": 1, "progress": 0, "paused": False}
        A.orders["o1"] = {"id": "o1", "package_id": "P1", "copy_id": "c1",
                          "state": "RESTORING", "error": "",
                          "created_at": A.now_str(), "downloads": 0}


def main():
    print(f"模块：{A.__file__}，历史上限 {A.SLOW_IO_HISTORY}")

    # ---- 1. 自然慢读写超阈值：不挂起模拟也落记录 ----
    reset_state(0.05)

    def slow_read():
        time.sleep(0.12)
        return b"data"

    before = len(A.slow_io_records)
    data, err = A.run_blocking_io("COLD_READ", "c1", "P1", slow_read)
    check("自然慢冷读正常返回", err is None and data == b"data")
    recs = list(A.slow_io_records)
    check("自然慢读写超阈值照样落一条记录", len(recs) == before + 1)
    r = recs[-1]
    check("记录类型/包号/结果正确",
          r["kind"] == "COLD_READ" and r["package_id"] == "P1" and r["result"] == "OK",
          str((r["kind"], r["package_id"], r["result"])))
    check("耗时只计本次读写（约 0.12s，不含函数外等待）",
          0.11 <= r["elapsed_sec"] < 0.5, f"elapsed={r['elapsed_sec']}")
    check("自然慢读写无挂起时间（scheduled_at 为空）", r["scheduled_at"] == "")
    check("记录带序号且为正整数", isinstance(r["seq"], int) and r["seq"] >= 1)
    check("记录快照当前等待这份恢复的调阅单", r["order_ids"] == ["o1"], str(r["order_ids"]))
    check("同一次调用只记一条", len([x for x in A.slow_io_records if x["seq"] == r["seq"]]) == 1)

    # ---- 2. 快读写低于阈值：不落记录（计时口径验证）----
    reset_state(0.05)

    def fast_write(_data):
        return len(_data)

    time.sleep(0.1)  # 函数外等待：按口径不得计入
    _, err = A.run_blocking_io("HOT_WRITE", "c1", "P1", fast_write, b"x")
    check("快热写正常返回", err is None)
    check("低于阈值的单次读写不落记录（外部等待不计入）",
          list(A.slow_io_records) == [])

    # ---- 3. 慢读写真的报错：记录标 ERROR ----
    reset_state(0.05)

    def failing_io():
        time.sleep(0.08)
        raise OSError("磁盘掉电")

    _, err = A.run_blocking_io("HOT_WRITE", "c1", "P1", failing_io)
    check("报错向上抛出供恢复流程处理", isinstance(err, OSError))
    recs = list(A.slow_io_records)
    check("报错的慢读写仍落记录", len(recs) == 1)
    r = recs[-1]
    check("记录标明报错结果与错误信息",
          r["result"] == "ERROR" and "磁盘掉电" in r["error"], r.get("error", ""))
    check("报错记录同样带类型/包号/等待单",
          r["kind"] == "HOT_WRITE" and r["package_id"] == "P1"
          and r["order_ids"] == ["o1"])

    # ---- 4. 复位后副本不存在：卡住被复位放行时不落记录 ----
    reset_state(0.05)
    with A.lock:
        A.pending_io_block = {"kind": "COLD_READ", "scheduled_at": A.now_str()}
    t = __import__("threading").Thread(
        target=A.run_blocking_io, args=("COLD_READ", "c1", "P1", lambda: b"x"))
    t.start()
    deadline = time.time() + 5
    while time.time() < deadline and A.active_io is None:
        time.sleep(0.02)
    check("挂起后读写进入卡顿", A.active_io is not None)
    # 模拟复位：清副本/记录并放行
    with A.lock:
        A.copies.clear()
        A.orders.clear()
        ev = A.active_io["event"]
        A.active_io = None
        A.pending_io_block = None
    ev.set()
    t.join(timeout=5)
    check("复位放行后不落记录、线程正常退出",
        not t.is_alive() and list(A.slow_io_records) == [])

    print()
    if failures:
        print(f"共 {len(failures)} 项未通过：{failures}")
        sys.exit(1)
    print("卡顿监控单元自测全部通过 ✅")


if __name__ == "__main__":
    main()
