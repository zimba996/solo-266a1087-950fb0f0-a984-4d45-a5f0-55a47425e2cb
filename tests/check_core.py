#!/usr/bin/env python3
"""核心语义核对（只用标准库，不依赖 Flask / pytest）。

运行：
    /tmp/pie-venv/bin/python -I tests/check_core.py
或：
    python3 tests/check_core.py   # 若已装 Flask 也不影响，本脚本不导入 flask

覆盖：
1. WAL 帧往返与字节计数；
2. 半笔 MERGE 落盘后“重启”：半帧截断、原两班仍在、已确认计件不少、仍可撤销；
3. 撤销只合并分界两侧；两张原班单号都能查前班号与合并产量；其他班照旧；
4. 重复撤销幂等：不写 WAL、不加数；
5. 已确认合并重启后仍有效；
6. 并发报数 + 换班按落盘顺序归班，每笔只计入一班，重启后一笔不少；
7. 坏盘双副本修复：CRC 坏帧/截断末帧互补、逐号选择、字节统计、恢复档装空卷
   续写与重启持久；末号冲突/缺号/回放错误报首个问题序号且不产出下载档；
   恢复档只到填写的最后成功回执序号。
"""

from __future__ import annotations

import json
import os
import struct
import sys
import tempfile
import threading
import traceback
import zlib

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, REPO_ROOT)

from app.store import Conflict, NotFound, Store, StoreError  # noqa: E402
from app.wal import WalLog, encode_frame, MAGIC, HEADER_LEN, CRC_LEN, MAX_BODY_LEN  # noqa: E402
from app.repair import (  # noqa: E402
    RepairConflict,
    RepairInputError,
    RepairMissingSeq,
    RepairReplayError,
    repair_from_copies,
)

FAILURES: list[str] = []
CHECKS = 0


def check(cond: bool, msg: str) -> None:
    global CHECKS
    CHECKS += 1
    if cond:
        print(f"  PASS  {msg}")
    else:
        FAILURES.append(msg)
        print(f"  FAIL  {msg}")


def section(title: str) -> None:
    print(f"\n=== {title} ===")


def build_accidental_line(store: Store, prefix: str = "S") -> dict:
    """构造：更早正常班 S00 ->（正常换班）S01 ->（误点）S02 ->（之后正常换班）S03。

    产量：S00=10；S01=12+8=20；S02=5；S03=7。已确认计件合计 42。
    """
    store.open_shift(f"{prefix}00", note="更早的正常班")
    store.report(10, ref="base")
    store.change_shift(f"{prefix}01", note="正常换班（A 班开始）")
    store.report(12)
    store.report(8)
    store.change_shift(f"{prefix}02", note="【误点】换班，把在产的 S01 拆成两张单")
    store.report(5)
    store.change_shift(f"{prefix}03", note="之后的正常换班")
    store.report(7)
    return {"p00": 10, "p01": 20, "p02": 5, "p03": 7, "total": 42}


def test_wal_roundtrip(tmp: str) -> None:
    section("1. WAL 帧往返与实际字节计数")
    path = os.path.join(tmp, "roundtrip.log")
    wal = WalLog(path)
    recs = [{"type": "OPEN", "seq": 1, "ts": "t", "shift_no": "A"},
            {"type": "PIECE", "seq": 2, "ts": "t", "shift_no": "A", "qty": 3}]
    total = 0
    for rec in recs:
        n = wal.append_frame(encode_frame(rec))
        frame_len = len(encode_frame(rec))
        check(n == frame_len, f"append 返回实际字节 {n} == 帧长 {frame_len}")
        total += n
    wal.close()

    wal2 = WalLog(path)
    stats = wal2.recover()
    check(len(stats.records) == 2, f"恢复出 2 条记录（实际 {len(stats.records)}）")
    check(stats.valid_frames == 2, f"有效帧 2（实际 {stats.valid_frames}）")
    check(stats.read_bytes == total, f"恢复读到字节 {stats.read_bytes} == 写入 {total}")
    check(stats.wal_size == total, f"WAL 大小 {stats.wal_size} == {total}")
    check(stats.tail_truncated_bytes == 0 and not stats.truncated, "无半写尾部、未截断")
    check(stats.records[1]["qty"] == 3, "记录内容完整（qty=3）")
    wal2.close()


def test_half_write_crash_and_undo(tmp: str) -> None:
    section("2. 半笔撤销强退后挂原卷重启")
    data_dir = os.path.join(tmp, "crash")
    store = Store(data_dir, fault_injection=True)
    expected = build_accidental_line(store, "H")
    wal_path = store.wal_path

    frames_before = store.recovery.valid_frames + len(store.write_log)
    check(frames_before == 9, f"场景写入 9 条业务记录（实际帧计数 {frames_before}）")

    # 直接模拟故障注入端点的底层动作：构造与真实撤销相同的 MERGE 帧，只写前一半。
    boundary = store._boundary_creating("H02")
    merge_rec = {
        "type": "MERGE", "seq": 999, "ts": "crash", "id": "MGCRASH-test",
        "boundary_id": boundary["id"], "front": "H01", "back": "H02",
        "reason": "fault-injection-half-write",
    }
    frame = encode_frame(merge_rec)
    half = min(len(frame) - 1, max(16, len(frame) // 2))
    written = store.wal.write_raw_prefix(frame[:half])
    check(0 < written < len(frame), f"半笔写入 {written}/{len(frame)} 字节")
    store.wal.close()  # 模拟进程消失（不做任何补偿）

    # —— 挂“原卷”重启：新 Store 打开同一 DATA_DIR ——
    restarted = Store(data_dir, fault_injection=True)
    rec = restarted.recovery
    check(rec.truncated and rec.tail_truncated_bytes > 0,
          f"恢复检测并截断半写尾部 {rec.tail_truncated_bytes} 字节")
    check(rec.read_bytes >= rec.wal_size - rec.tail_truncated_bytes,
          f"启动恢复读到 {rec.read_bytes} 字节（WAL 起始大小 {rec.wal_size}）")
    check(len(restarted.state["merges"]) == 0, "半笔 MERGE 未生效：合并数为 0")
    check(restarted.state["active"] == "H03", "当前班仍是之后的正常班 H03")

    v01 = restarted.shift_view("H01")
    v02 = restarted.shift_view("H02")
    v00 = restarted.shift_view("H00")
    v03 = restarted.shift_view("H03")
    check(v01["own_output"] == expected["p01"], f"H01 原产量 {v01['own_output']} == 20")
    check(v02["own_output"] == expected["p02"], f"H02 原产量 {v02['own_output']} == 5")
    check(v00["own_output"] == 10 and v03["own_output"] == 7,
          "其他班 H00=10 / H03=7 一笔不少")
    total_confirmed = sum(v["own_output"] for v in restarted.list_shifts())
    check(total_confirmed == expected["total"],
          f"已确认计件合计 {total_confirmed} == {expected['total']}（一笔不少）")
    check(v01["prev_shift_no"] == "H00", f"H01 前班号={v01['prev_shift_no']}（应为 H00）")
    check(v02["prev_shift_no"] == "H01", f"H02 前班号={v02['prev_shift_no']}（应为 H01）")

    # 半写之后仍可撤销 —— 正常写完整 MERGE 并 fsync
    result = restarted.undo_accidental_change("H02")
    check(result["ok"] and not result["idempotent"], "重启后撤销成功（非幂等返回）")
    check(result["wal_bytes"] > 0, f"完整 MERGE 写入 {result['wal_bytes']} 字节并确认")
    m = result["merge"]
    check(m["front_shift_no"] == "H01" and m["back_shift_no"] == "H02",
          "合并对象恰好是误分界两侧 H01/H02")
    check(m["merged_output"] == 25, f"合并产量 {m['merged_output']} == 20+5=25")

    q1 = restarted.shift_view("H01")
    q2 = restarted.shift_view("H02")
    check(q1["merged_output"] == 25 and q2["merged_output"] == 25,
          "用两张原班单号 H01/H02 都查到合并产量 25")
    check(q1["前班号"] == "H00" and q2["前班号"] == "H01",
          "两张原班单号都能查到各自前班号")
    check(q1["merge"] is not None and q2["merge"] is not None, "两张单都带合并记录")
    check(restarted.shift_view("H00")["merged_output"] == 10, "H00 产量照旧 10")
    check(restarted.shift_view("H03")["merged_output"] == 7, "H03（之后正常换班）产量照旧 7")

    # 重复撤销：幂等、0 字节、不加数
    writes_before = len(restarted.write_log)
    again = restarted.undo_accidental_change("H02")
    check(again["idempotent"] and again["wal_bytes"] == 0, "重复撤销幂等且 WAL 写入 0 字节")
    check(len(restarted.write_log) == writes_before, "重复撤销未新增写入流水")
    check(restarted.state["merges"].__len__() == 1, "合并记录仍只有 1 条")
    check(restarted.shift_view("H01")["merged_output"] == 25, "重复撤销后合并产量仍是 25（未加数）")

    # —— 已确认的合并再重启仍有效 ——
    restarted.wal.close()
    persisted = Store(data_dir)
    pv2 = persisted.shift_view("H02")
    pv1 = persisted.shift_view("H01")
    check(len(persisted.state["merges"]) == 1, "再次重启后合并记录仍在（已确认合并有效）")
    check(pv1["merged_output"] == 25 and pv2["merged_output"] == 25,
          "重启后 H01/H02 合并产量仍为 25")
    check(persisted.recovery.valid_frames >= 10,
          f"重启回放有效帧 {persisted.recovery.valid_frames}（含 MERGE）")
    persisted.wal.close()


def test_concurrency(tmp: str) -> None:
    section("3. 并发报数与换班：按落盘顺序归班，每笔只计一班")
    data_dir = os.path.join(tmp, "conc")
    store = Store(data_dir)
    store.open_shift("C0")

    errors: list[BaseException] = []
    report_calls = 0
    report_lock = threading.Lock()

    def report_worker() -> None:
        nonlocal report_calls
        try:
            for _ in range(20):
                r = store.report(1)
                with report_lock:
                    report_calls += 1
                assert r["shift_no"] in store.state["shifts"]
        except BaseException as exc:  # noqa: BLE001
            errors.append(exc)

    def change_worker(i: int) -> None:
        try:
            store.change_shift(f"CCH{i:02d}")
        except BaseException as exc:  # noqa: BLE001
            errors.append(exc)

    threads = [threading.Thread(target=report_worker) for _ in range(10)]
    threads += [threading.Thread(target=change_worker, args=(i,)) for i in range(5)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=60)
    check(not errors, f"并发线程无异常（{len(errors)} 个错误）")
    check(report_calls == 200, f"200 笔报件全部成功（实际 {report_calls}）")
    check(len(store.state["boundaries"]) == 5, f"5 次换班全部落盘（实际 {len(store.state['boundaries'])}）")

    total = sum(s["total"] for s in store.state["shifts"].values())
    entries = sum(len(s["pieces"]) for s in store.state["shifts"].values())
    check(total == 200, f"各班产量合计 {total} == 200（无丢失/重复）")
    check(entries == 200, f"计件条目 {entries} == 200（每笔只计入一班）")

    # 落盘顺序一致性：每条 PIECE 归属的班都存在；重启回放后结果相同
    store.wal.close()
    reloaded = Store(data_dir)
    total2 = sum(s["total"] for s in reloaded.state["shifts"].values())
    entries2 = sum(len(s["pieces"]) for s in reloaded.state["shifts"].values())
    check(total2 == 200 and entries2 == 200, f"重启回放后合计 {total2} / 条目 {entries2} 仍为 200")
    check(len(reloaded.state["boundaries"]) == 5, "重启后 5 条换班分界都在")
    reloaded.wal.close()


def test_validation(tmp: str) -> None:
    section("4. 入参与撤销目标校验")
    store = Store(os.path.join(tmp, "val"))
    store.open_shift("V0")
    store.report(3)
    try:
        store.report(0)
        check(False, "qty=0 应被拒绝")
    except StoreError:
        check(True, "qty=0 被拒绝")
    try:
        store.change_shift("V0")
        check(False, "换班到已存在班号应被拒绝")
    except Conflict:
        check(True, "重复班号换班被拒绝")
    try:
        store.undo_accidental_change("V0")
        check(False, "对首班执行撤销应报错")
    except Conflict:
        check(True, "对开班首班撤销被拒绝（需填误开的新班号）")
    try:
        store.undo_accidental_change("NOPE")
        check(False, "对不存在班号撤销应 404")
    except NotFound:
        check(True, "不存在班号返回 NotFound")
    store.wal.close()


def _split_frames(data: bytes) -> list[bytes]:
    """按帧头长度切出完整帧（测试造副本用；假定输入是干净 WAL）。"""
    frames: list[bytes] = []
    off = 0
    while off + HEADER_LEN <= len(data):
        magic, body_len = struct.unpack(">4sI", data[off:off + HEADER_LEN])
        assert magic == MAGIC and CRC_LEN <= body_len <= MAX_BODY_LEN
        end = off + HEADER_LEN + body_len
        assert end <= len(data)
        frames.append(data[off:end])
        off = end
    return frames


def _flip_payload_byte(frame: bytes, pos: int = 11) -> bytes:
    """翻转载荷中的一个字节：帧长/帧头不变，但 CRC 必然失败。"""
    b = bytearray(frame)
    b[pos] ^= 0xFF
    return bytes(b)


def _build_repair_source(tmp: str, dir_name: str = "repair-source") -> tuple[str, bytes, list[bytes]]:
    """造一条含撤销合并的 12 序号产线 R（合计 48 件），返回 (wal 路径, 原始字节, 帧列表)。

    序号：1 OPEN R00；2 PIECE R00=10；3 CHANGE R01；4/5 PIECE R01=12+8=20；
    6 CHANGE R02（误开）；7 PIECE R02=5；8 CHANGE R03；9 PIECE R03=7；
    10 MERGE 撤销 R02（R01+R02=25）；11/12 PIECE R03=4+2 -> R03=13。
    """
    src_dir = os.path.join(tmp, dir_name)
    store = Store(src_dir)
    store.open_shift("R00", note="修复样例更早班")
    store.report(10, ref="r-base")
    store.change_shift("R01", note="正常换班")
    store.report(12)
    store.report(8)
    store.change_shift("R02", note="值班员误点换班")
    store.report(5)
    store.change_shift("R03", note="之后的正常换班")
    store.report(7)
    und = store.undo_accidental_change("R02")
    assert und["merge"]["merged_output"] == 25
    store.report(4, ref="r-after-merge-1")
    store.report(2, ref="r-last-receipt")
    store.wal.close()
    path = os.path.join(src_dir, "wal.log")
    raw = open(path, "rb").read()
    frames = _split_frames(raw)
    assert len(frames) == 12, f"源 WAL 应有 12 帧，实际 {len(frames)}"
    return path, raw, frames


def _complement_copies(raw: bytes, frames: list[bytes]) -> tuple[bytes, bytes, bytes]:
    """构造“副本互补”一对副本。

    A：第 4 号中段帧 CRC 坏（长度完好）+ 尾部追加半帧 seq13（截断末帧）；
    B：第 8 号中段帧 CRC 坏 + 尾部追加另一段长度的半帧 seq13。
    目标末号 12 在两份副本中逐号可补：4 靠 B、8 靠 A，11(MERGE)/12 均完整。
    返回 (copy_a, copy_b, extra_seq13_frame)。
    """
    extra = encode_frame({
        "type": "PIECE", "seq": 13, "ts": "repair-fixture-inflight",
        "shift_no": "R03", "qty": 99, "ref": "disk-dying-half-frame",
    })
    half_a = len(extra) // 2
    half_b = 41
    copy_a = b"".join(_flip_payload_byte(f) if i == 3 else f for i, f in enumerate(frames))
    copy_a += extra[:half_a]
    copy_b = b"".join(_flip_payload_byte(f) if i == 7 else f for i, f in enumerate(frames))
    copy_b += extra[:half_b]
    return copy_a, copy_b, extra


def test_repair_complement_and_mount_continue(tmp: str) -> None:
    section("5. 双副本互补修复：坏帧/截断互补、字节统计、装空卷续写与重启持久")
    _, raw, frames = _build_repair_source(tmp)
    copy_a, copy_b, extra13 = _complement_copies(raw, frames)
    stage = os.path.join(tmp, "repair-stage-ok")

    result = repair_from_copies(copy_a, copy_b, 12, staging_root=stage)
    check(result.frames_written == 12, f"修复输出 12 帧（实际 {result.frames_written}）")
    check(result.read_bytes_a == len(copy_a) and result.read_bytes_b == len(copy_b),
          f"两份副本分别累计读取 A={result.read_bytes_a} / B={result.read_bytes_b} 字节")
    check(result.read_bytes_total == len(copy_a) + len(copy_b),
          f"两份副本累计读取 {result.read_bytes_total} B == 副本字节数之和")
    check(result.written_bytes == result.tmp_file_size and result.written_bytes == len(raw),
          f"实际写入临时文件 {result.written_bytes} B == 源干净 WAL {len(raw)} B（重编码等长）")
    check(os.path.isfile(result.output_path), "临时 wal.log 已落盘")

    src_by_seq = {s["seq"]: s["source"] for s in result.sources}
    check(src_by_seq[4] == "b", f"第 4 号 A 副本坏帧，选用 B（来源={src_by_seq[4]}）")
    check(src_by_seq[8] == "a", f"第 8 号 B 副本坏帧，选用 A（来源={src_by_seq[8]}）")
    check(all(src_by_seq[n] in ("a", "b", "both") for n in range(1, 13)), "1..12 每号都有选择来源")
    check(len(result.scan_a.bad_crc_frames) == 1 and len(result.scan_b.bad_crc_frames) == 1,
          "两份副本各识别 1 个 CRC 坏中段帧")
    check(result.scan_a.truncated_tail_bytes > 0 and result.scan_b.truncated_tail_bytes > 0,
          f"两份副本各识别截断末帧尾部（A={result.scan_a.truncated_tail_bytes} B={result.scan_b.truncated_tail_bytes} B）")
    check(result.replay["seq"] == 12 and result.replay["active"] == "R03"
          and result.replay["merge_count"] == 1,
          f"修复序列回放通过：seq=12 active=R03 merges=1（实际 {result.replay}）")

    # 恢复档只到末号：即使副本里带完整 seq13 也不纳入
    with13 = raw + extra13
    r12 = repair_from_copies(with13, with13, 12, staging_root=os.path.join(tmp, "repair-stage-cap"))
    check(r12.frames_written == 12 and r12.replay["seq"] == 12,
          "末号之后的记录（seq13）不进入恢复档：只恢复到填写的最后成功回执序号")

    # —— 把下载档放入“空卷”（新 DATA_DIR/wal.log）并启动真实 Store 回放 ——
    restored_dir = os.path.join(tmp, "restored-volume")
    os.makedirs(restored_dir, exist_ok=True)
    import shutil
    shutil.copyfile(result.output_path, os.path.join(restored_dir, "wal.log"))
    mounted = Store(restored_dir)
    check(mounted.recovery.valid_frames == 12 and mounted.recovery.tail_truncated_bytes == 0,
          f"装卷启动回放 12 帧、无截断（read={mounted.recovery.read_bytes}）")
    check(mounted.state["seq"] == 12 and mounted.state["active"] == "R03",
          "装卷后序号停在 12、当前班 R03")
    q00 = mounted.shift_view("R00")
    q01 = mounted.shift_view("R01")
    q02 = mounted.shift_view("R02")
    q03 = mounted.shift_view("R03")
    check(q00["本班直接产量"] == 10, f"原班号 R00 产量 {q00['本班直接产量']} == 10")
    check(q01["本班直接产量"] == 20 and q01["合并后产量"] == 25,
          f"按原班号 R01 查到直接 20 / 合并后 {q01['合并后产量']} == 25（撤销结果随档恢复）")
    check(q02["本班直接产量"] == 5 and q02["合并后产量"] == 25 and q02["前班号"] == "R01",
          f"按误开班 R02 查到直接 5 / 合并后 25 / 前班 {q02['前班号']}")
    check(q03["本班直接产量"] == 13 and q03["合并后产量"] == 13,
          f"当前班 R03 产量 {q03['本班直接产量']} == 13")
    check(mounted.list_merges()[0]["merge_id"] == mounted.shift_view("R02")["merge"]["merge_id"],
          "撤销合并记录完整恢复，两张原班单解析到同一合并")

    # —— 装卷后继续报件：序号 13，归当前班 R03 ——
    cont = mounted.report(6, ref="after-repair-continue")
    check(cont["seq"] == 13 and cont["shift_no"] == "R03" and cont["wal_bytes"] > 0,
          f"装卷后续报成功：seq={cont['seq']} 归 {cont['shift_no']} 写 {cont['wal_bytes']} B")
    check(mounted.shift_view("R03")["本班直接产量"] == 19, "续写后 R03 = 13+6 = 19")
    mounted.wal.close()

    # —— 重启：新报件仍在，序号继续 ——
    rebooted = Store(restored_dir)
    check(rebooted.state["seq"] == 13 and rebooted.recovery.valid_frames == 13,
          f"重启后回放 13 帧、序号 13（实际 {rebooted.recovery.valid_frames} 帧）")
    q03b = rebooted.shift_view("R03")
    check(q03b["本班直接产量"] == 19 and q03b["piece_entries"] == 4,
          f"重启后新报件仍在：R03=19、{q03b['piece_entries']} 条计件条目")
    check(rebooted.shift_view("R01")["合并后产量"] == 25, "重启后恢复的撤销合并依然有效")
    rebooted.wal.close()


def test_repair_rejections_first_seq_and_no_download(tmp: str) -> None:
    section("6. 修复拒绝：末号冲突 / 缺号 / 回放错误均报首个问题序号且不产出档")
    _, raw, frames = _build_repair_source(tmp, dir_name="repair-source-reject")

    # (a) 末号冲突：副本 B 的第 12 号是另一条有效记录（qty 2 -> 99）
    rec12 = json.loads(frames[11][HEADER_LEN:-CRC_LEN].decode("utf-8"))
    rec12["qty"] = 99
    rec12["ref"] = "last-seq-conflict"
    conflict_b = b"".join(encode_frame(rec12) if i == 11 else f for i, f in enumerate(frames))
    stage_conflict = os.path.join(tmp, "repair-stage-conflict")
    try:
        repair_from_copies(raw, conflict_b, 12, staging_root=stage_conflict)
        check(False, "末号内容冲突应被拒绝")
    except RepairConflict as exc:
        check(exc.first_problem_seq == 12, f"末号冲突报首个问题序号 #12（实际 #{exc.first_problem_seq}）")
        check(exc.kind == "content_conflict", f"错误类型 content_conflict（实际 {exc.kind}）")
        fields = {d["field"] for d in exc.details.get("differences", [])}
        check("qty" in fields and "ref" in fields, f"冲突差异字段定位：{sorted(fields)}")
    check(not os.path.exists(stage_conflict), "冲突拒绝时未创建临时修复目录（本次不给下载）")

    # (b) 缺号：两份副本都删掉第 3 号帧 -> 首个缺号 #3（而不是后面的任何问题）
    missing = b"".join(f for i, f in enumerate(frames) if i != 2)
    stage_missing = os.path.join(tmp, "repair-stage-missing")
    try:
        repair_from_copies(missing, missing, 12, staging_root=stage_missing)
        check(False, "缺号应被拒绝")
    except RepairMissingSeq as exc:
        check(exc.first_problem_seq == 3, f"缺号报首个问题序号 #3（实际 #{exc.first_problem_seq}）")
        check(exc.kind == "missing_seq", "错误类型 missing_seq")
    check(not os.path.exists(stage_missing), "缺号拒绝时未产出临时档")

    # (c) 回放错误：第 2 号 PIECE 指向不存在的班单 GHOST
    ghost = (
        encode_frame({"type": "OPEN", "seq": 1, "ts": "t", "shift_no": "R00", "note": ""})
        + encode_frame({"type": "PIECE", "seq": 2, "ts": "t",
                        "shift_no": "GHOST", "qty": 5, "ref": None})
    )
    stage_replay = os.path.join(tmp, "repair-stage-replay")
    try:
        repair_from_copies(ghost, ghost, 2, staging_root=stage_replay)
        check(False, "报件找不到班单应触发回放错误")
    except RepairReplayError as exc:
        check(exc.first_problem_seq == 2, f"回放错误报首个问题序号 #2（实际 #{exc.first_problem_seq}）")
        check("GHOST" in str(exc), f"错误信息指出找不到的班号：{str(exc)[:80]}")
    check(not os.path.exists(stage_replay), "回放错误时未产出临时档")

    # (d) 参数：末号非法 / 末号小于 1 / 空副本
    for bad in ("abc", 0, -3):
        try:
            repair_from_copies(raw, raw, bad, staging_root=os.path.join(tmp, "stage-bad"))
            check(False, f"非法末号 {bad!r} 应被 RepairInputError 拒绝")
        except RepairInputError:
            check(True, f"非法末号 {bad!r} 被拒绝")
    try:
        repair_from_copies(b"", raw, 12, staging_root=os.path.join(tmp, "stage-empty"))
        check(False, "空副本应被拒绝")
    except RepairInputError:
        check(True, "空副本被拒绝")


def main() -> int:
    tmp = tempfile.mkdtemp(prefix="piece-wal-check-")
    print(f"临时数据目录: {tmp}")
    try:
        test_wal_roundtrip(tmp)
        test_half_write_crash_and_undo(tmp)
        test_concurrency(tmp)
        test_validation(tmp)
        test_repair_complement_and_mount_continue(tmp)
        test_repair_rejections_first_seq_and_no_download(tmp)
    except Exception:  # noqa: BLE001
        print("\n核心核对脚本自身异常：")
        traceback.print_exc()
        return 2

    print(f"\n{'='*60}")
    print(f"核对项 {CHECKS} 条，失败 {len(FAILURES)} 条")
    if FAILURES:
        for f in FAILURES:
            print("  - " + f)
        print("CORE CHECKS FAILED")
        return 1
    print("CORE CHECKS PASSED")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
