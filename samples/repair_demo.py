#!/usr/bin/env python3
"""坏盘双副本修复 · 本地端到端样例（仅标准库 HTTP 客户端；造数用 app 核心）。

两条样例故事，与需求一一对应：

**故事 C（副本互补，应成功并可装卷续写）**
  先用真实 ``Store``/WAL 造出一条 12 个连续序号的产线 R（含一次撤销合并，
  R00=10、R01=20、误开 R02=5、正常班 R03=13，合并 R01+R02=25，合计 48）。
  然后把同一份 wal.log 复制成两份“坏盘副本”：
    - 副本 A：第 4 号中段帧载荷被翻转 1 字节（帧头/长度完好、CRC 失败），
      尾部再追加半个 seq13 帧（截断的末帧）；
    - 副本 B：第 8 号中段帧同样 CRC 坏，尾部追加另一段长度的半帧。
  目标末号 ``last_seq=12``：第 4 号只能取 B 的有效帧、第 8 号只能取 A，
  其余各号两份一致 —— 逐号互补齐全。经真实 Flask 服务的
  ``POST /api/repair/recover``（multipart）核对成功后下载 ``wal.log``，
  放入一个**空数据目录**启动第二个真实 Flask 服务：
  按原班号查到 R01/R02 合并产量 25、R00=10、R03=13；续写 6 件到 R03
  （序号 13），重启后 R03=19 仍在。

**故事 D（末号冲突，必须拒绝且不给下载）**
  副本 A 为干净源档；副本 B 的第 12 号（最后一张成功回执）是一条内容不同的
  有效记录（R03 末笔 qty 2 被改成 99）。修复必须报首个问题序号 ``#12``、
  ``content_conflict``，响应无下载地址，随机令牌下载 404。

  另附两个拒绝小例：两份副本都删掉第 3 号帧 → 首个问题 ``#3 missing_seq``；
  第 2 号 PIECE 指向不存在的班单 GHOST → 首个问题 ``#2 replay_error``。

用法：
  ./samples/repair_demo.sh                 # 自动准备 .venv 后跑 local
  .venv/bin/python samples/repair_demo.py local --workdir .sample-run/repair
  python3 samples/repair_demo.py remote --base-url http://127.0.0.1:8000 \
      --workdir .sample-run/repair-remote   # 驱动已在运行的 Compose/本机栈

``remote`` 模式只用标准库 + app 核心造副本，不启动子进程，供
``samples/docker_demo.sh`` 末段调用；装卷续写的完整进程编排由 ``local`` 模式
（即 ``repair_demo.sh``）真实执行。
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import struct
import sys
import urllib.error
import urllib.request
import uuid

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SAMPLES_DIR = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, REPO_ROOT)
sys.path.insert(0, SAMPLES_DIR)

from app.repair import scan_copy  # noqa: E402
from app.store import Store  # noqa: E402
from app.wal import CRC_LEN, HEADER_LEN, MAGIC, MAX_BODY_LEN, encode_frame  # noqa: E402
from reproduce import (  # noqa: E402
    Reporter,
    free_port,
    start_server,
    stop_server,
    wait_health,
)

LAST_SEQ = 12


# ---------------------------------------------------------------------------
# 造数与副本损坏工厂
# ---------------------------------------------------------------------------
def split_frames(data: bytes) -> list[bytes]:
    """按帧头长度切出完整帧（干净 WAL）。"""
    frames: list[bytes] = []
    off = 0
    while off + HEADER_LEN <= len(data):
        magic, body_len = struct.unpack(">4sI", data[off:off + HEADER_LEN])
        if magic != MAGIC or body_len < CRC_LEN or body_len > MAX_BODY_LEN:
            break
        end = off + HEADER_LEN + body_len
        if end > len(data):
            break
        frames.append(data[off:end])
        off = end
    return frames


def corrupt_middle_frame(frame: bytes, pos: int = 11) -> bytes:
    """翻转中段帧载荷一个字节：长度/帧头不变，CRC 校验失败。"""
    b = bytearray(frame)
    b[pos] ^= 0xFF
    return bytes(b)


def build_source_wal(workdir: str) -> dict:
    """用真实 Store 造 12 序号 R 故事并落盘，返回源 WAL 字节与帧列表。"""
    src_dir = os.path.join(workdir, "source-data")
    shutil.rmtree(src_dir, ignore_errors=True)
    os.makedirs(src_dir, exist_ok=True)

    store = Store(src_dir)
    store.open_shift("R00", note="坏盘修复样例·更早正常班")            # seq 1
    store.report(10, ref="r-base")                                     # seq 2
    store.change_shift("R01", note="正常换班")                          # seq 3
    store.report(12)                                                   # seq 4
    store.report(8)                                                    # seq 5 -> R01=20
    store.change_shift("R02", note="值班员误点换班")                    # seq 6
    store.report(5)                                                    # seq 7 -> R02=5
    store.change_shift("R03", note="之后的正常换班")                    # seq 8
    store.report(7)                                                    # seq 9 -> R03=7
    und = store.undo_accidental_change("R02")                          # seq 10 MERGE
    assert und["merge"]["merged_output"] == 25
    store.report(4, ref="r-after-undo-1")                              # seq 11 -> R03=11
    store.report(2, ref="r-last-success-receipt")                       # seq 12 -> R03=13
    store.wal.close()

    wal_path = os.path.join(src_dir, "wal.log")
    raw = open(wal_path, "rb").read()
    frames = split_frames(raw)
    if len(frames) != LAST_SEQ:
        raise RuntimeError(f"源 WAL 应为 {LAST_SEQ} 帧，实际切出 {len(frames)} 帧")
    return {"dir": src_dir, "wal": wal_path, "raw": raw, "frames": frames}


def build_fixtures(workdir: str, src: dict) -> dict[str, str]:
    """生成全部样例副本文件，返回 逻辑名 -> 文件路径。"""
    fx = os.path.join(workdir, "fixtures")
    shutil.rmtree(fx, ignore_errors=True)
    os.makedirs(fx, exist_ok=True)
    frames = src["frames"]

    # 一个“坏盘当刻正在写”的 seq13 帧；两份副本只留下不同长度的截断前缀。
    inflight = encode_frame({
        "type": "PIECE", "seq": 13, "ts": "2026-12-09T00:00:00.000Z",
        "shift_no": "R03", "qty": 99, "ref": "disk-dying-inflight",
    })
    comp_a = b"".join(corrupt_middle_frame(f) if i == 3 else f
                      for i, f in enumerate(frames))
    comp_a += inflight[: len(inflight) // 2]
    comp_b = b"".join(corrupt_middle_frame(f) if i == 7 else f
                      for i, f in enumerate(frames))
    comp_b += inflight[:41]

    # 末号冲突：B 副本的第 12 号是同序号但内容不同的完整有效帧。
    last_rec = json.loads(frames[11][HEADER_LEN:-CRC_LEN].decode("utf-8"))
    last_rec["qty"] = 99
    last_rec["ref"] = "last-seq-conflict-copy-b"
    conflict_b = b"".join(encode_frame(last_rec) if i == 11 else f
                          for i, f in enumerate(frames))
    conflict_a = src["raw"]

    # 缺号：两份副本都不含第 3 号帧（CHANGE R00->R01）。
    missing_both = b"".join(f for i, f in enumerate(frames) if i != 2)

    # 回放错误：seq2 的 PIECE 引用从未开班的 GHOST。
    ghost_pair = (
        encode_frame({"type": "OPEN", "seq": 1, "ts": "2026-12-09T00:00:00.000Z",
                      "shift_no": "R00", "note": ""})
        + encode_frame({"type": "PIECE", "seq": 2, "ts": "2026-12-09T00:00:00.000Z",
                        "shift_no": "GHOST", "qty": 5, "ref": None})
    )

    files = {
        "complement_a": ("complement-a.log", comp_a),
        "complement_b": ("complement-b.log", comp_b),
        "conflict_a": ("conflict-last-a.log", conflict_a),
        "conflict_b": ("conflict-last-b.log", conflict_b),
        "missing_a": ("missing-seq-a.log", missing_both),
        "missing_b": ("missing-seq-b.log", missing_both),
        "replay_a": ("replay-bad-shift-a.log", ghost_pair),
        "replay_b": ("replay-bad-shift-b.log", ghost_pair),
    }
    paths: dict[str, str] = {}
    for key, (name, data) in files.items():
        p = os.path.join(fx, name)
        with open(p, "wb") as fh:
            fh.write(data)
        paths[key] = p
    return paths


# ---------------------------------------------------------------------------
# 极简 HTTP（multipart / 下载），全部标准库
# ---------------------------------------------------------------------------
def post_multipart(base_url: str, path: str, fields: dict[str, str],
                   files: dict[str, tuple[str, bytes, str]], timeout: float = 60):
    boundary = "----pwrepair" + uuid.uuid4().hex
    body = bytearray()

    def add_text(text: str) -> None:
        body.extend(text.encode("utf-8"))

    for name, value in fields.items():
        add_text(
            f'--{boundary}\r\n'
            f'Content-Disposition: form-data; name="{name}"\r\n\r\n'
            f'{value}\r\n'
        )
    for name, (filename, data, ctype) in files.items():
        add_text(
            f'--{boundary}\r\n'
            f'Content-Disposition: form-data; name="{name}"; filename="{filename}"\r\n'
            f'Content-Type: {ctype}\r\n\r\n'
        )
        body.extend(data)
        add_text("\r\n")
    add_text(f"--{boundary}--\r\n")

    req = urllib.request.Request(
        base_url.rstrip("/") + path, data=bytes(body), method="POST",
        headers={"Content-Type": f"multipart/form-data; boundary={boundary}",
                 "Content-Length": str(len(body))})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read()
            return resp.status, json.loads(raw.decode("utf-8"))
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode("utf-8", "replace")
        try:
            payload = json.loads(raw)
        except json.JSONDecodeError:
            payload = {"error": {"message": raw[:500]}}
        return exc.code, payload


def get_bytes(base_url: str, path: str, timeout: float = 30):
    req = urllib.request.Request(base_url.rstrip("/") + path)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, resp.read(), resp.headers.get("Content-Disposition") or ""
    except urllib.error.HTTPError as exc:
        return exc.code, exc.read(), exc.headers.get("Content-Disposition") or ""


def get_text(base_url: str, path: str, timeout: float = 10) -> str:
    status, data, _ = get_bytes(base_url, path, timeout=timeout)
    if status != 200:
        return ""
    return data.decode("utf-8", "replace")


def _file_part(path: str, upload_name: str | None = None) -> tuple[str, bytes, str]:
    with open(path, "rb") as fh:
        data = fh.read()
    return upload_name or os.path.basename(path), data, "application/octet-stream"


# ---------------------------------------------------------------------------
# HTTP 修复套件：互补成功 + 三类拒绝
# ---------------------------------------------------------------------------
def run_repair_http_suite(base_url: str, paths: dict[str, str], workdir: str,
                          r: Reporter) -> str:
    r.line(f"目标服务：{base_url}")
    page = get_text(base_url, "/")
    r.check('id="form-repair"' in page and "坏盘修复" in page,
            "原网页已包含「坏盘修复 · 双副本」上传卡片")

    print("\n  -- 故事 C：副本互补（A 坏第 4 号 + 截断尾；B 坏第 8 号 + 截断尾）--")
    sa = os.path.getsize(paths["complement_a"])
    sb = os.path.getsize(paths["complement_b"])
    status, j = post_multipart(
        base_url, "/api/repair/recover", {"last_seq": str(LAST_SEQ)},
        {"copy_a": _file_part(paths["complement_a"], "complement-a.log"),
         "copy_b": _file_part(paths["complement_b"], "complement-b.log")})
    r.check(status == 200 and j.get("ok") is True,
            f"互补修复请求成功（HTTP {status}，frames={j.get('frames_written')}）")
    if status != 200:
        r.line(f"  响应：{json.dumps(j, ensure_ascii=False)[:600]}")
        raise RuntimeError("互补修复未成功，后续装卷步骤无法继续")

    r.check(j["last_seq"] == LAST_SEQ and j["frames_written"] == LAST_SEQ,
            f"恢复档只含 1..{LAST_SEQ} 共 {j['frames_written']} 帧")
    r.check(j["read_bytes_total"] == sa + sb,
            f"页面字节指标·两份副本累计读取 {j['read_bytes_total']} B == 文件和 {sa + sb} B"
            f"（A {j['read_bytes_a']} + B {j['read_bytes_b']}）")
    r.check(j["written_bytes"] > 0 and j["written_bytes"] == j["tmp_file_size"],
            f"页面字节指标·实际写入临时文件 {j['written_bytes']} B（与临时文件大小一致）")
    r.check(j["upload_read_bytes"]["total"] == sa + sb,
            f"上传流分块读取计数与副本字节和一致（{j['upload_read_bytes']['total']} B）")

    src_by_seq = {s["seq"]: s["source"] for s in j["sources"]}
    r.check(src_by_seq.get(4) == "b", f"第 4 号 A 为坏帧 → 取副本 B（source={src_by_seq.get(4)}）")
    r.check(src_by_seq.get(8) == "a", f"第 8 号 B 为坏帧 → 取副本 A（source={src_by_seq.get(8)}）")
    r.check(src_by_seq.get(10) == "both" and src_by_seq.get(12) == "both",
            "MERGE(10) 与末笔 PIECE(12) 在两份副本均有效、内容一致")
    r.check(j["scan_a"]["bad_crc_frame_count"] == 1
            and j["scan_b"]["bad_crc_frame_count"] == 1,
            "扫描诊断：两份副本各有 1 个 CRC 坏中段帧被跳过")
    r.check(j["scan_a"]["truncated_tail_bytes"] > 0
            and j["scan_b"]["truncated_tail_bytes"] > 0,
            "扫描诊断：两份副本各识别截断末帧尾部")
    rp = j["replay"]
    r.check(rp["seq"] == 12 and rp["active"] == "R03" and rp["merge_count"] == 1,
            f"服务端回放校验通过：active={rp['active']}、班单 {rp['shift_count']}、合并 {rp['merge_count']}")

    dl_url = j["download_url"]
    r.check(bool(dl_url) and dl_url.startswith("/api/repair/download/"),
            f"返回下载地址 {dl_url}")
    status, dl_data, cd = get_bytes(base_url, dl_url)
    r.check(status == 200 and dl_data[:4] == MAGIC and "wal.log" in cd,
            f"下载恢复档 HTTP 200、帧魔数 PWAL、附件名 wal.log（{len(dl_data)} B）")
    r.check(len(dl_data) == j["written_bytes"],
            f"下载字节数 {len(dl_data)} == 临时文件写入字节 {j['written_bytes']}")

    # 下载档独立扫描：12 条连续有效序号。
    scanned = scan_copy(dl_data, "downloaded")
    r.check(scanned.valid_frame_count == 12
            and scanned.valid_seqs() == list(range(1, LAST_SEQ + 1)),
            "下载的 wal.log 经独立扫描为 1..12 逐号齐全的干净帧")

    restored_dir = os.path.join(workdir, "restored-volume")
    os.makedirs(restored_dir, exist_ok=True)
    restored_wal = os.path.join(restored_dir, "wal.log")
    with open(restored_wal, "wb") as fh:
        fh.write(dl_data)
    r.line(f"下载档已保存为“空卷”内容：{restored_wal}（{len(dl_data)} B）")

    print("\n  -- 故事 D-1：末号冲突（第 12 号两份有效记录内容不一致）--")
    status, j = post_multipart(
        base_url, "/api/repair/recover", {"last_seq": str(LAST_SEQ)},
        {"copy_a": _file_part(paths["conflict_a"], "conflict-last-a.log"),
         "copy_b": _file_part(paths["conflict_b"], "conflict-last-b.log")})
    err = j.get("error") or {}
    r.check(status == 409 and j.get("ok") is False, f"末号冲突返回 HTTP 409（实际 {status}）")
    r.check(err.get("first_problem_seq") == 12,
            f"指出首个问题序号 #12（实际 #{err.get('first_problem_seq')}）")
    r.check(err.get("problem_kind") == "content_conflict",
            f"问题类型 content_conflict（实际 {err.get('problem_kind')}）")
    diff_fields = {d.get("field") for d in (err.get("details") or {}).get("differences", [])}
    r.check(bool(diff_fields & {"qty", "ref"}), f"返回字段级差异：{sorted(diff_fields)}")
    r.check("download_url" not in j and "repair_id" not in j,
            "冲突响应不含任何下载令牌/地址（本次不给下载）")
    status, _, _ = get_bytes(base_url, "/api/repair/download/" + "a" * 32)
    r.check(status == 404, f"用不存在的下载令牌取档返回 404（实际 {status}）")

    print("\n  -- 故事 D-2：缺号（两份副本均无第 3 号有效帧）--")
    status, j = post_multipart(
        base_url, "/api/repair/recover", {"last_seq": str(LAST_SEQ)},
        {"copy_a": _file_part(paths["missing_a"], "missing-seq-a.log"),
         "copy_b": _file_part(paths["missing_b"], "missing-seq-b.log")})
    err = j.get("error") or {}
    r.check(j.get("ok") is False and err.get("first_problem_seq") == 3
            and err.get("problem_kind") == "missing_seq",
            f"缺号报首个问题序号 #3 missing_seq（HTTP {status}，实际 #{err.get('first_problem_seq')} "
            f"{err.get('problem_kind')}）")

    print("\n  -- 故事 D-3：回放错误（第 2 号 PIECE 找不到所属班单 GHOST）--")
    status, j = post_multipart(
        base_url, "/api/repair/recover", {"last_seq": "2"},
        {"copy_a": _file_part(paths["replay_a"], "replay-bad-shift-a.log"),
         "copy_b": _file_part(paths["replay_b"], "replay-bad-shift-b.log")})
    err = j.get("error") or {}
    r.check(j.get("ok") is False and err.get("first_problem_seq") == 2
            and err.get("problem_kind") == "replay_error" and "GHOST" in (err.get("message") or ""),
            f"回放错误报首个问题序号 #2 并指出班号 GHOST（HTTP {status}）")

    return restored_wal


# ---------------------------------------------------------------------------
# 装空卷启动 + 续写 + 重启持久（仅 local 模式，真实子进程）
# ---------------------------------------------------------------------------
def run_mount_continue(restored_wal: str, workdir: str, r: Reporter) -> None:
    data_dir = os.path.dirname(restored_wal)  # .../restored-volume（内含 wal.log）
    port = free_port()
    log_path = os.path.join(workdir, "restored-server.log")
    base = f"http://127.0.0.1:{port}"
    proc = start_server(data_dir, port, log_path)
    try:
        c = wait_health(proc, base, log_path)
        stats = c.get("/api/stats")
        rec = stats["recovery"]
        r.line(f"装卷启动恢复：读到 {rec['read_bytes']} B，有效帧 {rec['valid_frames']}，"
               f"截断 {rec['tail_truncated_bytes']} B")
        r.check(rec["valid_frames"] == 12 and rec["tail_truncated_bytes"] == 0,
                f"空卷装入下载档后回放 12 帧、无截断（实际 {rec['valid_frames']} 帧）")
        r.check(rec["read_bytes"] == os.path.getsize(restored_wal),
                f"恢复读取字节 {rec['read_bytes']} == 下载档大小 {os.path.getsize(restored_wal)}")
        r.check(stats["seq"] == 12 and stats["active"] == "R03"
                and stats["shift_count"] == 4 and stats["merge_count"] == 1,
                f"恢复状态：seq=12 active=R03 班单=4 合并=1（实际 seq={stats['seq']} "
                f"active={stats['active']} shifts={stats['shift_count']} merges={stats['merge_count']}）")

        q00 = c.get("/api/shifts/R00")["shift"]
        q01 = c.get("/api/shifts/R01")["shift"]
        q02 = c.get("/api/shifts/R02")["shift"]
        q03 = c.get("/api/shifts/R03")["shift"]
        r.check(q00["本班直接产量"] == 10, f"按原班号 R00 查产量 = {q00['本班直接产量']}（应 10）")
        r.check(q01["本班直接产量"] == 20 and q01["合并后产量"] == 25,
                f"按原班号 R01：直接 {q01['本班直接产量']} + 合并后 {q01['合并后产量']}（应 20/25）")
        r.check(q02["本班直接产量"] == 5 and q02["合并后产量"] == 25 and q02["前班号"] == "R01",
                f"按误开班 R02：直接 {q02['本班直接产量']}、合并后 {q02['合并后产量']}、"
                f"前班 {q02['前班号']}（应 5/25/R01）——撤销结果随档恢复")
        r.check(q03["本班直接产量"] == 13 and q03["合并后产量"] == 13,
                f"当前班 R03 产量 = {q03['本班直接产量']}（应 13），产线可继续")
        r.check(q01["merge"] is not None and q02["merge"] is not None
                and q01["merge"]["merge_id"] == q02["merge"]["merge_id"],
                "R01/R02 两个原班单号解析到同一条撤销合并记录")

        print("\n  -- 装卷后续写报件 6 件（应分配序号 13，归当前班 R03）--")
        rep = c.post("/api/report", {"qty": 6, "ref": "after-repair-continue"})
        r.check(rep.get("ok") and rep["seq"] == 13 and rep["shift_no"] == "R03"
                and rep["wal_bytes"] > 0,
                f"续写报件确认：seq={rep.get('seq')} 归 {rep.get('shift_no')} "
                f"实际写 WAL {rep.get('wal_bytes')} B")
        q03 = c.get("/api/shifts/R03")["shift"]
        r.check(q03["本班直接产量"] == 19 and q03["piece_entries"] == 4,
                f"续写后 R03 = 13+6 = {q03['本班直接产量']}、{q03['piece_entries']} 条条目（应 19/4）")
    finally:
        stop_server(proc)

    print("\n  -- 重启装卷服务（同一数据目录）：新报件必须仍在 --")
    proc2 = start_server(data_dir, port, log_path)
    try:
        c2 = wait_health(proc2, base, log_path)
        st2 = c2.get("/api/stats")
        r.check(st2["seq"] == 13 and st2["recovery"]["valid_frames"] == 13,
                f"重启后 WAL 回放 13 帧、序号 13（实际 {st2['recovery']['valid_frames']} 帧 / seq {st2['seq']}）")
        q03b = c2.get("/api/shifts/R03")["shift"]
        r.check(q03b["本班直接产量"] == 19 and q03b["piece_entries"] == 4,
                f"重启后续写的 6 件仍在：R03={q03b['本班直接产量']}、{q03b['piece_entries']} 条")
        q01b = c2.get("/api/shifts/R01")["shift"]
        q02b = c2.get("/api/shifts/R02")["shift"]
        r.check(q01b["合并后产量"] == 25 and q02b["合并后产量"] == 25,
                "重启后原撤销合并结果仍有效（R01/R02 合并产量均 25）")
        r.check(c2.get("/api/health")["ok"] is True, "重启后健康检查正常")
    finally:
        stop_server(proc2)


# ---------------------------------------------------------------------------
# 编排
# ---------------------------------------------------------------------------
def cmd_local(args: argparse.Namespace) -> int:
    workdir = os.path.abspath(args.workdir or os.path.join(REPO_ROOT, ".sample-run", "repair"))
    os.makedirs(workdir, exist_ok=True)
    print(f"坏盘修复样例工作目录: {workdir}")
    print("（fixtures/ 为生成的两份副本；restored-volume/wal.log 为下载装卷档）")

    try:
        import flask  # noqa: F401
    except ImportError:
        print("\n[ERROR] 当前 Python 解释器没有安装 Flask，无法启动真实服务子进程。")
        print("        请改用 ./samples/repair_demo.sh（会自动创建 .venv 并安装依赖），")
        print("        或用 .venv/bin/python samples/repair_demo.py local")
        return 127

    src = build_source_wal(workdir)
    print(f"源产线 WAL 已用真实 Store 生成：{src['wal']}（{len(src['raw'])} B / {LAST_SEQ} 帧）")
    paths = build_fixtures(workdir, src)
    print("副本样例已生成：")
    for key in ("complement_a", "complement_b", "conflict_a", "conflict_b",
                "missing_a", "replay_a"):
        print(f"  - {key}: {paths[key]}（{os.path.getsize(paths[key])} B）")

    total_fail = 0
    restored_wal: str | None = None

    # 阶段 1：修复服务（即“原网页”，挂全新空数据目录）
    svc_dir = os.path.join(workdir, "repair-svc-data")
    shutil.rmtree(svc_dir, ignore_errors=True)
    os.makedirs(svc_dir, exist_ok=True)
    port = free_port()
    log_path = os.path.join(workdir, "repair-server.log")
    proc = start_server(svc_dir, port, log_path)
    try:
        c = wait_health(proc, f"http://127.0.0.1:{port}", log_path)
        r1 = Reporter("样例 C/D-HTTP：双副本互补成功 + 末号冲突/缺号/回放拒绝（真实 Flask + multipart）")
        try:
            restored_wal = run_repair_http_suite(f"http://127.0.0.1:{port}", paths, workdir, r1)
            st = c.get("/api/stats")
            r1.check(st["seq"] == 0 and st["shift_count"] == 0 and st["wal_size_bytes"] == 0,
                     "修复服务自身数据卷的 wal.log 仍为空：修复只写临时档，不碰在线数据卷")
        except Exception as exc:  # noqa: BLE001
            print(f"[ERROR] HTTP 修复套件编排失败: {exc}")
            import traceback
            traceback.print_exc()
            print("---- repair server log tail ----")
            try:
                print(open(log_path, "rb").read()[-2000:].decode("utf-8", "replace"))
            except OSError:
                pass
            total_fail += 1
        if not r1.finish():
            total_fail += len(r1.failures)
    finally:
        stop_server(proc)

    # 阶段 2：下载档装空卷 → 核对 → 续写 → 重启持久
    if restored_wal and total_fail == 0:
        r2 = Reporter("样例 C-装卷：下载 wal.log 放入空卷启动 → 原班号/撤销核对 → 续写 → 重启持久")
        try:
            run_mount_continue(restored_wal, workdir, r2)
        except Exception as exc:  # noqa: BLE001
            print(f"[ERROR] 装卷续写编排失败: {exc}")
            import traceback
            traceback.print_exc()
            total_fail += 1
        if not r2.finish():
            total_fail += len(r2.failures)

    print(f"\n{'=' * 72}")
    if total_fail == 0:
        print("REPAIR SAMPLE DEMO OK：副本互补恢复、装卷续写与重启持久、末号冲突等拒绝全部核对通过。")
        print(f"可检查产物：{workdir}/fixtures（两套副本）、{workdir}/restored-volume/wal.log（恢复档）")
        return 0
    print(f"REPAIR SAMPLE DEMO FAILED：累计失败 {total_fail} 项")
    return 1


def cmd_remote(args: argparse.Namespace) -> int:
    workdir = os.path.abspath(args.workdir or os.path.join(REPO_ROOT, ".sample-run", "repair-remote"))
    os.makedirs(workdir, exist_ok=True)
    print(f"远程修复核对工作目录: {workdir}；目标 {args.base_url}")
    src = build_source_wal(workdir)
    paths = build_fixtures(workdir, src)
    r = Reporter(f"Docker/远程修复核对 @ {args.base_url}（互补 + 末号冲突 + 缺号 + 回放）")
    failed = 0
    try:
        run_repair_http_suite(args.base_url.rstrip("/"), paths, workdir, r)
    except Exception as exc:  # noqa: BLE001
        print(f"[ERROR] 远程修复核对失败: {exc}")
        import traceback
        traceback.print_exc()
        failed += 1
    if not r.finish():
        failed += len(r.failures)
    restored = os.path.join(workdir, "restored-volume", "wal.log")
    if os.path.isfile(restored):
        print(f"互补成功的恢复档已下载到: {restored}")
        print("在 Docker 中装卷续写可参考：")
        print("  docker volume create piece-repair-restored")
        print("  docker run --rm -d --name piece-repair-restore -p 8001:8000 "
              "-v piece-repair-restored:/data -v <restored>/wal.log:/seed/wal.log:ro "
              "piece-line-wal:latest sh -c 'cp /seed/wal.log /data/wal.log && python -m app'")
    return 0 if failed == 0 else 1


def main() -> int:
    parser = argparse.ArgumentParser(description="坏盘双副本 WAL 修复本地样例")
    sub = parser.add_subparsers(dest="command", required=True)

    p_local = sub.add_parser("local", help="本机自启真实 Flask 服务跑完整修复+装卷续写")
    p_local.add_argument("--workdir", default=os.path.join(REPO_ROOT, ".sample-run", "repair"))
    p_local.set_defaults(func=cmd_local)

    p_remote = sub.add_parser("remote", help="对已运行的服务（Compose/本机）跑修复 HTTP 套件")
    p_remote.add_argument("--base-url", default="http://127.0.0.1:8000")
    p_remote.add_argument("--workdir", default=os.path.join(REPO_ROOT, ".sample-run", "repair-remote"))
    p_remote.set_defaults(func=cmd_remote)

    args = parser.parse_args()
    return args.func(args)


if __name__ == "__main__":
    raise SystemExit(main())
