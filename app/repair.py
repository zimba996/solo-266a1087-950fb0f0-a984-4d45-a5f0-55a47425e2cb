"""坏盘双副本 WAL 修复（不依赖 Flask，可被 Web 层与 tests/ 直接调用）。

场景：计件机坏盘后，维修员手上有这条产线的**两份旧 ``wal.log`` 副本**，
并知道**最后一张成功回执的序号** ``last_seq``。修复规则（与需求逐条对应）：

1. 恢复档只包含序号 ``1..last_seq`` 的记录，且必须逐号齐全；
2. 每个序号可以取任一副本中的**有效帧**（帧完整、CRC32 正确、JSON 可解析、
   内含正整数 ``seq``）；两份副本都有效且内容一致时视为同源；
3. 副本允许存在：
   - 中段 CRC 校验失败的坏帧——帧头 magic/长度字段仍完好，按长度跳过整帧
     （该序号在本副本中不可用，可由另一副本互补）；
   - 文件末尾被截断的末帧（帧头/body 读不全）——扫描在该处停止；
   - 帧头损坏等极端情况——尝试向后搜索下一个 ``PWAL`` 魔数重新同步；
4. 按序号升序做选择与**回放校验**（复用 :func:`app.store.apply_record`），
   遇到以下任一情况立即抛出 :class:`RepairProblem`，并给出**首个问题序号**，
   本次不生成、不提供下载：
   - ``missing_seq``：该序号在两份副本中都没有有效记录（缺号）；
   - ``content_conflict``：两份副本对同一序号都有有效记录，但记录内容不一致
     （同号异文，例如末号产量被改）；
   - ``replay_error``：选出的记录按原状态机回放失败（典型：PIECE 找不到所属
     班单、MERGE 引用不存在班号、未知记录类型）；
   - 同一份副本内同序号多条有效记录且内容不一致，也按冲突处理。

成功后把每个选中的记录用标准帧格式**重新编码**，顺序写入一个临时目录下的
``wal.log``（逐次 ``os.write`` 累计实际写入字节并 fsync）。该文件与
:mod:`app.wal` 的帧格式完全一致：下载后放入空数据卷挂载到 ``/data``，
服务启动即按原班号恢复产量与撤销结果，新报件序号从 ``last_seq+1`` 续写，
重启后仍然保留。

字节统计：
- ``read_bytes_*``：扫描两份副本时消费的字节数（即上传文件的实际字节数）；
- ``written_bytes``：向临时 ``wal.log`` 执行 ``os.write`` 返回值累计
  （含帧头/JSON/CRC，通常等于临时文件大小）。
"""

from __future__ import annotations

import json
import os
import secrets
import struct
import tempfile
import zlib
from dataclasses import dataclass, field
from typing import Any, Callable

from .store import StoreError, apply_record, fresh_state
from .wal import CRC_LEN, HEADER_LEN, MAGIC, MAX_BODY_LEN, encode_frame

DEFAULT_STAGING_SUBDIR = "piece-wal-repair"
MAX_LAST_SEQ = 10_000_000


class RepairError(StoreError):
    """修复流程的基础错误（HTTP 层按 ``status_code`` 映射）。"""

    status_code = 400

    def __init__(self, message: str, *, first_problem_seq: int | None = None,
                 kind: str = "repair_error", details: dict[str, Any] | None = None):
        super().__init__(message)
        self.first_problem_seq = first_problem_seq
        self.kind = kind
        self.details = details or {}


class RepairInputError(RepairError):
    """上传内容 / 末号参数不合法。"""

    status_code = 400


class RepairProblem(RepairError):
    """双副本核对未通过：缺号 / 同号冲突 / 回放错误。本次不产出下载档。"""

    status_code = 422


class RepairMissingSeq(RepairProblem):
    status_code = 422

    def __init__(self, seq: int, message: str, details: dict[str, Any] | None = None):
        super().__init__(message, first_problem_seq=seq, kind="missing_seq", details=details)


class RepairConflict(RepairProblem):
    status_code = 409

    def __init__(self, seq: int, message: str, details: dict[str, Any] | None = None):
        super().__init__(message, first_problem_seq=seq, kind="content_conflict", details=details)


class RepairReplayError(RepairProblem):
    status_code = 422

    def __init__(self, seq: int, message: str, details: dict[str, Any] | None = None):
        super().__init__(message, first_problem_seq=seq, kind="replay_error", details=details)


def default_staging_root() -> str:
    """修复档临时根目录；可用环境变量 ``REPAIR_STAGING_DIR`` 覆盖。"""
    return os.environ.get("REPAIR_STAGING_DIR") or os.path.join(
        tempfile.gettempdir(), DEFAULT_STAGING_SUBDIR)


def validate_last_seq(value: Any) -> int:
    """把表单/JSON 传入的末号严格解析为正整数。"""
    if isinstance(value, bool):
        raise RepairInputError("最后一张成功回执的序号必须是正整数")
    if isinstance(value, int):
        n = value
    elif isinstance(value, str) and value.strip().isdigit():
        n = int(value.strip())
    elif isinstance(value, float) and value.is_integer():
        n = int(value)
    else:
        raise RepairInputError("请填写最后一张成功回执的序号（正整数，如 12）")
    if n < 1:
        raise RepairInputError("最后一张成功回执的序号必须 ≥ 1")
    if n > MAX_LAST_SEQ:
        raise RepairInputError(f"末号过大（上限 {MAX_LAST_SEQ}），请核对回执序号")
    return n


def canonical_record(rec: dict[str, Any]) -> str:
    """记录内容的规范化 JSON（键排序、无多余空白），用于同号一致性比较。"""
    return json.dumps(rec, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def record_diff(a: dict[str, Any], b: dict[str, Any]) -> list[dict[str, Any]]:
    """列出两条同序号记录中值不一致的字段（仅用于错误提示）。"""
    diffs: list[dict[str, Any]] = []
    for key in sorted(set(a) | set(b)):
        if a.get(key) != b.get(key):
            diffs.append({"field": key, "copy_a": a.get(key), "copy_b": b.get(key)})
    return diffs


@dataclass
class CopyScan:
    """单份副本的扫描结果。"""

    name: str
    size: int = 0
    read_bytes: int = 0
    # seq -> 该副本中该序号的所有“有效帧”记录（正常每号至多一条）
    valid: dict[int, list[dict[str, Any]]] = field(default_factory=dict)
    valid_frame_count: int = 0
    bad_crc_frames: list[dict[str, Any]] = field(default_factory=list)
    bad_json_frames: list[dict[str, Any]] = field(default_factory=list)
    truncated_tail_bytes: int = 0
    truncated_frames: list[dict[str, Any]] = field(default_factory=list)
    resyncs: int = 0
    events: list[dict[str, Any]] = field(default_factory=list)

    def valid_seqs(self) -> list[int]:
        return sorted(self.valid)

    def to_dict(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "size_bytes": self.size,
            "read_bytes": self.read_bytes,
            "valid_frame_count": self.valid_frame_count,
            "valid_seqs": self.valid_seqs(),
            "bad_crc_frame_count": len(self.bad_crc_frames),
            "bad_crc_frames": self.bad_crc_frames[:20],
            "bad_json_frame_count": len(self.bad_json_frames),
            "truncated_tail_bytes": self.truncated_tail_bytes,
            "truncated_frames": self.truncated_frames[:10],
            "resync_count": self.resyncs,
            "events": self.events[:30],
        }


def scan_copy(data: bytes, name: str = "copy") -> CopyScan:
    """健壮扫描一份副本。

    依据帧头中的 ``body_len`` 逐帧推进：CRC 失败的完整帧按长度跳过
    （题设保证中段帧头/长度完好）；短读的末帧记为截断并停止；
    帧头 magic/长度非法时尝试搜索下一个魔数重新同步。
    只有“完整 + CRC 正确 + JSON 合法 + 含整数 seq”的帧进入 ``valid``。
    """
    scan = CopyScan(name=name, size=len(data), read_bytes=len(data))
    n = len(data)
    off = 0

    while off < n:
        if n - off < HEADER_LEN:
            tail = n - off
            scan.truncated_tail_bytes += tail
            scan.truncated_frames.append(
                {"offset": off, "reason": "partial_header", "available_bytes": tail})
            scan.events.append({"type": "truncated_header", "offset": off, "bytes": tail})
            break

        header = data[off:off + HEADER_LEN]
        magic, body_len = struct.unpack(">4sI", header)

        if magic != MAGIC or body_len < CRC_LEN or body_len > MAX_BODY_LEN:
            # 帧头已不可信：尝试在后续字节中重新找到帧魔数。
            next_magic = data.find(MAGIC, off + 1)
            if next_magic < 0:
                tail = n - off
                scan.truncated_tail_bytes += tail
                scan.events.append(
                    {"type": "bad_header_no_resync", "offset": off,
                     "magic": magic.decode("latin-1", "replace"),
                     "body_len": body_len if isinstance(body_len, int) else None,
                     "bytes": tail})
                break
            skipped = next_magic - off
            scan.resyncs += 1
            scan.events.append({"type": "resync", "offset": off,
                                "next_offset": next_magic, "skipped_bytes": skipped})
            off = next_magic
            continue

        frame_total = HEADER_LEN + body_len
        if off + frame_total > n:
            # 声明长度超过剩余字节：截断的末帧（可能连 body 都没写全）。
            available = n - off
            scan.truncated_tail_bytes += available
            scan.truncated_frames.append({
                "offset": off, "reason": "truncated_frame",
                "declared_frame_bytes": frame_total,
                "declared_body_len": body_len,
                "available_bytes": available,
            })
            scan.events.append({"type": "truncated_frame", "offset": off,
                                "declared_frame_bytes": frame_total,
                                "available_bytes": available})
            break

        frame_end = off + frame_total
        body = data[off + HEADER_LEN:frame_end]
        payload = body[:-CRC_LEN]
        (crc_stored,) = struct.unpack(">I", body[-CRC_LEN:])
        crc_calc = zlib.crc32(header + payload) & 0xFFFFFFFF

        if crc_stored != crc_calc:
            # 完整但校验失败的坏帧：本副本中该序号不可用；帧头/长度完好，
            # 直接按 frame_total 跳到下一帧，不影响中段后续帧的读取。
            seq_guess = None
            try:
                guess = json.loads(payload.decode("utf-8"))
                if isinstance(guess, dict) and isinstance(guess.get("seq"), int):
                    seq_guess = int(guess["seq"])
            except (UnicodeDecodeError, json.JSONDecodeError, ValueError):
                pass
            scan.bad_crc_frames.append({
                "offset": off, "frame_bytes": frame_total,
                "seq_guess": seq_guess,
                "crc_stored": crc_stored, "crc_calculated": crc_calc,
            })
            scan.events.append({"type": "bad_crc", "offset": off,
                                "frame_bytes": frame_total, "seq_guess": seq_guess})
            off = frame_end
            continue

        try:
            record = json.loads(payload.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            scan.bad_json_frames.append({"offset": off, "frame_bytes": frame_total,
                                         "error": str(exc)})
            scan.events.append({"type": "bad_json", "offset": off, "frame_bytes": frame_total})
            off = frame_end
            continue

        if not isinstance(record, dict) or not isinstance(record.get("seq"), int) \
                or isinstance(record.get("seq"), bool):
            scan.bad_json_frames.append({"offset": off, "frame_bytes": frame_total,
                                         "error": "record missing integer seq"})
            scan.events.append({"type": "bad_record", "offset": off, "frame_bytes": frame_total})
            off = frame_end
            continue

        seq = int(record["seq"])
        scan.valid.setdefault(seq, []).append(record)
        scan.valid_frame_count += 1
        off = frame_end

    return scan


def _copy_record_for_seq(scan: CopyScan, seq: int, label: str) -> dict[str, Any] | None:
    """取某副本中某序号的有效记录；同副本内同号异文按冲突处理。"""
    records = scan.valid.get(seq) or []
    if not records:
        return None
    first = records[0]
    for other in records[1:]:
        if canonical_record(other) != canonical_record(first):
            raise RepairConflict(
                seq,
                f"副本 {label} 内部序号 {seq} 出现两条内容不一致的有效记录",
                {"scope": f"copy_{label.lower()}", "differences": record_diff(first, other)},
            )
    return first


@dataclass
class RepairResult:
    token: str
    output_path: str
    last_seq: int
    frames_written: int
    read_bytes_a: int
    read_bytes_b: int
    written_bytes: int
    tmp_file_size: int
    sources: list[dict[str, Any]]
    scan_a: CopyScan
    scan_b: CopyScan
    replay: dict[str, Any]

    @property
    def read_bytes_total(self) -> int:
        return self.read_bytes_a + self.read_bytes_b

    def to_dict(self) -> dict[str, Any]:
        return {
            "token": self.token,
            "last_seq": self.last_seq,
            "frames_written": self.frames_written,
            "read_bytes_a": self.read_bytes_a,
            "read_bytes_b": self.read_bytes_b,
            "read_bytes_total": self.read_bytes_total,
            "written_bytes": self.written_bytes,
            "tmp_file_size": self.tmp_file_size,
            "sources": self.sources,
            "scan_a": self.scan_a.to_dict(),
            "scan_b": self.scan_b.to_dict(),
            "replay": self.replay,
        }


def _write_counted(path: str, frames: list[bytes]) -> tuple[int, int]:
    """把帧依次写入临时文件；返回 (os.write 累计字节, 文件大小)。"""
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o644)
    written = 0
    try:
        for frame in frames:
            view = memoryview(frame)
            while len(view) > 0:
                n = os.write(fd, view)
                if n <= 0:
                    raise RepairError("临时 WAL 写入返回 0 字节")
                written += n
                view = view[n:]
        os.fsync(fd)
    finally:
        os.close(fd)
    return written, os.path.getsize(path)


def repair_from_copies(
    copy_a: bytes,
    copy_b: bytes,
    last_seq: int | str,
    *,
    staging_root: str | None = None,
    token: str | None = None,
) -> RepairResult:
    """核对两份副本并生成修复档。任何核对失败都抛 :class:`RepairProblem`。

    成功时在 ``<staging_root>/<token>/wal.log`` 写出标准格式恢复档并返回
    :class:`RepairResult`（含字节统计与逐号来源）。
    """
    last = validate_last_seq(last_seq)
    if not isinstance(copy_a, (bytes, bytearray)) or not isinstance(copy_b, (bytes, bytearray)):
        raise RepairInputError("两份副本内容必须是字节数据")
    copy_a = bytes(copy_a)
    copy_b = bytes(copy_b)
    if not copy_a:
        raise RepairInputError("副本 A 为空文件")
    if not copy_b:
        raise RepairInputError("副本 B 为空文件")

    scan_a = scan_copy(copy_a, "copy_a")
    scan_b = scan_copy(copy_b, "copy_b")

    # 按序号升序：选记录 -> 冲突/缺号判定 -> 立即回放，保证报出的是“首个问题序号”。
    state = fresh_state()
    chosen: list[dict[str, Any]] = []
    sources: list[dict[str, Any]] = []

    for seq in range(1, last + 1):
        rec_a = _copy_record_for_seq(scan_a, seq, "A")
        rec_b = _copy_record_for_seq(scan_b, seq, "B")

        if rec_a is None and rec_b is None:
            raise RepairMissingSeq(
                seq,
                f"第 {seq} 号记录在两份副本中都没有可用的有效帧（可能该帧在两份副本中"
                "均为坏帧或被截断），无法逐号恢复；请核对回执序号或补充副本",
                {"valid_seqs_a": scan_a.valid_seqs(), "valid_seqs_b": scan_b.valid_seqs(),
                 "bad_crc_seqs_a": [f.get("seq_guess") for f in scan_a.bad_crc_frames],
                 "bad_crc_seqs_b": [f.get("seq_guess") for f in scan_b.bad_crc_frames]},
            )

        if rec_a is not None and rec_b is not None and canonical_record(rec_a) != canonical_record(rec_b):
            diffs = record_diff(rec_a, rec_b)
            fields = "、".join(d["field"] for d in diffs) or "记录内容"
            raise RepairConflict(
                seq,
                f"第 {seq} 号记录在两份副本中的有效内容不一致（差异字段：{fields}）；"
                "同号记录必须来自同一次确认，拒绝猜测取舍，本次不提供下载",
                {"differences": diffs,
                 "record_type": rec_a.get("type"),
                 "copy_a_record": rec_a, "copy_b_record": rec_b},
            )

        rec = rec_a if rec_a is not None else rec_b
        source = "both" if (rec_a is not None and rec_b is not None) else (
            "a" if rec_a is not None else "b")

        try:
            apply_record(state, rec)
        except StoreError as exc:
            raise RepairReplayError(
                seq,
                f"第 {seq} 号记录（{rec.get('type')}）回放失败：{exc}；"
                "恢复序列在该序号处不成立，本次不提供下载",
                {"record": rec, "record_type": rec.get("type"), "reason": str(exc)},
            ) from exc

        chosen.append(rec)
        sources.append({
            "seq": seq,
            "type": rec.get("type"),
            "source": source,            # both / a / b
            "in_copy_a": rec_a is not None,
            "in_copy_b": rec_b is not None,
        })

    # 全部序号核对 + 回放通过：编码为干净的标准帧并写入临时文件。
    root = staging_root or default_staging_root()
    os.makedirs(root, exist_ok=True)
    repair_token = token or secrets.token_hex(16)
    if not isinstance(repair_token, str) or not repair_token.replace("-", "").isalnum():
        raise RepairInputError("内部修复令牌非法")
    out_dir = os.path.join(root, repair_token)
    try:
        os.makedirs(out_dir, exist_ok=False)
    except FileExistsError:
        raise RepairError("修复临时目录令牌冲突，请重试") from None
    out_path = os.path.join(out_dir, "wal.log")

    frames = [encode_frame(rec) for rec in chosen]
    written, file_size = _write_counted(out_path, frames)

    # 写出后自检：临时档必须能被同一套帧扫描完整读回 last 条且序号齐全。
    verify = scan_copy(open(out_path, "rb").read(), "repaired")
    if verify.valid_frame_count != last or verify.valid_seqs() != list(range(1, last + 1)):
        raise RepairError(
            f"恢复档自检失败：期望 {last} 条连续序号，实际有效帧 {verify.valid_frame_count}")

    replay_summary = {
        "seq": state["seq"],
        "active": state["active"],
        "shift_count": len(state["shifts"]),
        "boundary_count": len(state["boundaries"]),
        "merge_count": len(state["merges"]),
        "shifts": [
            {"shift_no": no, "own_output": s["total"], "merged_into": s.get("merged_into")}
            for no, s in state["shifts"].items()
        ],
        "merges": [
            {"merge_id": m["id"], "boundary_id": m["boundary_id"],
             "front": m["front"], "back": m["back"], "seq": m["seq"]}
            for m in sorted(state["merges"].values(), key=lambda m: m["seq"])
        ],
    }

    return RepairResult(
        token=repair_token,
        output_path=out_path,
        last_seq=last,
        frames_written=len(frames),
        read_bytes_a=scan_a.read_bytes,
        read_bytes_b=scan_b.read_bytes,
        written_bytes=written,
        tmp_file_size=file_size,
        sources=sources,
        scan_a=scan_a,
        scan_b=scan_b,
        replay=replay_summary,
    )
