"""Flask 应用：单线计件页与 JSON API。

页面（``GET /``）提供：报件数、开首班/换班、按班号查产量、
按误开班号撤销误换班、WAL 字节与恢复字节展示、写入流水，
以及仅在 ``FAULT_INJECTION=1`` 时出现的“半写强退”复现按钮。

坏盘修复（``/api/repair/*``）：维修员在同一页面上传两份旧 ``wal.log``
副本并填写最后一张成功回执序号，服务端逐号互补核对、回放校验，
成功后给出可下载的标准恢复档 ``wal.log``；缺号/同号冲突/回放错误时
返回首个问题序号且不提供下载。
"""

from __future__ import annotations

import os
import re
from typing import Any

from flask import Flask, jsonify, render_template, request, send_file

from .repair import (
    RepairInputError,
    default_staging_root,
    repair_from_copies,
)
from .store import Conflict, NotFound, Store, StoreError

# 两份副本均为小体积 WAL（样例/单线场景远小于此）；限制整个 multipart 请求。
MAX_UPLOAD_BYTES = 128 * 1024 * 1024
REPAIR_TOKEN_RE = re.compile(r"^[0-9a-f]{32}$")


def _payload() -> dict[str, Any]:
    if request.is_json:
        data = request.get_json(silent=True)
        return data if isinstance(data, dict) else {}
    if request.form:
        return request.form.to_dict()
    # 兼容 text/plain / 无 content-type 的 JSON 体
    raw = request.get_data(as_text=True)
    if raw:
        import json
        try:
            data = json.loads(raw)
            return data if isinstance(data, dict) else {}
        except json.JSONDecodeError:
            return {}
    return {}


def create_app(data_dir: str | None = None, fault_injection: bool | None = None) -> Flask:
    app = Flask(__name__)
    app.json.ensure_ascii = False  # 中文键/值直接输出 UTF-8

    if data_dir is None:
        data_dir = os.environ.get("DATA_DIR") or os.path.join(os.getcwd(), "data")
    if fault_injection is None:
        fault_injection = os.environ.get("FAULT_INJECTION", "").strip().lower() in {
            "1", "true", "yes", "on"
        }

    store = Store(data_dir, fault_injection=fault_injection)
    app.extensions["piece_store"] = store
    app.config["MAX_CONTENT_LENGTH"] = MAX_UPLOAD_BYTES

    def store_of() -> Store:
        return app.extensions["piece_store"]

    @app.errorhandler(StoreError)
    def handle_store_error(exc: StoreError):
        error: dict[str, Any] = {
            "code": type(exc).__name__,
            "status": exc.status_code,
            "message": str(exc),
        }
        # 坏盘修复错误携带“首个问题序号”等结构化定位信息，页面/样例直接展示。
        first_seq = getattr(exc, "first_problem_seq", None)
        if first_seq is not None:
            error["first_problem_seq"] = first_seq
            error["problem_kind"] = getattr(exc, "kind", "repair_error")
            if getattr(exc, "details", None):
                error["details"] = exc.details
        return jsonify({"ok": False, "error": error}), exc.status_code

    @app.errorhandler(413)
    def handle_413(exc):
        return jsonify({"ok": False, "error": {
            "code": "PayloadTooLarge", "status": 413,
            "message": f"上传内容过大：两份副本合计上限 {MAX_UPLOAD_BYTES // 1024 // 1024} MiB"}}), 413

    @app.errorhandler(404)
    def handle_404(exc):
        if request.path.startswith("/api/"):
            return jsonify({"ok": False, "error": {"code": "NotFound",
                                                   "message": "接口或资源不存在"}}), 404
        return render_template("index.html"), 404

    @app.get("/")
    def index():
        return render_template("index.html")

    @app.get("/api/health")
    def health():
        s = store_of()
        return jsonify({
            "ok": True,
            "service": "single-line-piece-wal",
            "pid": os.getpid(),
            "data_dir": s.data_dir,
            "wal_path": s.wal_path,
            "wal_size_bytes": s.wal.file_size(),
            "fault_injection": s.fault_injection,
            "active": s.state["active"],
            "recovery_read_bytes": s.recovery.read_bytes,
        })

    @app.get("/api/stats")
    def api_stats():
        return jsonify(store_of().stats())

    @app.get("/api/state")
    def api_state():
        return jsonify(store_of().snapshot())

    @app.get("/api/shifts")
    def api_shifts():
        no = request.args.get("shift_no") or request.args.get("no")
        if no:
            view = store_of().shift_view(no)
            if view is None:
                raise NotFound(f"查无此班号: {no}")
            return jsonify({"ok": True, "shift": view})
        return jsonify({"ok": True, "shifts": store_of().list_shifts()})

    @app.get("/api/shifts/<path:shift_no>")
    def api_shift_detail(shift_no: str):
        view = store_of().shift_view(shift_no)
        if view is None:
            raise NotFound(f"查无此班号: {shift_no}")
        return jsonify({"ok": True, "shift": view})

    @app.get("/api/merges")
    def api_merges():
        return jsonify({"ok": True, "merges": store_of().list_merges()})

    @app.post("/api/open")
    def api_open():
        p = _payload()
        result = store_of().open_shift(p.get("shift_no") or p.get("班号"), p.get("note"))
        return jsonify(result), 201

    @app.post("/api/report")
    def api_report():
        p = _payload()
        result = store_of().report(p.get("qty") if p.get("qty") is not None else p.get("件数"),
                                   p.get("ref"))
        return jsonify(result), 201

    @app.post("/api/change")
    @app.post("/api/change-shift")
    def api_change():
        p = _payload()
        new_no = p.get("new_shift_no") or p.get("shift_no") or p.get("新班号")
        result = store_of().change_shift(new_no, p.get("note"))
        return jsonify(result), 201

    @app.post("/api/undo")
    def api_undo():
        p = _payload()
        target = p.get("shift_no") or p.get("target_shift_no") or p.get("误开班号") or p.get("班号")
        result = store_of().undo_accidental_change(target)
        return jsonify(result), 200 if result.get("idempotent") else 201

    @app.post("/api/debug/crash-half-undo")
    def api_debug_crash():
        p = _payload()
        target = p.get("shift_no") or p.get("target_shift_no") or p.get("误开班号")
        # 该调用不会返回：服务在半笔写入后被 SIGKILL。
        store_of().debug_crash_half_undo(target)
        return jsonify({"ok": True}), 200  # pragma: no cover

    # ------------------------------------------------------------------
    # 坏盘双副本修复：上传两份旧 wal.log + 末号 -> 核对/回放 -> 下载恢复档
    # ------------------------------------------------------------------
    def _read_upload_counted(file_storage) -> tuple[bytes, int]:
        """分块读取上传文件并累计实际读取字节（页面展示“累计读取字节数”）。"""
        buf = bytearray()
        total = 0
        while True:
            chunk = file_storage.read(65536)
            if not chunk:
                break
            buf.extend(chunk)
            total += len(chunk)
        return bytes(buf), total

    @app.post("/api/repair/recover")
    def api_repair_recover():
        last_raw = request.form.get("last_seq") or request.form.get("lastSeq") \
            or request.form.get("最后成功回执序号") or ""
        try:
            last_seq = int(str(last_raw).strip())
        except (TypeError, ValueError):
            raise RepairInputError("请填写最后一张成功回执的序号（正整数，如 12）")

        file_a = request.files.get("copy_a") or request.files.get("copyA") or request.files.get("a")
        file_b = request.files.get("copy_b") or request.files.get("copyB") or request.files.get("b")
        if file_a is None or not (file_a.filename or "").strip():
            raise RepairInputError("请上传第一份旧 wal.log 副本（副本 A）")
        if file_b is None or not (file_b.filename or "").strip():
            raise RepairInputError("请上传第二份旧 wal.log 副本（副本 B）")

        data_a, read_a = _read_upload_counted(file_a)
        data_b, read_b = _read_upload_counted(file_b)
        if not data_a:
            raise RepairInputError("副本 A 是空文件，无法参与修复")
        if not data_b:
            raise RepairInputError("副本 B 是空文件，无法参与修复")

        # 核心核对/选择/回放/写临时档全部在 app.repair 中完成；
        # 失败抛 RepairProblem（带首个问题序号），此时不会产生可下载令牌。
        result = repair_from_copies(data_a, data_b, last_seq)
        return jsonify({
            "ok": True,
            "repair_id": result.token,
            "download_url": f"/api/repair/download/{result.token}",
            "upload_read_bytes": {"copy_a": read_a, "copy_b": read_b, "total": read_a + read_b},
            **result.to_dict(),
        }), 200

    @app.get("/api/repair/download/<token>")
    def api_repair_download(token: str):
        if not REPAIR_TOKEN_RE.match(token or ""):
            raise NotFound("修复档令牌不存在或已失效")
        root = os.path.abspath(default_staging_root())
        path = os.path.abspath(os.path.join(root, token, "wal.log"))
        # 防路径穿越：下载文件必须位于本次修复的临时根目录之内。
        if os.path.commonpath([root, path]) != root or not os.path.isfile(path):
            raise NotFound("修复档不存在或临时文件已被清理；请重新上传两份副本发起修复")
        return send_file(
            path, as_attachment=True, download_name="wal.log",
            mimetype="application/octet-stream",
        )

    return app
