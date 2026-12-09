/* 单线计件页前端：所有写操作都走 JSON API；字节数直接展示服务端返回的实际写入值。 */
(function () {
  "use strict";

  const $ = (sel, root) => (root || document).querySelector(sel);

  function fmtBytes(n) {
    if (n === null || n === undefined || Number.isNaN(n)) return "—";
    if (n < 1024) return n + " B";
    if (n < 1024 * 1024) return (n / 1024).toFixed(2) + " KiB";
    return (n / (1024 * 1024)).toFixed(2) + " MiB";
  }
  function fmtInt(n) {
    if (n === null || n === undefined) return "—";
    return Number(n).toLocaleString("zh-CN");
  }
  function fmtTime(iso) {
    if (!iso) return "—";
    const d = new Date(iso);
    if (Number.isNaN(d.getTime())) return iso;
    return d.toLocaleTimeString("zh-CN", { hour12: false });
  }

  function toast(message, kind) {
    const host = $("#toast-host");
    const node = document.createElement("div");
    node.className = "toast toast-" + (kind || "ok");
    node.textContent = message;
    host.appendChild(node);
    setTimeout(() => { node.style.opacity = "0"; node.style.transition = "opacity .3s"; }, 4200);
    setTimeout(() => node.remove(), 4600);
  }

  async function api(path, options) {
    const opts = Object.assign({ headers: {} }, options || {});
    if (opts.body && typeof opts.body !== "string") {
      opts.headers["Content-Type"] = "application/json";
      opts.body = JSON.stringify(opts.body);
    }
    const resp = await fetch(path, opts);
    let data = null;
    try { data = await resp.json(); } catch (e) { /* 非 JSON */ }
    if (!resp.ok || (data && data.ok === false)) {
      const msg = (data && data.error && data.error.message) || ("请求失败 HTTP " + resp.status);
      const err = new Error(msg);
      err.data = data;
      err.status = resp.status;
      throw err;
    }
    return data;
  }

  function setResult(box, kind, htmlNodes) {
    box.className = "form-result " + (kind === "ok" ? "result-ok" : kind === "warn" ? "result-warn" : "result-err");
    box.textContent = "";
    if (typeof htmlNodes === "string") box.textContent = htmlNodes;
    else if (Array.isArray(htmlNodes)) htmlNodes.forEach((n) => box.appendChild(n));
    else if (htmlNodes) box.appendChild(htmlNodes);
  }

  function badge(status) {
    const b = document.createElement("span");
    let cls = "badge badge-history";
    if (status === "当前班") cls = "badge badge-current";
    else if (String(status).indexOf("已并入") === 0) cls = "badge badge-merged";
    b.className = cls;
    b.textContent = status;
    return b;
  }

  // --------------------------------------------------------------- 渲染
  function renderStats(stats) {
    $("#active-no").textContent = stats.active || "（尚未开班）";
    $("#wal-path").textContent = "WAL：" + stats.wal_path;
    $("#pid-line").textContent = "pid " + stats.pid;

    const healthPill = $("#health-pill");
    healthPill.className = "pill pill-ok";
    healthPill.textContent = "服务正常 · 已连接";

    const rec = stats.recovery || {};
    $("#recovery-read-bytes").textContent = fmtBytes(rec.read_bytes);
    $("#recovery-detail").textContent =
      "读到 " + fmtInt(rec.read_bytes) + " 字节 · 有效帧 " + (rec.valid_frames || 0) +
      " 条" + (rec.tail_truncated_bytes ? " · 截断半写尾部 " + fmtBytes(rec.tail_truncated_bytes) : " · 无半写尾部");

    $("#last-write-bytes").textContent = fmtBytes(stats.write && stats.write.last_bytes);
    $("#last-write-detail").textContent = stats.write && stats.write.last_bytes
      ? "最近一帧实际写入 " + fmtInt(stats.write.last_bytes) + " 字节，已 fsync 落盘确认"
      : "本进程尚无确认写入";
    $("#total-write-bytes").textContent = fmtBytes(stats.write && stats.write.process_total_bytes);
    $("#wal-size").textContent = "WAL 文件当前大小 " + fmtBytes(stats.wal_size_bytes);

    $("#counts").textContent = stats.shift_count + " / " + stats.boundary_count + " / " + stats.merge_count;
    $("#seq-detail").textContent = "WAL 已确认序号 " + stats.seq + " · 启动于 " + fmtTime(stats.started_at);

    if (stats.fault_injection) $("#fault-card").hidden = false;

    // 写入流水
    const tbody = $("#write-table tbody");
    const recent = (stats.write && stats.write.recent) || [];
    if (!recent.length) {
      tbody.innerHTML = '<tr><td colspan="5" class="empty">暂无写入</td></tr>';
    } else {
      tbody.textContent = "";
      recent.slice(0, 30).forEach((w) => {
        const tr = document.createElement("tr");
        [String(w.seq), w.type, w.label || "", fmtInt(w.bytes), fmtTime(w.ts)].forEach((txt, i) => {
          const td = document.createElement("td");
          td.textContent = txt;
          if (i === 3) td.className = "num";
          tr.appendChild(td);
        });
        tbody.appendChild(tr);
      });
    }
  }

  function renderShifts(shifts) {
    const tbody = $("#shifts-table tbody");
    if (!shifts.length) {
      tbody.innerHTML = '<tr><td colspan="9" class="empty">还没有班单，请先开首班</td></tr>';
      return;
    }
    tbody.textContent = "";
    shifts.forEach((s) => {
      const tr = document.createElement("tr");

      const tdNo = document.createElement("td");
      const link = document.createElement("button");
      link.className = "link";
      link.textContent = s.shift_no;
      link.addEventListener("click", () => {
        $("#form-query").elements.shift_no.value = s.shift_no;
        doQuery(s.shift_no);
        window.scrollTo({ top: $("#form-query").getBoundingClientRect().top - 80, behavior: "smooth" });
      });
      tdNo.appendChild(link);
      tr.appendChild(tdNo);

      const tdStatus = document.createElement("td");
      tdStatus.appendChild(badge(s.status));
      tr.appendChild(tdStatus);

      tr.appendChild(mkCell(s.prev_shift_no || "—"));
      tr.appendChild(mkCell(s.next_shift_no || "—"));

      const tdOwn = mkCell(fmtInt(s.own_output), true);
      tr.appendChild(tdOwn);
      const tdEff = mkCell(fmtInt(s.output), true);
      tdEff.style.color = s.merge ? "var(--warn)" : "var(--ok)";
      tdEff.style.fontWeight = "700";
      tr.appendChild(tdEff);

      const tdMerge = document.createElement("td");
      if (s.merge) {
        const span = document.createElement("span");
        span.className = "tag-merge";
        span.textContent = "已合并 " + s.merge.front_shift_no + "+" + s.merge.back_shift_no +
          "（" + fmtInt(s.merge.merged_output) + "）";
        tdMerge.appendChild(span);
      } else {
        tdMerge.textContent = "—";
        tdMerge.style.color = "var(--muted)";
      }
      tr.appendChild(tdMerge);

      tr.appendChild(mkCell(String(s.piece_entries)));
      const tdQ = document.createElement("td");
      const qb = document.createElement("button");
      qb.className = "btn btn-secondary";
      qb.style.padding = "3px 10px";
      qb.style.fontSize = "12px";
      qb.textContent = "查询";
      qb.addEventListener("click", () => doQuery(s.shift_no));
      tdQ.appendChild(qb);
      tr.appendChild(tdQ);

      tbody.appendChild(tr);
    });
  }

  function mkCell(text, num) {
    const td = document.createElement("td");
    td.textContent = text;
    if (num) td.className = "num";
    return td;
  }

  function renderMerges(merges) {
    const tbody = $("#merges-table tbody");
    if (!merges.length) {
      tbody.innerHTML = '<tr><td colspan="9" class="empty">暂无撤销合并</td></tr>';
      return;
    }
    tbody.textContent = "";
    merges.slice().reverse().forEach((m) => {
      const tr = document.createElement("tr");
      [m.merge_id, m.boundary_id, m.front_shift_no, m.back_shift_no,
       fmtInt(m.front_output), fmtInt(m.back_output), fmtInt(m.merged_output),
       String(m.seq), fmtTime(m.at)].forEach((txt, i) => {
        const td = document.createElement("td");
        td.textContent = txt;
        if (i >= 4 && i <= 6) td.className = "num";
        if (i === 6) { td.style.color = "var(--warn)"; td.style.fontWeight = "700"; }
        tr.appendChild(td);
      });
      tbody.appendChild(tr);
    });
  }

  function renderQuery(shift) {
    const box = $("#query-result");
    box.textContent = "";

    const head = document.createElement("div");
    head.className = "q-head";
    const no = document.createElement("span");
    no.className = "q-no";
    no.textContent = shift["班号"] + (shift.merged_alias ? "（原班单号）" : "");
    head.appendChild(no);
    head.appendChild(badge(shift["状态"]));
    if (shift.merged_alias) {
      const tip = document.createElement("span");
      tip.className = "muted";
      tip.textContent = "该单已并入有效班 " + shift.canonical_shift_no;
      head.appendChild(tip);
    }
    box.appendChild(head);

    const grid = document.createElement("div");
    grid.className = "q-grid";
    const items = [
      ["前班号（分界来源）", shift["前班号"] || "—（首班）"],
      ["后班号（分界去向）", shift["后班号"] || "—"],
      ["本班直接产量", fmtInt(shift["本班直接产量"])],
      ["合并后产量", fmtInt(shift["合并后产量"]), true],
      ["计件笔数", String(shift.piece_entries)],
      ["开单时间(UTC)", shift.opened_at ? new Date(shift.opened_at).toLocaleString("zh-CN", { hour12: false }) : "—"],
    ];
    items.forEach(([k, v, good]) => {
      const item = document.createElement("div");
      item.className = "q-item";
      const kk = document.createElement("div");
      kk.className = "k";
      kk.textContent = k;
      const vv = document.createElement("div");
      vv.className = "v" + (good ? " good" : "");
      vv.textContent = v;
      item.appendChild(kk);
      item.appendChild(vv);
      grid.appendChild(item);
    });
    box.appendChild(grid);

    if (shift.merge) {
      const mg = document.createElement("div");
      mg.className = "q-merge";
      const title = document.createElement("div");
      title.className = "muted";
      title.textContent = "撤销合并记录 " + shift.merge.merge_id + " · 分界 " + shift.merge.boundary_id +
        " · WAL 序号 " + shift.merge.seq;
      mg.appendChild(title);
      const chips = document.createElement("div");
      chips.style.marginTop = "6px";
      shift.merged_members.forEach((mem) => {
        const chip = document.createElement("span");
        chip.className = "member-chip";
        chip.textContent = mem.shift_no + " 直接 " + fmtInt(mem.own_output) + " 件";
        chips.appendChild(chip);
      });
      const sum = document.createElement("span");
      const chip = document.createElement("span");
      chip.className = "member-chip";
      chip.style.borderColor = "rgba(251,191,36,.5)";
      chip.style.color = "var(--warn)";
      chip.textContent = "合计 " + fmtInt(shift.merge.merged_output) + " 件";
      chips.appendChild(chip);
      mg.appendChild(chips);
      box.appendChild(mg);
    }
  }

  async function doQuery(no) {
    const box = $("#query-result");
    box.className = "query-result";
    box.innerHTML = '<div class="empty">查询中…</div>';
    try {
      const data = await api("/api/shifts/" + encodeURIComponent(no));
      renderQuery(data.shift);
    } catch (e) {
      box.className = "query-result";
      box.textContent = "";
      const err = document.createElement("div");
      err.className = "result-err";
      err.textContent = "查询失败：" + e.message;
      box.appendChild(err);
    }
  }

  // --------------------------------------------------------------- 刷新
  async function refresh() {
    try {
      const [stats, shiftsData, mergesData] = await Promise.all([
        api("/api/stats"), api("/api/shifts"), api("/api/merges"),
      ]);
      renderStats(stats);
      renderShifts(shiftsData.shifts);
      renderMerges(mergesData.merges);
    } catch (e) {
      const pill = $("#health-pill");
      pill.className = "pill pill-bad";
      pill.textContent = "连接中断（服务可能正在重启）";
    }
  }

  // --------------------------------------------------------------- 表单
  function bindForm(id, buildBody, onOk, boxId) {
    const form = $(id);
    form.addEventListener("submit", async (ev) => {
      ev.preventDefault();
      const btn = form.querySelector("button[type=submit]");
      const old = btn.textContent;
      btn.disabled = true;
      try {
        const body = buildBody(new FormData(form));
        const path = form.dataset.api;
        const data = await api(path, { method: "POST", body });
        await onOk(data, form);
      } catch (e) {
        if (boxId) setResult($(boxId), "err", "操作失败：" + e.message);
        toast(e.message, "err");
      } finally {
        btn.disabled = false;
        btn.textContent = old;
      }
    });
  }

  bindForm("#form-open", (fd) => ({ shift_no: fd.get("shift_no") }),
    async (data, form) => {
      form.reset();
      toast("首班 " + data.shift_no + " 已落盘确认，写入 " + data.wal_bytes + " 字节", "ok");
      await refresh();
    });
  // open 的结果放到独立提示：复用 toast + 顶部刷新即可

  bindForm("#form-change", (fd) => ({ new_shift_no: fd.get("new_shift_no") }),
    async (data, form) => {
      form.reset();
      toast("换班已确认：" + data.from_shift + " → " + data.to_shift +
        "，WAL 写入 " + data.wal_bytes + " 字节（fsync）", "ok");
      await refresh();
    });

  bindForm("#form-report", (fd) => ({ qty: Number(fd.get("qty")), ref: fd.get("ref") || null }),
    async (data, form) => {
      form.reset();
      const box = $("#report-result");
      const wrap = document.createElement("div");
      const line1 = document.createElement("div");
      line1.textContent = "已确认计入班号 " + data.shift_no + "，本次 +" + data.qty +
        " 件；该班直接产量累计 " + data.shift_own_output + " 件。";
      const line2 = document.createElement("div");
      line2.innerHTML = "";
      const bytes = document.createElement("span");
      bytes.className = "big-bytes";
      bytes.textContent = "本次写入数据卷实际 " + data.wal_bytes + " 字节（帧 " +
        (data.write && data.write.frame_bytes) + " B，含 CRC，已 fsync）";
      line2.appendChild(bytes);
      wrap.appendChild(line1);
      wrap.appendChild(line2);
      setResult(box, "ok", wrap);
      toast("报件 " + data.qty + " 件已落盘：归班 " + data.shift_no + "，写入 " + data.wal_bytes + " B", "ok");
      await refresh();
    });

  bindForm("#form-undo", (fd) => ({ shift_no: fd.get("shift_no") }),
    async (data, form) => {
      const box = $("#undo-result");
      const targetNo = form.elements.shift_no.value.trim();
      if (data.idempotent) {
        form.reset();
        const m = data.merge;
        setResult(box, "warn",
          "重复撤销：该分界已合并（" + m.front_shift_no + " + " + m.back_shift_no +
          " = " + m.merged_output + " 件）。本次未写 WAL（0 字节）、未重复加数。");
        toast("重复撤销已幂等返回，未重复加数", "warn");
      } else {
        form.reset();
        const m = data.merge;
        const wrap = document.createElement("div");
        const p1 = document.createElement("div");
        p1.textContent = data.message;
        const p2 = document.createElement("div");
        const b = document.createElement("span");
        b.className = "big-bytes";
        b.textContent = "合并产量 " + m.merged_output + " 件（" + m.front_shift_no + " " +
          m.front_output + " + " + m.back_shift_no + " " + m.back_output +
          "）；本次 MERGE 帧写入 " + data.wal_bytes + " 字节并 fsync。";
        p2.appendChild(b);
        wrap.appendChild(p1);
        wrap.appendChild(p2);
        setResult(box, "ok", wrap);
        toast("撤销成功：仅合并 " + m.front_shift_no + "+" + m.back_shift_no +
          "，产量 " + m.merged_output + "，写入 " + data.wal_bytes + " B", "ok");
      }
      await refresh();
      if (targetNo) doQuery(targetNo);
    });

  // 查询表单单独绑定（上面的 bindForm 不适用其返回渲染）
  $("#form-query").addEventListener("submit", (ev) => {
    ev.preventDefault();
    doQuery($("#form-query").elements.shift_no.value.trim());
  });

  // 故障注入：调用后服务会被杀掉，fetch 大概率抛连接错误——这正是预期。
  $("#form-crash").addEventListener("submit", async (ev) => {
    ev.preventDefault();
    const no = $("#form-crash").elements.shift_no.value.trim();
    if (!no) return;
    if (!window.confirm("将对班号 " + no + " 构造半笔撤销并立即强退服务进程，确定继续？\n" +
      "随后请运行 docker compose restart 或 samples/run_local.sh 的重启步骤。")) return;
    const box = $("#crash-result");
    setResult(box, "warn", "已触发半写注入，等待服务进程退出（本请求不会收到响应）…");
    try {
      await api("/api/debug/crash-half-undo", { method: "POST", body: { shift_no: no } });
    } catch (e) {
      setResult(box, "warn", "连接已中断（预期）：WAL 中留下半笔 MERGE 帧，服务已被 SIGKILL。" +
        "请挂原数据卷重启；恢复后 " + no + " 两侧原班仍在、已确认计件不少，且仍可撤销。");
      toast("服务已按样例设计强退，请重启后刷新", "warn");
    }
  });

  // --------------------------------------------------------------- 坏盘双副本修复
  function repairKindLabel(kind) {
    return ({
      missing_seq: "缺号（两份副本都没有该序号的有效记录）",
      content_conflict: "同号记录内容不一致（末号/同号冲突）",
      replay_error: "回放错误（记录在原状态机上不成立）",
      repair_error: "修复核对失败",
      RepairInputError: "上传参数不合法",
    })[kind] || kind || "修复核对失败";
  }

  function el(tag, cls, text) {
    const node = document.createElement(tag);
    if (cls) node.className = cls;
    if (text !== undefined && text !== null) node.textContent = text;
    return node;
  }

  function renderRepairError(payload) {
    const box = $("#repair-result");
    box.className = "repair-result";
    box.textContent = "";
    const err = (payload && payload.error) || {};
    const wrap = el("div", "repair-fail");

    const head = el("div", "repair-fail-head");
    if (err.first_problem_seq !== null && err.first_problem_seq !== undefined) {
      const seqBox = el("div", "repair-problem-seq");
      seqBox.appendChild(el("div", "repair-problem-label", "首个问题序号"));
      seqBox.appendChild(el("div", "repair-problem-num", "#" + err.first_problem_seq));
      head.appendChild(seqBox);
    }
    const msgBox = el("div", "repair-fail-msg");
    msgBox.appendChild(el("div", "repair-fail-kind", "✖ 本次拒绝出下载：" + repairKindLabel(err.problem_kind || err.code)));
    msgBox.appendChild(el("div", "repair-fail-text", err.message || "修复核对失败"));
    head.appendChild(msgBox);
    wrap.appendChild(head);

    // 同号冲突时展示字段级差异，帮助维修员定位是哪一份副本被改坏。
    const diffs = err.details && err.details.differences;
    if (Array.isArray(diffs) && diffs.length) {
      const table = el("table", "data-table repair-diff-table");
      const thead = el("thead");
      const trh = el("tr");
      ["差异字段", "副本 A 内容", "副本 B 内容"].forEach((t) => trh.appendChild(el("th", null, t)));
      thead.appendChild(trh);
      table.appendChild(thead);
      const tbody = el("tbody");
      diffs.forEach((d) => {
        const tr = el("tr");
        tr.appendChild(el("td", "mono", String(d.field)));
        tr.appendChild(el("td", "mono", JSON.stringify(d.copy_a)));
        tr.appendChild(el("td", "mono", JSON.stringify(d.copy_b)));
        tbody.appendChild(tr);
      });
      table.appendChild(tbody);
      wrap.appendChild(table);
    }

    wrap.appendChild(el("div", "repair-fail-note",
      "本次没有生成恢复档、也没有下载链接；请按上述序号检查副本损坏情况或向产线核对回执末号后重新提交。"));
    box.appendChild(wrap);
    toast("修复被拒绝：首个问题序号 " + (err.first_problem_seq ?? "—"), "err");
  }

  function renderRepairSuccess(data) {
    const box = $("#repair-result");
    box.className = "repair-result";
    box.textContent = "";
    const wrap = el("div", "repair-ok");

    const title = el("div", "repair-ok-title",
      "✔ 双副本核对通过：1–" + data.last_seq + " 号逐号齐全，已生成临时恢复档");
    wrap.appendChild(title);

    // 两项必备字节指标：两份副本累计读取 / 实际写入临时文件。
    const metrics = el("div", "repair-metrics");
    const mRead = el("div", "repair-metric repair-metric-read");
    mRead.appendChild(el("div", "repair-metric-label", "本次从两份副本累计读取字节数"));
    mRead.appendChild(el("div", "repair-metric-value", fmtBytes(data.read_bytes_total)));
    mRead.appendChild(el("div", "repair-metric-sub mono",
      "累计 " + fmtInt(data.read_bytes_total) + " B（副本 A " + fmtInt(data.read_bytes_a) +
      " B ＋ 副本 B " + fmtInt(data.read_bytes_b) + " B）"));
    const mWrite = el("div", "repair-metric repair-metric-write");
    mWrite.appendChild(el("div", "repair-metric-label", "实际写入临时文件 wal.log 字节数"));
    mWrite.appendChild(el("div", "repair-metric-value", fmtBytes(data.written_bytes)));
    mWrite.appendChild(el("div", "repair-metric-sub mono",
      "实际写入 " + fmtInt(data.written_bytes) + " B · " + data.frames_written +
      " 帧（含帧头/JSON/CRC，已 fsync）· 临时文件 " + fmtInt(data.tmp_file_size) + " B"));
    metrics.appendChild(mRead);
    metrics.appendChild(mWrite);
    wrap.appendChild(metrics);

    // 下载 + 装卷步骤
    const actions = el("div", "repair-actions");
    const dl = el("a", "btn btn-primary btn-download");
    dl.href = data.download_url;
    dl.download = "wal.log";
    dl.textContent = "⬇ 下载恢复档 wal.log";
    actions.appendChild(dl);
    const steps = el("ol", "repair-steps");
    [
      "下载得到的 wal.log 是标准帧格式、只含 1–" + data.last_seq + " 号；",
      "把它放入一个空数据卷的根目录（容器内挂载点 /data/wal.log），启动本服务；",
      "页面按原班号查产量与撤销合并结果；当前可继续报件，新序号从 " + (data.last_seq + 1) + " 开始；",
      "重启后新报件仍在（WAL 为唯一事实源）。",
    ].forEach((t) => steps.appendChild(el("li", null, t)));
    actions.appendChild(steps);
    wrap.appendChild(actions);

    // 回放校验摘要
    const rp = data.replay || {};
    const rpLine = el("div", "repair-replay-line");
    rpLine.innerHTML = "";
    rpLine.appendChild(document.createTextNode("回放校验通过：状态序号 " + fmtInt(rp.seq) +
      " · 当前班 "));
    rpLine.appendChild(el("span", "mono repair-active-no", rp.active || "—"));
    rpLine.appendChild(document.createTextNode(" · 班单 " + (rp.shift_count || 0) +
      " 张 · 换班分界 " + (rp.boundary_count || 0) + " 条 · 撤销合并 " + (rp.merge_count || 0) + " 条"));
    wrap.appendChild(rpLine);

    // 每份副本的扫描诊断
    const scans = el("div", "repair-scans");
    [["A", data.scan_a], ["B", data.scan_b]].forEach(([label, sc]) => {
      const chip = el("div", "repair-scan-chip");
      chip.appendChild(el("div", "repair-scan-name", "副本 " + label + "（" + (sc.size_bytes || 0) + " B）"));
      const detail = el("div", "repair-scan-detail mono");
      detail.textContent = "有效帧 " + (sc.valid_frame_count || 0) +
        " · CRC 坏帧 " + (sc.bad_crc_frame_count || 0) +
        " · 截断末帧尾部 " + (sc.truncated_tail_bytes || 0) + " B" +
        (sc.resync_count ? " · 魔数重同步 " + sc.resync_count + " 次" : "");
      chip.appendChild(detail);
      scans.appendChild(chip);
    });
    wrap.appendChild(scans);

    // 逐号来源表（互补情况一目了然）
    const tableWrap = el("div", "table-wrap repair-src-wrap");
    const table = el("table", "data-table repair-src-table");
    const thead = el("thead");
    const trh = el("tr");
    ["WAL 序号", "记录类型", "选用来源", "副本 A", "副本 B"].forEach((t) => trh.appendChild(el("th", null, t)));
    thead.appendChild(trh);
    table.appendChild(thead);
    const tbody = el("tbody");
    (data.sources || []).forEach((s) => {
      const tr = el("tr");
      if (s.source !== "both") tr.className = "repair-complement-row";
      tr.appendChild(el("td", "num mono", String(s.seq)));
      tr.appendChild(el("td", "mono", s.type || "—"));
      const srcTd = el("td");
      const srcBadge = el("span", "repair-src-badge repair-src-" + s.source,
        s.source === "both" ? "两份一致" : (s.source === "a" ? "仅副本 A" : "仅副本 B"));
      srcTd.appendChild(srcBadge);
      tr.appendChild(srcTd);
      tr.appendChild(el("td", "repair-yesno", s.in_copy_a ? "✓ 有效" : "— 不可用"));
      tr.appendChild(el("td", "repair-yesno", s.in_copy_b ? "✓ 有效" : "— 不可用"));
      tbody.appendChild(tr);
    });
    table.appendChild(tbody);
    tableWrap.appendChild(table);
    wrap.appendChild(tableWrap);

    box.appendChild(wrap);
    toast("恢复档已生成：读取 " + fmtBytes(data.read_bytes_total) +
      "，写入临时文件 " + fmtBytes(data.written_bytes), "ok");
  }

  const repairForm = $("#form-repair");
  if (repairForm) {
    ["a", "b"].forEach((k) => {
      const input = $("#repair-file-" + k);
      const picked = $("#repair-picked-" + k);
      input.addEventListener("change", () => {
        const f = input.files && input.files[0];
        picked.textContent = f ? (f.name + "（" + fmtInt(f.size) + " B）") : "未选择文件";
        picked.classList.toggle("file-picked-set", !!f);
      });
    });

    repairForm.addEventListener("submit", async (ev) => {
      ev.preventDefault();
      const btn = $("#repair-submit-btn");
      const oldText = btn.textContent;
      btn.disabled = true;
      btn.textContent = "正在逐号核对两份副本…";
      const box = $("#repair-result");
      box.className = "repair-result";
      box.innerHTML = '<div class="empty">正在扫描两份副本、逐号互补并回放校验，请稍候…</div>';
      try {
        const fd = new FormData(repairForm);
        const resp = await fetch("/api/repair/recover", { method: "POST", body: fd });
        let data = null;
        try { data = await resp.json(); } catch (e) { /* 非 JSON */ }
        if (!resp.ok || (data && data.ok === false)) {
          renderRepairError(data || { error: { message: "修复请求失败 HTTP " + resp.status } });
        } else {
          renderRepairSuccess(data);
        }
      } catch (e) {
        renderRepairError({ error: { code: "NetworkError", message: "无法连接服务：" + e.message } });
      } finally {
        btn.disabled = false;
        btn.textContent = oldText;
      }
    });
  }

  // 给操作表单声明 api 路径
  $("#form-open").dataset.api = "/api/open";
  $("#form-change").dataset.api = "/api/change";
  $("#form-report").dataset.api = "/api/report";
  $("#form-undo").dataset.api = "/api/undo";

  refresh();
  setInterval(refresh, 3000);
})();
