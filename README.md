# 单线计件页 · Flask + 本地 WAL（可撤销误换班 · 坏盘双副本修复）

产线不停，值班员误点「换班」后，班产量被拆到两张班单里。本项目提供一个 Flask
单线计件页面：**报件数、开首班/换班、按班号查产量、按误开的班号撤销那次换班**。
所有写操作先写本地 WAL 并 `fsync`，**落盘才确认**；并发报数与换班严格按
WAL 落盘顺序归班；撤销只合并误分界两侧的两张原班单，且幂等、可在半写崩溃后重做。

计件机坏盘后，还提供**坏盘双副本修复**（页面「🛠 坏盘修复」卡片 /
`POST /api/repair/recover`）：维修员在同一网页上传该产线的**两份旧 `wal.log`**
并填写**最后一张成功回执的序号**；系统对两份副本做健壮帧扫描（中段 CRC 坏帧按
完好的帧头长度跳过、截断末帧停止、帧头损坏可魔数重同步），按序号 `1..末号`
逐号互补选择有效记录、同号比对、并复用同一状态机回放校验。缺号 / 同号有效记录
内容不一致 / 报件找不到班单等回放错误，一律指出**首个问题序号**且**本次不给下载**；
全部通过才把干净的标准帧恢复档写入临时文件并提供 `wal.log` 下载。下载档放入空卷
（挂载 `/data`）启动即可按原班号查产量与撤销结果、继续报件，重启后新报件仍在。
页面同时显示本次从两份副本**累计读取的字节数**与**实际写入临时文件的字节数**。

## 1. 场景与语义（与需求逐条对应）

样例故事（`samples/reproduce.py` 自动造数并断言）：

```
S00 更早的正常班  产量 10
  └─(正常换班)→ S01 在产班  报 12+8 = 20
        └─(★误点换班，误分界 b1)→ S02 误开的班单  报 5
              └─(之后的正常换班 b2)→ S03 当前班  报 7
```

- 撤销时填写**误开的班号 `S02`**：系统找到创建 `S02` 的那条分界 `b1`
  （`S01 → S02`），只给 `S01`、`S02` 打合并标记，合并产量 `20+5=25`。
- `S00`（分界之前）与 `S03`（之后的正常换班）**产量原样不动**，当前班仍是 `S03`，产线不中断。
- 用两张原班单编号 `S01`、`S02` 分别查询，都能看到：
  - `前班号`：`S01` 的前班是 `S00`；`S02` 的前班是 `S01`（响应同时给中英文字段）；
  - `合并后产量`：都是 `25`，以及成员明细 `S01 直接 20 + S02 直接 5`。
- 重复撤销 `S02`：返回 `idempotent=true`、`wal_bytes=0`，**不再写 WAL、不再加数**，合并记录仍只有一条。

半写强退故事（故事 B，班号 `T00..T03`，合计 48）：

1. 对 `T02` 触发故障注入：一笔完整的 `MERGE` 帧只写前一半字节（实测 197 字节帧写 98 字节），
   不 fsync、不应用，进程立即被 `SIGKILL`（退出码 `-9`）。
2. **挂原数据卷重启**：恢复扫描读到整个 WAL（实测 1210 字节），发现半帧长度/内容不完整，
   在最后一个有效帧处截断尾部（实测截断 98 字节），回放 9 条已确认记录。
3. 重启后仍见 `T01=24`、`T02=6` 两个原班（无合并），已确认计件合计 48 一笔不少；
   对 `T02` 重新撤销成功，合并 `T01+T02=30`。
4. 再次重启：WAL 回放 10 条帧（9 业务 + 1 MERGE），**已确认的合并仍然有效**。

页面顶部四张指标卡直接展示：

- **本次启动恢复读到的字节数**（`/api/stats` → `recovery.read_bytes`，并附有效帧数、截断尾部字节）；
- **最近一次确认写入数据卷的实际字节数**（每次 POST 响应的 `wal_bytes`，即实际 `os.write` 字节，含帧头/JSON/CRC）；
- 本进程累计写入字节、WAL 文件当前大小；
- 页面下方「WAL 确认写入流水」表逐笔列出序号、操作、目标、实际字节、时间。

### 1.1 坏盘修复故事 C / D（双副本互补与末号冲突）

坏盘修复样例（`samples/repair_demo.py` 自动造数，`samples/repair-fixtures/` 另附
可直接上传的成品副本）：先用真实 Store 造一条 12 序号产线 R（含一次撤销合并）：

```
R00 首班 +10（seq1-2）
  → 正常换班 R01（seq3）报 12+8=20（seq4-5）
  → ★误点换班 R02（seq6）报 5（seq7）
  → 正常换班 R03（seq8）报 7（seq9）
  → 按 R02 撤销：MERGE seq10，R01+R02=25
  → R03 再报 4（seq11）+2（seq12，最后一张成功回执）→ R03=13
```

- **故事 C（副本互补，成功）**：副本 A 翻转第 4 号中段帧 1 个载荷字节
  （帧头/长度不变、CRC 失败）并在尾部追加半个 seq13 帧（截断末帧）；
  副本 B 同样弄坏第 8 号并留下另一段截断尾。填末号 `12`：第 4 号取 B、
  第 8 号取 A，其余各号两份一致；服务端回放通过（4 班单、1 合并、当前 R03），
  返回累计读取 `3342 B`（A 1681 + B 1661）与临时档写入 `1620 B`，下载的
  `wal.log` 恰为 12 个干净帧。
- **装卷续写实测**：把下载档写入全新空目录的 `wal.log` 并启动真实 Flask：
  恢复读 1620 B / 12 帧 / 截断 0；`R01`、`R02` 都查到合并产量 25（前班号
  R00→R01→R02 链路完整），`R00=10`、`R03=13`；续报 6 件得到 **seq13 归 R03**、
  R03=19；同一数据目录重启后回放 13 帧，新报件与合并结果都在。
- **故事 D（冲突拒绝，不给下载）**：副本 B 的第 12 号是同序号异文
  （末笔 qty `2→99`、ref 改变，CRC 合法），其余相同 → `POST /api/repair/recover`
  返回 **HTTP 409、`first_problem_seq=12`、`content_conflict`** 与字段级差异，
  响应无 `download_url`/`repair_id`，随机令牌下载 `404`。
- 同套脚本还验证：两份副本都删第 3 号 → **#3 `missing_seq`（HTTP 422）**；
  第 2 号 PIECE 指向不存在的 `GHOST` 班 → **#2 `replay_error`（HTTP 422）**；
  所有拒绝路径都不创建临时修复目录。修复请求不触碰在线服务自身的
  `/data/wal.log`（样例中断言修复服务 `seq=0、shifts=0、wal_size=0`）。

## 2. 快速开始（Docker Compose，主路径）

要求：Docker Engine + Docker Compose v2。

```bash
# 一键：构建、启动、跑故事 A/B（含半写强退与两次重启）+ [7/7] 坏盘修复核对
./samples/docker_demo.sh

# 坏盘修复完整本机样例（互补成功→下载装空卷→续写→重启；末号冲突拒绝）
./samples/repair_demo.sh

# 或只启动服务，手工打开页面
docker compose up -d --build
# 页面： http://127.0.0.1:8000/
# 健康： http://127.0.0.1:8000/api/health
# 看日志：docker compose logs -f piece-line
# 清理：  docker compose down -v
```

- 数据持久化在命名卷 `piece-line-wal-data`，容器内挂载到 `/data`，WAL 文件为 `/data/wal.log`。
- Compose 已设置 `FAULT_INJECTION=1`，页面底部出现「④ 样例故障注入」卡片，
  也可直接调 `POST /api/debug/crash-half-undo`（该接口会杀死服务进程，属预期）。
- `restart: "no"` 是刻意的：半写现场要保留到样例脚本执行
  `docker compose restart piece-line` 挂原卷重启；`docker_demo.sh` 已自动编排
  「播种→强退→`restart`→核对→再 `restart`→持久核对」。

`docker_demo.sh` 也支持 `BASE_URL`、`PYTHON` 环境变量；脚本的客户端只用 Python 标准库，
宿主机有 Python 3 即可运行各阶段断言。其 `[7/7]` 段会对运行中的栈执行坏盘修复 HTTP
套件（`samples/repair_demo.py remote`：互补成功 + 末号冲突/缺号/回放拒绝）。

坏盘修复的**完整本机实测**（自动建 `.venv`、真实启动修复服务与装卷服务、
真实 multipart 上传、下载装空卷、续写、重启持久）：

```bash
./samples/repair_demo.sh
# 等价于： .venv/bin/python samples/repair_demo.py local --workdir .sample-run/repair
# 不想跑编排、只想对已启动的栈测修复 API（系统 Python 标准库即可）：
python3 samples/repair_demo.py remote --base-url http://127.0.0.1:8000
```

不想跑脚本时，也可以直接打开页面，把 `samples/repair-fixtures/` 里的
`complement-A.log` + `complement-B.log` 与末号 `12` 上传看成功流程；
用 `conflict-last-A.log` + `conflict-last-B.log`（末号 `12`）看冲突拒绝。

## 3. 无 Docker 的本机运行（等价样例）

```bash
# 脚本会用 uv（若有）或 python3 -m venv 创建 .venv 并安装 Flask，
# 然后真实启动 Flask 子进程、真实写 WAL/fsync、真实 SIGKILL 并以同一数据目录重启。
./samples/run_local.sh

# 或手动：
python3 -m venv .venv && .venv/bin/pip install -r requirements.txt
.venv/bin/python samples/reproduce.py local --workdir .sample-run
```

核心语义核对（不依赖 Flask/pytest，系统 Python 也能跑，**85 项断言**）：

```bash
python3 -I tests/check_core.py
# CORE CHECKS PASSED
```

其中第 5、6 组共 38 项专门覆盖坏盘修复：双副本 CRC 坏帧/截断末帧互补、
逐号来源、读取/写入字节计数、恢复档装空卷续写与重启持久、末号冲突/缺号/
回放错误的首个问题序号与“不产出档”、末号之后记录被截断、非法参数。

`samples/reproduce.py` 的分步阶段（供自定义编排）：

```bash
python3 samples/reproduce.py scenario-a          --base-url http://127.0.0.1:8000
python3 samples/reproduce.py scenario-b-seed     --base-url http://127.0.0.1:8000
docker compose restart piece-line
python3 samples/reproduce.py scenario-b-verify   --base-url http://127.0.0.1:8000
docker compose restart piece-line
python3 samples/reproduce.py scenario-b-persist  --base-url http://127.0.0.1:8000
```

## 4. HTTP API

所有写接口接受 `application/json`（也接受表单）；响应均为 JSON，中文键别名与英文键并存。

| 方法 | 路径 |  body  | 说明 |
|---|---|---|---|
| GET | `/` | — | 单页界面 |
| GET | `/api/health` | — | 健康、PID、数据目录、WAL 大小、恢复读字节、故障注入开关 |
| GET | `/api/stats` | — | 字节指标、恢复统计、最近写入流水 |
| GET | `/api/state` | — | 完整快照（班单/分界/合并/统计） |
| GET | `/api/shifts` | — | 全部班单视图（含前/后班号、直接产量、合并产量） |
| GET | `/api/shifts/<班号>` | — | 单个班单详情；班号为已合并的原单号时自动解析到合并结果 |
| GET | `/api/merges` | — | 全部撤销合并记录 |
| POST | `/api/open` | `{"shift_no":"S00","note":""}` | 开第一张班单（线体已有班单后请用换班） |
| POST | `/api/report` | `{"qty":12,"ref":"可选备注"}` | 向**当前 active 班**报件；归班在 WAL 临界区内确定 |
| POST | `/api/change`（别名 `/api/change-shift`） | `{"new_shift_no":"S02","note":""}` | 换班，新建唯一班号与分界 `from→to` |
| POST | `/api/undo` | `{"shift_no":"S02"}` | 按**误开的新班号**撤销创建它的分界，幂等 |
| POST | `/api/debug/crash-half-undo` | `{"shift_no":"T02"}` | 仅 `FAULT_INJECTION=1`：半写 MERGE 后 SIGKILL |
| POST | `/api/repair/recover` | multipart 表单：`copy_a`、`copy_b`（两份 `wal.log` 文件）、`last_seq`（末号正整数） | 双副本逐号互补+回放；成功 200 返回 `repair_id`、`download_url`、`read_bytes_a/b/total`、`written_bytes`、`frames_written`、`sources[]`（每号 `both/a/b`）、`scan_a/b` 诊断与 `replay` 摘要；失败返回 `error.first_problem_seq`/`problem_kind`（`missing_seq` 422、`content_conflict` 409、`replay_error` 422、参数 400）且无下载令牌 |
| GET | `/api/repair/download/<token>` | — | 下载本次修复生成的恢复档，`Content-Disposition: attachment; filename=wal.log`；令牌非法/临时档已清理返回 404 |

写响应公共字段：`ok`、`seq`（WAL 序号）、`wal_bytes`（本次实际写入字节；幂等重复撤销为 `0`）、
`fsync`（true/false）。错误响应：`{"ok":false,"error":{"code":"Conflict|NotFound|StoreError",
"message":...}}`，状态码 400/404/409。修复类错误额外带 `first_problem_seq`（首个问题序号）、
`problem_kind`（`missing_seq|content_conflict|replay_error`）与 `details`
（冲突时含字段级 `differences`）；修复失败时响应中没有任何下载地址，服务端也不会创建临时档目录。

查询响应示例（`GET /api/shifts/S02`，撤销后）关键字段：

```json
{
  "shift_no": "S02", "canonical_shift_no": "S01", "merged_alias": true,
  "status": "已并入 S01", "is_current": false,
  "own_output": 5, "output": 25, "merged_output": 25,
  "prev_shift_no": "S01", "next_shift_no": "S03",
  "merge": {"merge_id":"MG...","boundary_id":"BD...","front_shift_no":"S01",
            "back_shift_no":"S02","front_output":20,"back_output":5,"merged_output":25},
  "merged_members": [{"shift_no":"S01","own_output":20},{"shift_no":"S02","own_output":5}],
  "班号": "S02", "前班号": "S01", "后班号": "S03",
  "本班直接产量": 5, "合并后产量": 25, "状态": "已并入 S01"
}
```

## 5. WAL 与崩溃一致性设计

- **帧格式**（大端）：`magic "PWAL"(4) + body_len u32 + payload(JSON UTF-8) + crc32 u32`，
  `body_len = len(payload)+4`；CRC 覆盖 `magic+len+payload`。
- **确认路径**：业务操作在进程内唯一锁内完成
  `确定归班/目标 → 分配连续 seq → 编码帧 → os.write 循环写全 → os.fsync → 回放内存状态 → 返回字节数`。
  因此「落盘顺序」就是锁内 `os.write` 的顺序；并发报件与换班不会交错出第二份归属，
  每笔 `PIECE` 只携带一个 `shift_no`，只累加进一个班。
- **记录类型**：`OPEN`（首班）、`CHANGE`（换班分界 `id/from/to`）、
  `PIECE`（`shift_no/qty`，不可变事件，产量按事件汇总）、`MERGE`（合并标记，幂等）。
  合并**不搬运件数**，合并产量 = 两侧 PIECE 事件之和，所以重复执行天然不会加数；
  接口层对同一 `boundary_id` 的重复撤销直接返回旧合并、不追加记录。
- **恢复**：顺序读帧并校验长度上限、magic、短读、CRC、JSON；
  遇到第一个不完整/损坏帧即停止，把文件 `ftruncate` 到最后一个有效帧末尾并 `fsync`，
  然后按序 `apply` 全部有效记录。半笔撤销帧因此被丢弃，而它之前所有已 fsync 的记录都回放。
- **重启语义**：WAL 是唯一事实源；进程重启（含容器 `restart`、SIGKILL 后重启）都从同一
  `/data/wal.log` 恢复。已确认的 MERGE 是完整帧，重启后必然回放生效。
- **字节统计**：`wal_bytes` 取 `os.write` 返回值累加（实际进入数据卷写入路径的字节，
  通常等于帧长）；`recovery.read_bytes` 取恢复时实际 `os.read` 字节累计；
  另记录 `valid_frames` 与 `tail_truncated_bytes`。
- **双副本修复（`app/repair.py`）**：扫描器对每份副本独立做健壮帧遍历——
  帧头 8 字节不足/末帧 body 短读 → 记为截断尾部并停止；magic/长度非法 →
  搜索下一个 `PWAL` 魔数重同步；完整帧但 CRC 错 → 记 `bad_crc` 并按帧头
  `body_len` 整帧跳过（题设保证中段帧头/长度完好），该序号在本副本视为不可用；
  只有 CRC+JSON+整数 `seq` 全通过的帧进入 `seq → record` 索引。随后按
  `1..last_seq` 升序：两副本皆无有效记录 → `missing_seq`（报当前号）；
  两份都有且规范化 JSON 不一致 → `content_conflict`（报当前号并给字段差异，
  不做猜测取舍）；选定记录立即调用与 `Store` 共用的 `apply_record` 回放，
  抛错 → `replay_error`（报当前号，如 PIECE 引用不存在班号）。任一失败即终止、
  不建临时目录。全部通过后，把选中记录**重新编码为标准帧**顺序写入
  `<临时根>/<token>/wal.log`（默认 `/tmp/piece-wal-repair/`，可用
  `REPAIR_STAGING_DIR` 覆盖；逐次 `os.write` 累计 `written_bytes` 并 fsync），
  再自扫一遍确认 1..末号连续。下载路由校验 token 为 32 位 hex 且路径不外逸。
  因为输出是全新的干净 WAL，装卷后现有 `WalLog.recover()`/`Store` 无需任何
  特殊分支即可回放，`state.seq = last_seq`，新报件自然从 `last_seq+1` 续号。

## 6. 目录结构

```
.
├── Dockerfile                 # python:3.11-slim + Flask，/data 卷，内置 healthcheck
├── docker-compose.yml         # 服务 + 命名卷 piece-line-wal-data + FAULT_INJECTION
├── requirements.txt           # Flask==3.0.3
├── .dockerignore
├── app/
│   ├── __init__.py            # create_app 懒加载（核心模块可不依赖 Flask 导入）
│   ├── __main__.py            # python -m app 启动（host/port/ DATA_DIR 环境变量）
│   ├── wal.py                 # 帧编码/CRC、追加+fsync、恢复校验与半写截断、字节计数
│   ├── store.py               # 状态机、归班/换班/幂等撤销、并发锁、半写强退注入；apply_record 供修复回放共用
│   ├── repair.py              # 坏盘双副本：健壮扫描/逐号互补/同号比对/回放校验/临时恢复档与字节统计
│   ├── web.py                 # Flask 路由、JSON 错误处理、/api/repair/* 上传与下载
│   ├── templates/index.html   # 单页（含「坏盘修复」上传卡片与结果/逐号来源表）
│   └── static/{styles.css,app.js}
├── samples/
│   ├── reproduce.py           # 标准库 HTTP 客户端 + 两故事断言；local 自启/崩溃/重启编排
│   ├── repair_demo.py         # 坏盘修复样例：造互补/冲突/缺号/回放副本 + HTTP 套件 + 装卷续写重启编排（local/remote）
│   ├── repair_demo.sh         # 自动准备 .venv 并运行 repair_demo.py local
│   ├── repair-fixtures/      # 随附成品副本（complement-* / conflict-last-* / missing-* / replay-*）+ 说明
│   ├── docker_demo.sh         # Compose 全流程样例（故事 A/B + [7/7] 修复远程核对）
│   └── run_local.sh           # 无 Docker 时建 venv 跑 reproduce.py local
└── tests/
    └── check_core.py          # 85 项核心语义核对（WAL/半写/幂等/持久/并发/双副本修复）
```

## 7. 交付前实际验证记录（本构建环境）

构建沙箱为 Debian 12、Python 3.11.2，**没有安装 Docker/Containerd 且无 sudo**，
因此无法在此真正 `docker build/up`；Dockerfile 与 compose 已做 YAML 解析与逐行核对，
Compose 编排脚本用一个把 `compose up/restart/down` 映射为真实 Flask 进程+同一数据目录的
`docker` 垫片**原样执行了 `samples/docker_demo.sh`，退出码 0**。以下均为真实执行结果：

1. `python3 -I tests/check_core.py`（系统 Python，无 Flask）：**47 项核对全部 PASS**，
   覆盖帧往返字节数、半 MERGE（85/170 字节）截断恢复、重启后两班仍在、42 件合计不少、
   撤销合并 25、双单号前班号/合并产量、他班照旧、重复撤销 0 写入、二次重启合并持久、
   10 线程×20 报件 + 5 并发换班（200 笔/200 条目，重启后一致）、参数校验。
2. `/tmp/pie-venv`（uv 装 Flask 3.0.3）运行 `samples/reproduce.py local`：
   **29 + 4 + 17 + 5 = 55 项断言全部 PASS，`LOCAL SAMPLE DEMO OK`**；
   真实 `SIGKILL` 退出码 `-9`；半帧 98/197 字节被截断；首次重启恢复读 1210 字节/9 有效帧；
   重撤销合并 30；第二次重启读 1306 字节/10 帧、合并仍有效。
3. 真实启动 Flask 后 `curl` 验证：`GET /` 200（8180 B，含全部中文区块）、
   `/static/app.js` 200、`/static/styles.css` 200；`scenario-a` 用**系统 python3**
   走 HTTP 跑通 29 项；`scenario-b-seed/verify/persist` 分步 CLI 配合两次真实进程重启
   全部通过；`GET /api/shifts/S02` 返回
   `{班号:S02, 前班号:S01, 合并后产量:25, canonical:S01, merged_alias:true}`。
4. 原样执行 `PATH=/tmp/fakebin:$PATH bash samples/docker_demo.sh`：**exit 0**，
   调用序列为 `compose version → down -v --remove-orphans → up -d --build →
   (scenario-a) → down -v → up -d --build → seed(强退) → restart → verify →
   restart → persist`，与真实 Compose 生命周期一致；日志结尾「全部 Docker 样例核对通过 ✔」。
5. `bash -n` 两个 shell 脚本通过；`node --check app/static/app.js` 通过；
   所有 Python 文件 `py_compile` 通过；`docker-compose.yml` 经 PyYAML 解析并断言
   端口/卷/环境变量正确。
6. 交付脚本 `samples/run_local.sh` 在本机用 uv 自建 `.venv`（Flask 3.0.3）后执行成功，
   同样得到 55 项全过与退出码 0。

### 7.1 坏盘修复功能的本次交付核对（同一沙箱，真实执行）

环境仍为 Debian 12 + Python 3.11.2、**无 Docker 守护进程、无 sudo**；本次用
`uv` 在仓库内建 `.venv`（Flask==3.0.3，已被 `.gitignore`/`.dockerignore` 排除），
所有修复验证均为真实进程 + 真实 HTTP + 真实文件，结果如下：

1. `python3 -I tests/check_core.py`（系统 Python，无 Flask）：**85 项核对全部
   PASS、`CORE CHECKS PASSED`、退出码 0**（原 47 项零回归；新增第 5/6 组 38 项：
   互补选择 `#4←B、#8←A`、读取 3301/3342 字节与写入等长、临时档装新 Store 后
   R01/R02 合并 25、R03=13、续报 seq13→R03=19、重启 13 帧持久；末号冲突 #12、
   缺号 #3、回放 GHOST #2、非法末号/空副本拒绝，且拒绝时不创建临时目录）。
2. `.venv/bin/python samples/repair_demo.py local`（以及原样执行
   `./samples/repair_demo.sh`）：**HTTP 套件 25 项 + 装卷续写/重启 14 项 = 39 项
   全部 PASS，`REPAIR SAMPLE DEMO OK`，退出码 0**。真实启动两个 Flask 子进程
   （修复服务挂空目录、装卷服务挂下载档目录并经历一次重启）；multipart 上传两份
   副本；页面字节指标实测「累计读取 3342 B（A 1681+B 1661）、临时文件写入 1620 B」；
   下载档 1620 B 与写入计数一致；末号冲突 HTTP 409 `first_problem_seq=12`、
   无下载令牌、随机令牌 404；缺号 #3、回放 #2 均按序拒绝；装卷后 R01/R02=25、
   R00=10、R03=13，续写 6 件得 seq13/R03=19，重启后仍 19（13 帧）。
3. `python3 -I samples/repair_demo.py remote --base-url <真实 Flask>:8137`
   （系统 Python、无 Flask，等价 Compose 宿主机调用）：**24 项全过、退出码 0**，
   下载档保存到 `--workdir/restored-volume/wal.log`。
4. 用一个把 `docker compose up/restart/down/ps/logs` 映射为「`.venv` Flask
   进程 + 同一数据目录」的 `/tmp/docker-shim-bin/docker` 垫片，**原样执行
   `PATH=/tmp/docker-shim-bin:$PATH PYTHON=python3 bash samples/docker_demo.sh`，
   退出码 0、全文 0 个 FAIL**：调用序列与真实 Compose 生命周期一致，各段断言
   29（故事 A）+ 4（B 播种/强退）+ 17（B 恢复）+ 5（B 持久）+ **24（[7/7] 修复）**
   全部通过；垫片栈已 `docker compose down -v` 清理、8000 端口关闭。
5. 随附成品副本 `samples/repair-fixtures/*.log` 已逐一用 `app.repair` 复核：
   互补对末号 12 成功（来源 4=b、8=a），冲突对 #12、缺号对 #3、回放对 #2 均按预期拒绝。
6. 静态核对：`node --check app/static/app.js` 通过；`app/*.py` 与
   `samples/repair_demo.py` 全部 `py_compile` 通过；`bash -n` 两个 shell 脚本通过；
   Flask test client 验证 `GET /` 含修复卡片、`/static/app.js`、`/static/styles.css`
   200，修复路由的成功/四类失败/下载 404 行为与上述一致。
7. 回归：`.venv/bin/python samples/reproduce.py local`（经 `./samples/run_local.sh`）
   仍为 **29+4+17+5=55 项全过、`LOCAL SAMPLE DEMO OK`**，真实 SIGKILL 退出码 -9，
   说明 `Store._apply` 抽成共用 `apply_record` 后原故事无回归。

## 8. 已知限制 / 未完成事项

- **未在本沙箱执行真实 Docker 构建与容器运行**（环境无 Docker 守护进程、无 root/sudo）。
  Compose/Dockerfile 逻辑与 `docker_demo.sh` 编排（含新增 `[7/7]` 修复段）已用等价进程
  垫片和本机 Flask 全流程验证（见 7.1 第 4 条）；`Dockerfile` 的 `COPY app /srv/app`
  会自动带上新增的 `app/repair.py`，无需改镜像。在有 Docker 的机器上首次
  `docker compose up --build` 会从 PyPI 安装 `Flask==3.0.3`（构建网络需可访问 PyPI
  或配置镜像源）。
- 修复功能的输入假设两份副本都是本应用 `PWAL` 帧格式的同一产线 WAL（帧头大端
  `magic+u32 len`、JSON 记录内含连续整数 `seq`）；非本格式/全盘镜像级损坏不在处理
  范围。同号内容不一致时**按设计硬拒绝**（不自动选“多数派”或任一副本），必须由维修员
  核对后重新提供副本——这与“指出首个问题序号、本次不给下载”的要求一致。
- 修复成功后的临时档写在服务容器/主机的 `/tmp/piece-wal-repair/<token>/wal.log`
  （可用环境变量 `REPAIR_STAGING_DIR` 改到数据卷内），下载路由按 token 取文件；
  当前不做定期清理（每次修复一个小目录，单份 WAL 远小于上传上限 128 MiB）。
  修复过程不修改在线服务的 `/data/wal.log`；装卷动作由维修员把下载档放入空卷完成
  （样例脚本已自动化这一步），页面未提供“直接覆盖当前卷”的按钮，避免误操作在线数据。
- 应用使用 Flask 内置多线程开发服务器（单进程 + 进程内锁），满足本任务的单线、样例与
  中小并发场景；若要多副本/多进程水平扩展，需要把 WAL 换成共享存储或加文件锁/外部队列，
  当前架构假设「一个服务进程挂载一个数据卷」，这与 Docker Compose 单服务+命名卷一致。
- 故障注入接口仅在 `FAULT_INJECTION=1` 时注册可用；生产部署不要开启该变量。
- 未做用户认证/权限与多产线隔离；需求只涉及单线。坏盘修复上传接口同样在该信任模型内
  （维修员在产线内网使用），生产若暴露到公网需先加认证与上传大小/频率限制。
- 时间戳为 UTC ISO-8601，页面按浏览器本地时区显示；班号为字符串、唯一、最长 40 字符。
