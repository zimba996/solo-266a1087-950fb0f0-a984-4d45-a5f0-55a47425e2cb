# 坏盘修复 · 随附副本样例（可直接在页面上传）

这些文件由 `samples/repair_demo.py` 的同一套造数/损坏逻辑生成，对应一条 12 个序号、
含一次撤销合并的产线 R（R00=10，R01=20，误开 R02=5，正常班 R03=13；
撤销 R02 后 R01+R02=25）。在网页「🛠 坏盘修复」卡片中选择对应两份文件、
填写末号后提交即可复现；也可用 `./samples/repair_demo.sh` 一键自动生成并实测
装卷续写与冲突拒绝。

| 用例 | 副本 A | 副本 B | 末号 | 预期结果 |
|---|---|---|---|---|
| 副本互补（成功） | `complement-A.log`（第 4 号中段 CRC 坏帧 + 截断末帧，1681 B） | `complement-B.log`（第 8 号中段 CRC 坏帧 + 另一段截断末帧，1661 B） | `12` | HTTP 200；累计读取 3342 B、写入临时档 1620 B；第 4 号取 B、第 8 号取 A；给出 `wal.log` 下载 |
| 末号冲突（拒绝） | `conflict-last-A.log`（干净源档，末号 qty=2） | `conflict-last-B.log`（第 12 号为同序号异文，qty=99） | `12` | HTTP 409；首个问题序号 `#12` `content_conflict`，展示 qty/ref 差异，无下载 |
| 缺号（拒绝） | `missing-seq-A.log` | `missing-seq-B.log`（两份都缺第 3 号 CHANGE） | `12` | HTTP 422；首个问题序号 `#3` `missing_seq`，无下载 |
| 回放错误（拒绝） | `replay-bad-shift-A.log` | `replay-bad-shift-B.log`（第 2 号 PIECE 指向不存在的班单 GHOST） | `2` | HTTP 422；首个问题序号 `#2` `replay_error`，无下载 |

成功用例下载的 `wal.log` 放入空数据卷（容器内 `/data/wal.log`）启动服务后：
`GET /api/shifts/R01` 与 `/api/shifts/R02` 都返回合并后产量 25，`R00=10`、
`R03=13`；可继续报件（下一序号 13 归入当前班 R03），重启后新报件仍在。

> 说明：这些是**合成样例**，帧格式与线上 `app/wal.py` 完全一致
> （`PWAL` + u32 body_len + JSON + crc32）。真实坏盘副本请直接上传维修员
> 手头的两份 `wal.log`，末号以最后一张成功回执的序号为准。
