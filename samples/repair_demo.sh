#!/usr/bin/env bash
# 坏盘双副本修复 · 本机端到端样例（自动准备带 Flask 的 Python 环境）。
#
# 真实执行：
#   1) 用 app.store 造一条 12 序号产线（含撤销合并），导出真实 wal.log；
#   2) 生成「副本互补」一对副本（中段 CRC 坏帧 + 各自截断末帧），
#      以及「末号冲突」副本和缺号 / 回放错误坏例；
#   3) 启动真实 Flask 服务（原网页 + /api/repair/recover），multipart 上传：
#      互补成功 → 下载 wal.log（核对读取/写入字节数与逐号来源）；
#      末号冲突 / 缺号 / 回放错误 → 返回首个问题序号、无下载；
#   4) 把下载档放入全新空数据目录，启动第二个真实 Flask 服务：
#      按原班号核对产量与撤销合并结果 → 续写报件（序号 13）→ 重启验证持久。
#
# 用法：  ./samples/repair_demo.sh [额外参数透传给 repair_demo.py local]
# 例如：  ./samples/repair_demo.sh --workdir /tmp/repair-sample
set -euo pipefail

cd "$(dirname "$0")/.."

if [ -x ".venv/bin/python" ]; then
  PYBIN=".venv/bin/python"
elif command -v uv >/dev/null 2>&1; then
  echo "==> 检测到 uv：创建 .venv 并安装 requirements.txt"
  uv venv .venv
  uv pip install --python .venv/bin/python -r requirements.txt
  PYBIN=".venv/bin/python"
elif command -v python3 >/dev/null 2>&1; then
  echo "==> 使用 python3 -m venv 创建 .venv"
  python3 -m venv .venv
  .venv/bin/python -m pip install --upgrade pip
  .venv/bin/pip install -r requirements.txt
  PYBIN=".venv/bin/python"
else
  echo "未找到 python3。请安装 Python 3.10+ 或 uv 后重试。" >&2
  exit 127
fi

"$PYBIN" -c "import flask; print('Flask', flask.__version__)" 2>/dev/null || \
  echo "（无法读取 Flask 版本，继续运行；如失败请检查依赖安装）"

exec "$PYBIN" samples/repair_demo.py local --workdir .sample-run/repair "$@"
