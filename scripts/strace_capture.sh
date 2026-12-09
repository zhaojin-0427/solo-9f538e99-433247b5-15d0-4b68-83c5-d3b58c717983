#!/usr/bin/env bash
# 用 strace 抓取串报发生时两个写端对共享 FIFO 的真实 read/write 系统调用。
# 输出到 runs/strace/ 下，便于人工核对“甲只写 32KiB 就停、乙的字节被算进甲”。
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
PY="${PYTHON:-$ROOT/.venv/bin/python}"
STRACE="${STRACE:-$ROOT/.tools/strace-root/usr/bin/strace}"
SLIB="$ROOT/.tools/strace-root/usr/lib/x86_64-linux-gnu"
OUT="$ROOT/runs/strace"
FIFO="${FIFO_PATH:-$ROOT/runs/data/handover.fifo}"
BASE="${RX_BASE:-http://127.0.0.1:8000}"
mkdir -p "$OUT"

# 容器内 strace 在 PATH；本地用解包到 .tools 的 strace + LD_LIBRARY_PATH
run_strace() {
  if command -v strace >/dev/null 2>&1 && [ -z "${STRACE:-}" ]; then
    strace "$@"
  else
    LD_LIBRARY_PATH="$SLIB" "$STRACE" "$@"
  fi
}

RID=$(curl -s -X POST -H 'Content-Type: application/json' -d '{"label":"strace-cross"}' \
  "$BASE/rounds/start" | "$PY" -c "import json,sys;print(json.load(sys.stdin)['round'])")
echo "[strace] 轮次 $RID"

# 甲：strace 追踪 write/openat，发完前 32KiB 暂停
run_strace -ff -ttt -e trace=openat,write,read,close \
  -o "$OUT/writer_a.trace" "$PY" -I "$ROOT/app/writer_a.py" \
  --fifo "$FIFO" --base "$BASE" --round "$RID" --timeout 40 \
  > "$OUT/writer_a.stdout" 2>&1 &
APID=$!
sleep 3

# 乙：独立 strace 进程，写完整 64KiB
run_strace -ff -ttt -e trace=openat,write,read,close \
  -o "$OUT/writer_b.trace" "$PY" -I "$ROOT/app/writer_b.py" \
  --fifo "$FIFO" --base "$BASE" --round "$RID" --timeout 15 \
  > "$OUT/writer_b.stdout" 2>&1 || true

# 等串报损坏记录出现
for _ in $(seq 1 40); do
  if curl -s "$BASE/state" | "$PY" -c "import json,sys;sys.exit(0 if 'RPT-A' in json.load(sys.stdin)['rounds']['$RID']['corrupt'] else 1)"; then
    break
  fi
  sleep 0.5
done
kill "$APID" 2>/dev/null || true
wait "$APID" 2>/dev/null || true

echo
echo "===== 甲（RPT-A）对 FIFO 的写调用（应止于 32KiB+帧头）====="
grep -h 'write(' "$OUT"/writer_a.trace* | grep -v '= 0$' | head -12
echo
echo "===== 乙（RPT-B）对 FIFO 的写调用（完整 64KiB+帧头）====="
grep -h 'write(' "$OUT"/writer_b.trace* | grep -v '= 0$' | head -12
echo
echo "===== 接收器视角的串报结论 ====="
curl -s "$BASE/state" | "$PY" -c "
import json,sys
r=json.load(sys.stdin)['rounds']['$RID']
for c in r['corrupt'].values():
    print(f\"损坏报告 {c['id']}：实读 {c['length_read']} 字节，声明摘要 {c['claimed_sha256'][:16]}… 实际摘要 {c['actual_sha256'][:16]}…\")
print('乙入账情况:', list(r['reports']))
"
echo
echo "[strace] 完整追踪文件位于 $OUT/"
