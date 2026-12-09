#!/usr/bin/env python3
"""写端乙（RPT-B）：一次性发送完整 64 KiB 报告，凭编号轮询回执。

独立 Linux 写端之一，只依赖标准库和同目录 wire.py。

- naive 轮次：乙的正文会被接收器算进甲那份（串报），乙拿不到回执；
- framed（修复后）轮次：完整帧按编号独立入账；若发现在自己之前已被
  串报破坏的流，接收器会重同步到本帧魔数；
- 重投策略：若发送后一段时间仍无回执（此前从未入账），按 TYPE 3 重发
  完整报告，接收器按编号去重，只入账一次，且该重投不计入修复重传预算。
"""
from __future__ import annotations

import argparse
import hashlib
import json
import signal
import sys
import time
import urllib.error
import urllib.request

sys.path.insert(0, __file__.rsplit("/", 1)[0])
from wire import TYPE_FULL, TYPE_RETRY, make_body, open_fifo, pack_frame, write_all  # noqa: E402

CHUNK = 8 * 1024
MAX_RETRIES = 3
WRITE_TIMEOUT = 45.0


def _terminate(signum, frame):  # noqa: ANN001
    print(f"[B] 收到信号 {signum}，退出（naive 串报场景下无回执是预期行为）", flush=True)
    raise SystemExit(0)


signal.signal(signal.SIGTERM, _terminate)
signal.signal(signal.SIGINT, _terminate)


def http_json(url: str) -> dict:
    req = urllib.request.Request(url, headers={"Accept": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=5) as resp:
            return json.loads(resp.read())
    except urllib.error.HTTPError as exc:
        try:
            return json.loads(exc.read())
        except Exception:
            return {"ok": False, "reason": f"HTTP {exc.code}"}
    except urllib.error.URLError as exc:
        return {"ok": False, "reason": str(exc)}


def main() -> int:
    ap = argparse.ArgumentParser(description="写端乙（完整报告 + 回执驱动重投）")
    ap.add_argument("--fifo", required=True)
    ap.add_argument("--base", required=True)
    ap.add_argument("--round", type=int, required=True)
    ap.add_argument("--id", default="RPT-B")
    ap.add_argument("--timeout", type=float, default=120.0)
    args = ap.parse_args()

    body = make_body(args.id, args.round)
    sha = hashlib.sha256(body).hexdigest()
    print(f"[B] 报告 {args.id} 就绪：64 KiB，sha256={sha}", flush=True)

    fd = open_fifo(args.fifo)
    overall = time.monotonic() + args.timeout
    for attempt in range(MAX_RETRIES + 1):
        ftype = TYPE_FULL if attempt == 0 else TYPE_RETRY
        try:
            n = write_all(fd, pack_frame(ftype, args.id, body), CHUNK,
                          timeout=min(WRITE_TIMEOUT, args.timeout))
        except TimeoutError as exc:
            print(f"[B] {exc}", flush=True)
            return 3
        print(f"[B] 第 {attempt + 1} 次发送（{n} 字节，TYPE {ftype}），轮询回执…", flush=True)

        # 首发送后等待较短，便于在甲暂停期间尽快完成修复后重投
        window = 6.0 if attempt == 0 else 10.0
        waited = 0.0
        while waited < window and time.monotonic() < overall:
            out = http_json(f"{args.base}/reports/{args.round}/{args.id}/receipt")
            if out.get("receipt_id"):
                print(f"[B] 已查到回执 {out['receipt_id']}，退出", flush=True)
                return 0
            time.sleep(0.5)
            waited += 0.5
        if time.monotonic() >= overall:
            break
        print("[B] 暂无回执，准备重投（若已入账接收器会按编号去重）", flush=True)

    print(f"[B] 重投 {MAX_RETRIES} 次后仍无回执，退出码 1", flush=True)
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
