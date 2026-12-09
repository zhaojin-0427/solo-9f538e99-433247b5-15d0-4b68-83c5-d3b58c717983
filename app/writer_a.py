#!/usr/bin/env python3
"""写端甲（RPT-A）：可在发完前 32 KiB 后暂停，轮询接收器修复/放行指令。

独立 Linux 写端之一，只依赖标准库和同目录 wire.py。

流程（naive 轮次 / 在途修复轮次通用）：
  1. 打开共享 FIFO，发送完整帧的前 32 KiB 正文后暂停；
  2. 轮询接收器：
       - 未启用修复：保持暂停（半份留在管道里，接收器会串报）；
       - 已启用修复且存在本编号的重传请求：重传“已发前缀”（TYPE 1，
         正文 32 KiB，计入接收器重传预算），然后等待放行；
       - 放行后：发送剩余 32 KiB 续传（TYPE 2），凭编号轮询回执并退出。
  3. 已入账（任何路径）则立即退出，保证同一编号只入账一次。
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
from wire import (  # noqa: E402
    HEADER_SIZE, TYPE_CONT, TYPE_FULL, TYPE_PREFIX, make_body,
    open_fifo, pack_frame, split_report, write_all,
)

PAUSE_AT = 32 * 1024
CHUNK = 8 * 1024
WRITE_TIMEOUT = 45.0


def _terminate(signum, frame):  # noqa: ANN001
    print(f"[A] 收到信号 {signum}，退出（半份留在管道中由接收器处置）", flush=True)
    raise SystemExit(0)


signal.signal(signal.SIGTERM, _terminate)
signal.signal(signal.SIGINT, _terminate)


def http_json(url: str, method: str = "GET", data: dict | None = None) -> dict:
    body = json.dumps(data).encode() if data is not None else None
    req = urllib.request.Request(
        url, data=body, method=method,
        headers={"Content-Type": "application/json", "Accept": "application/json"},
    )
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


def has_receipt(base: str, round_id: int, report_id: str) -> dict | None:
    out = http_json(f"{base}/reports/{round_id}/{report_id}/receipt")
    return out if out.get("receipt_id") else None


def main() -> int:
    ap = argparse.ArgumentParser(description="写端甲（带暂停/重传/放行）")
    ap.add_argument("--fifo", required=True)
    ap.add_argument("--base", required=True, help="接收器基址，如 http://127.0.0.1:8000")
    ap.add_argument("--round", type=int, required=True)
    ap.add_argument("--id", default="RPT-A")
    ap.add_argument("--timeout", type=float, default=120.0)
    args = ap.parse_args()

    body = make_body(args.id, args.round)
    full_sha = hashlib.sha256(body).hexdigest()
    prefix, rest = split_report(body, PAUSE_AT)
    prefix_sha = hashlib.sha256(prefix).hexdigest()
    rest_sha = hashlib.sha256(rest).hexdigest()
    print(f"[A] 报告 {args.id} 就绪：64 KiB，sha256={full_sha}", flush=True)

    fd = open_fifo(args.fifo)
    # 第一步：发完整帧的帧头 + 前 32 KiB，制造“半份在途”
    frame_head = pack_frame(TYPE_FULL, args.id, body)[:HEADER_SIZE]
    try:
        write_all(fd, frame_head, CHUNK, timeout=WRITE_TIMEOUT)
        written_prefix = write_all(fd, prefix, CHUNK, timeout=WRITE_TIMEOUT)
    except TimeoutError as exc:
        print(f"[A] {exc}", flush=True)
        return 3
    print(f"[A] 已发送前 {written_prefix} 字节，暂停并轮询接收器…", flush=True)

    deadline = time.monotonic() + args.timeout
    prefix_resent = False
    released = False
    while time.monotonic() < deadline:
        rcpt = has_receipt(args.base, args.round, args.id)
        if rcpt:
            print(f"[A] 已查到回执 {rcpt['receipt_id']}，退出", flush=True)
            return 0
        state = http_json(f"{args.base}/state")
        fix_on = state.get("fix_enabled", False)
        released = args.id in state.get("release", [])

        # 阶段 1：修复启用后，必须先把已发前缀重传成功（计入接收器预算）
        if fix_on and not prefix_resent:
            req = http_json(f"{args.base}/resend/{args.round}/{args.id}")
            if req.get("prefix_len") == PAUSE_AT:
                try:
                    n = write_all(fd, pack_frame(TYPE_PREFIX, args.id, prefix,
                                                 bytes.fromhex(prefix_sha)), CHUNK,
                                  timeout=WRITE_TIMEOUT)
                except TimeoutError as exc:
                    print(f"[A] {exc}", flush=True)
                    return 3
                print(f"[A] 修复已启用：重传已发前缀 {n} 字节（TYPE 1，计入预算）",
                      flush=True)
                prefix_resent = True
            # 请求文件尚未就绪则下轮再查，绝不跳到续传
            time.sleep(0.5)
            continue

        # 阶段 2：只有放行后才发送剩余 32 KiB 续传
        if released:
            try:
                n = write_all(fd, pack_frame(TYPE_CONT, args.id, rest,
                                             bytes.fromhex(rest_sha)), CHUNK,
                              timeout=WRITE_TIMEOUT)
            except TimeoutError as exc:
                print(f"[A] {exc}", flush=True)
                return 3
            print(f"[A] 已放行：发送续传 {n} 字节（TYPE 2），等待入账…", flush=True)
            for _ in range(60):
                rcpt = has_receipt(args.base, args.round, args.id)
                if rcpt:
                    print(f"[A] 已查到回执 {rcpt['receipt_id']}，退出", flush=True)
                    return 0
                time.sleep(0.5)
            print("[A] 超时未查到回执", flush=True)
            return 2
        time.sleep(0.5)

    print("[A] 总超时", flush=True)
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
