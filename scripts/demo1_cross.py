#!/usr/bin/env python3
"""场景 1：串报复现（naive 模式，不启用修复）。

甲发送帧头+前 32 KiB 后暂停，乙随即把完整 64 KiB 报告写入同一个 FIFO。
朴素接收器按甲声明的 64 KiB 硬读，把乙的正文吞进甲那份，产生一份
校验失败的损坏报告；乙拿不到回执。
"""
from __future__ import annotations

import json
import os
import subprocess
import sys
import time
import urllib.request

BASE = os.environ.get("RX_BASE", "http://127.0.0.1:8000")
FIFO = os.environ.get("FIFO_PATH", "/workspace/runs/data/handover.fifo")
PY = os.environ.get("PYTHON", sys.executable)
HERE = os.path.dirname(os.path.abspath(__file__))
APP = os.path.join(HERE, "..", "app")


def api(path: str, method: str = "GET", data: dict | None = None) -> dict:
    body = json.dumps(data).encode() if data is not None else None
    req = urllib.request.Request(
        BASE + path, data=body, method=method,
        headers={"Content-Type": "application/json", "Accept": "application/json"},
    )
    with urllib.request.urlopen(req, timeout=10) as resp:
        return json.loads(resp.read())


def main() -> int:
    me = os.getpid()
    for line in os.popen("ps -eo pid,args").read().splitlines():
        if "writer_a.py" in line or "writer_b.py" in line:
            try:
                pid = int(line.split(None, 1)[0])
            except ValueError:
                continue
            if pid != me:
                os.kill(pid, 9)
    time.sleep(0.5)

    pid0 = api("/health")["pid"]
    rid = api("/rounds/start", "POST", {"label": "cross-naive"})["round"]
    print(f"[demo1] 开始第 {rid} 轮（naive），接收器 PID={pid0}")

    a = subprocess.Popen(
        [PY, "-I", os.path.join(APP, "writer_a.py"), "--fifo", FIFO,
         "--base", BASE, "--round", str(rid), "--timeout", "25"],
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
    )
    time.sleep(2.0)  # 等甲把前 32 KiB 送进管道并暂停
    b = subprocess.Popen(
        [PY, "-I", os.path.join(APP, "writer_b.py"), "--fifo", FIFO,
         "--base", BASE, "--round", str(rid), "--timeout", "25"],
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
    )
    # 轮询到甲编号的串报损坏后，再终止两个写端（naive 模式下等不到回执）
    deadline = time.monotonic() + 40
    while time.monotonic() < deadline:
        corrupt = api("/state")["rounds"][str(rid)]["corrupt"]
        if "RPT-A" in corrupt:
            break
        time.sleep(0.5)
    a.terminate()
    b.terminate()
    try:
        aout, _ = a.communicate(timeout=15)
        bout, _ = b.communicate(timeout=15)
    except subprocess.TimeoutExpired:
        a.kill(); b.kill()
        aout, _ = a.communicate()
        bout, _ = b.communicate()
    print(aout.strip())
    print(bout.strip())

    st = api("/state")
    rnd = st["rounds"][str(rid)]
    print("\n[demo1] 轮次结果：")
    print(json.dumps({"reports": rnd["reports"], "corrupt": rnd["corrupt"]},
                     ensure_ascii=False, indent=2))
    assert api("/health")["pid"] == pid0, "接收器 PID 不应变化"
    assert len(rnd["corrupt"]) == 1, "应有 1 份串报损坏报告"
    cid = next(iter(rnd["corrupt"]))
    assert cid == "RPT-A", f"损坏报告应挂在甲的编号上，实际 {cid}"
    assert rnd["corrupt"]["RPT-A"]["length_read"] == 64 * 1024
    assert "RPT-B" not in rnd["reports"], "乙在 naive 模式不应入账"
    print("[demo1] PASS：甲的半份吞掉了乙的正文，乙无回执，PID 不变")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
