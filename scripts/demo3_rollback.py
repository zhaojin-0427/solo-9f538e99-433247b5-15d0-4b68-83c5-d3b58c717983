#!/usr/bin/env python3
"""场景 3：回退从下一轮起生效（本轮仍保持修复）。

1. 在修复仍启用的当前轮调度回退，确认模式当场不变；
2. 开始新一轮：接收器应自动回到 naive（PID 不变），并再次复现串报；
3. 全程轮询 /health 与 /state，确认无服务错误。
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
    assert api("/health")["mode"] == "framed", "本场景前必须已启用修复"
    rb = api("/control/rollback", "POST", {})
    assert rb["ok"], rb
    eff = rb["effective_round"]
    assert api("/health")["mode"] == "framed", "回退不应影响当前轮"
    print(f"[demo3] 回退已调度，第 {eff} 轮生效；当前仍为 framed，PID={pid0}")

    rid = api("/rounds/start", "POST", {"label": "rollback-round"})["round"]
    assert rid == eff
    assert api("/health")["mode"] == "naive", "新轮次必须回到 naive"
    assert api("/health")["pid"] == pid0, "回退不得改变 PID"
    print(f"[demo3] 第 {rid} 轮开始：模式已回退 naive，PID 仍为 {pid0}")

    a = subprocess.Popen(
        [PY, "-I", os.path.join(APP, "writer_a.py"), "--fifo", FIFO,
         "--base", BASE, "--round", str(rid), "--timeout", "20"],
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
    )
    time.sleep(2.0)
    b = subprocess.Popen(
        [PY, "-I", os.path.join(APP, "writer_b.py"), "--fifo", FIFO,
         "--base", BASE, "--round", str(rid), "--timeout", "20"],
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
    )
    deadline = time.monotonic() + 40
    while time.monotonic() < deadline:
        if "RPT-A" in api("/state")["rounds"][str(rid)]["corrupt"]:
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

    rnd = api("/state")["rounds"][str(rid)]
    assert rnd["corrupt"].get("RPT-A"), "naive 回退后应再次串报"
    assert "RPT-B" not in rnd["reports"]
    print("[demo3] 回退后串报复现：", json.dumps(rnd["corrupt"], ensure_ascii=False))

    # 持续查询无服务错误
    for _ in range(6):
        h = api("/health")
        assert h["ok"] and h["pid"] == pid0
        api("/state")
        time.sleep(0.3)
    print(aout.strip().splitlines()[-1])
    print(bout.strip().splitlines()[-1])
    print("[demo3] PASS：回退仅在下一轮生效，PID 不变，持续查询无错误")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
