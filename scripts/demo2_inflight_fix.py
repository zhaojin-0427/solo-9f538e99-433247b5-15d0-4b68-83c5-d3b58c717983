#!/usr/bin/env python3
"""场景 2：在途修复（framed 模式运行时启用，同一 FIFO、同一 PID）。

1. 新一轮开始，甲发完前 32 KiB 暂停，乙开送 —— 接收器再次读到半份并串报；
2. 网页 API 启用修复：接收器切到 framed，按 MAGIC 重同步，生成甲的
   重传请求（只重传已收到的 32 KiB 前缀）；
3. 甲未放行期间，乙在帧模式下重投完整报告，凭编号下载到原件；
4. 随后放行甲：甲重传前缀（≤32 KiB，计入重传预算）+ 续传，按原编号、
   原 SHA-256 拼装取回，两份报告各只入账一次；
5. 校验重传计量、回执、下载原件的字节/摘要，以及全程 PID 不变。
"""
from __future__ import annotations

import hashlib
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
sys.path.insert(0, os.path.join(HERE, "..", "app"))
from wire import make_body  # noqa: E402

BUDGET = 32 * 1024


def api(path: str, method: str = "GET", data: dict | None = None) -> dict:
    body = json.dumps(data).encode() if data is not None else None
    req = urllib.request.Request(
        BASE + path, data=body, method=method,
        headers={"Content-Type": "application/json", "Accept": "application/json"},
    )
    with urllib.request.urlopen(req, timeout=10) as resp:
        return json.loads(resp.read())


def wait_for(predicate, timeout: float = 30.0, interval: float = 0.5):
    end = time.monotonic() + timeout
    last = None
    while time.monotonic() < end:
        last = predicate()
        if last:
            return last
        time.sleep(interval)
    raise AssertionError(f"条件等待超时: {last}")


def main() -> int:
    # 清理此前失败试跑可能残留的写端，避免它们向新轮次的 FIFO 写旧帧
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
    rid = api("/rounds/start", "POST", {"label": "inflight-fix"})["round"]
    print(f"[demo2] 开始第 {rid} 轮（naive 起手），PID={pid0}")

    log_dir = os.environ.get("LOG_DIR", os.path.join(os.path.dirname(__file__), "..", "runs"))
    os.makedirs(log_dir, exist_ok=True)
    a_log = open(os.path.join(log_dir, "writer_a.live.log"), "w")
    b_log = open(os.path.join(log_dir, "writer_b.live.log"), "w")
    a = subprocess.Popen(
        [PY, "-I", os.path.join(APP, "writer_a.py"), "--fifo", FIFO,
         "--base", BASE, "--round", str(rid), "--timeout", "90"],
        stdout=a_log, stderr=subprocess.STDOUT, text=True,
    )
    time.sleep(2.0)
    b = subprocess.Popen(
        [PY, "-I", os.path.join(APP, "writer_b.py"), "--fifo", FIFO,
         "--base", BASE, "--round", str(rid), "--timeout", "90"],
        stdout=b_log, stderr=subprocess.STDOUT, text=True,
    )

    # 等接收器读到甲那半份并产生损坏报告 —— 此时网页上的“启用修复”才可点
    wait_for(lambda: api("/state")["rounds"][str(rid)]["corrupt"])
    st = api("/state")
    print("[demo2] 串报已复现：", json.dumps(st["rounds"][str(rid)]["corrupt"],
                                              ensure_ascii=False))

    fix = api("/control/fix", "POST", {})
    assert fix["ok"], fix
    print("[demo2] 修复已在途启用，重传请求：", json.dumps(fix["requests"],
                                                           ensure_ascii=False))
    assert api("/health")["pid"] == pid0

    # 甲未放行：乙应能在帧模式重投成功并凭编号下载原件
    wait_for(lambda: "RPT-B" in api("/state")["rounds"][str(rid)]["reports"])
    with urllib.request.urlopen(f"{BASE}/reports/{rid}/RPT-B/download") as resp:
        got_b = resp.read()
        hdr_sha = resp.headers["X-SHA256"]
    want_b = make_body("RPT-B", rid)
    assert got_b == want_b and hashlib.sha256(got_b).hexdigest() == hdr_sha
    print(f"[demo2] 甲未放行，乙已送完并下载原件（{len(got_b)} 字节，"
          f"sha256={hdr_sha[:16]}…）")

    # 放行甲
    api("/control/release", "POST", {"id": "RPT-A"})
    wait_for(lambda: "RPT-A" in api("/state")["rounds"][str(rid)]["reports"],
             timeout=40)

    aout, _ = a.communicate(timeout=30)
    bout, _ = b.communicate(timeout=30)
    a_log.close()
    b_log.close()
    with open(os.path.join(log_dir, "writer_a.live.log")) as fh:
        print(fh.read().strip())
    with open(os.path.join(log_dir, "writer_b.live.log")) as fh:
        print(fh.read().strip())

    st = api("/state")
    rnd = st["rounds"][str(rid)]
    assert set(rnd["reports"]) == {"RPT-A", "RPT-B"}
    # 各只入账一次
    receipts = [rc["id"] for rc in rnd["receipts"]]
    assert receipts.count("RPT-A") == 1 and receipts.count("RPT-B") == 1, receipts

    # 甲按原编号、原摘要取回
    want_a = make_body("RPT-A", rid)
    want_a_sha = hashlib.sha256(want_a).hexdigest()
    assert rnd["reports"]["RPT-A"]["sha256"] == want_a_sha
    with urllib.request.urlopen(f"{BASE}/reports/{rid}/RPT-A/download") as resp:
        got_a = resp.read()
    assert got_a == want_a

    # 重传计量：修复额外重传的已发正文 ≤ 32 KiB
    assert rnd["resend_bytes"] <= BUDGET, rnd["resend_bytes"]
    assert not rnd["resend_budget_exceeded"]
    print(f"[demo2] 实际重传 {rnd['resend_bytes']} 字节（预算 {BUDGET}），"
          f"未获回执重投 {rnd['redelivery_bytes']} 字节（不计入预算）")

    # 回执内容核对
    rc_a = api(f"/reports/{rid}/RPT-A/receipt")
    rc_b = api(f"/reports/{rid}/RPT-B/receipt")
    assert rc_a["sha256"] == want_a_sha and rc_a["bytes"] == 64 * 1024
    assert rc_b["receipt_id"].startswith(f"R{rid}-RPT-B-")
    print("[demo2] 回执：", rc_a["receipt_id"], "|", rc_b["receipt_id"])
    assert api("/health")["pid"] == pid0
    print("[demo2] PASS：在途修复成功，甲乙各入账一次，PID 全程不变")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
