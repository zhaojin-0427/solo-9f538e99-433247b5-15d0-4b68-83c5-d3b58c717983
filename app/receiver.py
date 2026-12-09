#!/usr/bin/env python3
"""FIFO 报告接收器 + Flask 本地交接页.

两个独立 Linux 写端共用同一个命名管道 (FIFO)，发送带编号与 SHA-256 的
64 KiB 校验报告。线上框格式::

    MAGIC(4) | TYPE(1) | LENGTH(>I,4) | SHA256(32) | BODY(LENGTH)

TYPE:
  0 = 完整报告 (full)
  1 = 修复重传前缀 (resend-prefix, 计入重传预算)
  2 = 放行后续传 (continuation)
  3 = 未获回执后的首次成功重投 (retry, 不计入重传预算)

工作模式:
  naive  —— 不做帧边界保护，按声明长度硬读，甲的半份会把乙的正文吞进来
            （串报）。
  framed —— 帧模式，严格按消息边界读，按编号缓冲；损坏报告只重传已收到的
            前半份 (≤32 KiB)，续传到达后按原编号/原摘要拼装入账。

修复可在流量在途时通过网页启用，回退从下一轮起生效；全程同一进程、同一 PID。
"""
from __future__ import annotations

import hashlib
import json
import os
import selectors
import struct
import threading
import time
from collections import deque
from datetime import datetime, timezone

from flask import Flask, Response, jsonify, render_template_string, request

FIFO_PATH = os.environ.get("FIFO_PATH", "/data/handover.fifo")
DATA_DIR = os.environ.get("DATA_DIR", "/data")
REPORT_DIR = os.path.join(DATA_DIR, "reports")
RESEND_DIR = os.path.join(DATA_DIR, "resend")
LISTEN_HOST = os.environ.get("LISTEN_HOST", "0.0.0.0")
LISTEN_PORT = int(os.environ.get("LISTEN_PORT", "8000"))

MAGIC = b"HRPT"
# magic(4) | type(1) | report_id(8 ASCII) | length(>I,4) | SHA256(32)
HEADER = struct.Struct(">4sBI8s32s")
HEADER_SIZE = HEADER.size           # 49
REPORT_SIZE = 64 * 1024
RESEND_BUDGET = REPORT_SIZE // 2    # 修复额外重传已发正文上限 32 KiB

TYPE_FULL, TYPE_PREFIX, TYPE_CONT, TYPE_RETRY = 0, 1, 2, 3
TYPE_NAME = {0: "full", 1: "resend-prefix", 2: "continuation", 3: "retry"}


def now_iso() -> str:
    return datetime.now(timezone.utc).astimezone().isoformat(timespec="seconds")


class Receiver:
    def __init__(self) -> None:
        self.lock = threading.RLock()
        self.stop = False
        self.pid = os.getpid()
        self.fifo_fd: int | None = None
        self.sel = selectors.DefaultSelector()

        # 模式与回退
        self.fix_enabled = False
        self.rollback_pending = False
        self.rollback_effective_round: int | None = None

        # 轮次与账本
        self.round_seq = 0
        self.rounds: dict[int, dict] = {}
        self.current_round: int | None = None
        self.round_epoch = 0
        self.release: set[str] = set()

        # 在途修复状态: report_id -> 前缀/摘要
        self.pending: dict[str, dict] = {}

        # 持久化字节缓冲：FIFO 读上来的所有字节先进这里，帧扫描基于缓冲区
        # 分片进行；部分 MAGIC 匹配跨读取保留，绝不把跨写端的帧误当垃圾丢弃。
        self._buf = bytearray()

        self.events: deque[dict] = deque(maxlen=4000)
        self._log("boot", f"接收器启动 PID={self.pid}，模式=naive（未修复）")

    # --------------------------- 工具 / 事件 ---------------------------
    def _log(self, level: str, msg: str) -> None:
        with self.lock:
            rid = self.current_round
            self.events.appendleft(
                {"ts": now_iso(), "round": rid, "level": level, "msg": msg}
            )

    def _round_obj(self, round_id: int | None = None) -> dict:
        rid = self.current_round if round_id is None else round_id
        return self.rounds[rid]

    # --------------------------- FIFO 生命周期 ---------------------------
    def setup_fifo(self) -> None:
        os.makedirs(REPORT_DIR, exist_ok=True)
        os.makedirs(RESEND_DIR, exist_ok=True)
        if os.path.exists(FIFO_PATH):
            os.remove(FIFO_PATH)
        os.mkfifo(FIFO_PATH)
        # 常驻读端全程非阻塞：写端全部关闭时只在 selector 上等待、不收 EOF，
        # 轮次切换、在途暂停、模式切换都能立即打断当前读取，PID 保持不变。
        fd = os.open(FIFO_PATH, os.O_RDONLY | os.O_NONBLOCK)
        self.fifo_fd = fd
        self.sel.register(fd, selectors.EVENT_READ)
        self._log("boot", f"FIFO 就绪: {FIFO_PATH} (fd={fd})")

    def _pump(self, abort, want: int) -> bool:
        """从 FIFO 取字节进持久缓冲，直到至少有 want 字节或中止。"""
        while len(self._buf) < want and not self.stop and not (abort and abort()):
            ready = self.sel.select(timeout=0.5)
            if not ready:
                continue
            try:
                chunk = os.read(self.fifo_fd, 65536)
            except BlockingIOError:
                continue
            if chunk:
                self._buf.extend(chunk)
        return len(self._buf) >= want and not (abort and abort()) and not self.stop

    def _take(self, n: int) -> bytes:
        out = bytes(self._buf[:n])
        del self._buf[:n]
        return out

    def _read_n(self, n: int, abort=None) -> bytes | None:
        """从持久缓冲精确取 n 字节（不够则先泵数据）。"""
        if not self._pump(abort, n):
            return None
        return self._take(n)

    def _find_magic(self, abort) -> bool:
        """在缓冲里定位下一帧 MAGIC；保留跨读取的部分匹配，只丢弃真正的垃圾。"""
        checked = 0
        while not self.stop and not (abort and abort()):
            idx = self._buf.find(MAGIC, checked)
            if idx >= 0:
                if idx:
                    self._log("warn", f"丢弃错位残留 {idx} 字节后定位到帧头")
                del self._buf[:idx]
                return True
            # 保留末尾可能是 MAGIC 前缀的部分，等待下一批字节
            keep = min(len(MAGIC) - 1, len(self._buf))
            checked = len(self._buf) - keep
            if not self._pump(abort, len(self._buf) + 1):
                return False
        return False

    # --------------------------- 读取线程主循环 ---------------------------
    def reader_loop(self) -> None:
        while not self.stop:
            # 没有进行中的轮次时绝不读取：避免轮次开始前抢读写端数据，
            # 导致 start_round 的 FIFO 排空追不回已进入读取缓冲的字节。
            if self.current_round is None:
                time.sleep(0.2)
                continue
            if self.fix_enabled:
                self._run_framed()
            else:
                self._run_naive()
            time.sleep(0.1)

    def _aborted(self, epoch: int) -> bool:
        """模式切换或轮次代号变化时，当前半成品读取立即作废。"""
        return self.stop or self.round_epoch != epoch

    def _scan_magic(self, abort) -> bytes | None:
        """从当前缓冲位置定位 MAGIC，仅用于 naive 坏帧头后的垃圾恢复。"""
        if not self._find_magic(abort):
            return None
        rest = self._read_n(HEADER_SIZE - len(MAGIC), abort=abort)
        if rest is None:
            return None
        return MAGIC + rest

    def _run_naive(self) -> None:
        """朴素模式：不识别消息边界，按声明长度硬读 —— 串报根因。

        严格从流位置读固定帧头，绝不扫描 MAGIC 跳过甲的半份；
        这样甲声明 64 KiB 却只来了 32 KiB 时，继续读到的乙的正文会被
        算进甲那份。仅当帧头本身损坏（残留垃圾）时才逐字节重新定位。
        """
        while not self.stop and not self.fix_enabled:
            epoch = self.round_epoch
            abort = lambda e=epoch: self._aborted(e) or self.fix_enabled  # noqa: E731
            hdr = self._read_n(HEADER_SIZE, abort=abort)
            if hdr is None:
                return
            magic, ftype, length, raw_id, digest = HEADER.unpack(hdr)
            if magic != MAGIC:
                self._log(
                    "error",
                    "naive 模式读到非法帧头（疑似上一轮残留），逐字节重新定位",
                )
                hdr = self._scan_magic(abort)
                if hdr is None:
                    return
                magic, ftype, length, raw_id, digest = HEADER.unpack(hdr)
            report_id = raw_id.rstrip(b"\x00").decode("ascii")
            body = self._read_n(length, abort=abort)
            if body is None:
                return
            self._ingest_full(ftype, report_id, length, digest, body, epoch)

    def _run_framed(self) -> None:
        """帧模式：逐消息定界、按编号缓冲，坏流靠 MAGIC 重同步。"""
        while not self.stop and self.fix_enabled:
            epoch = self.round_epoch
            abort = lambda e=epoch: self._aborted(e) or not self.fix_enabled  # noqa: E731
            hdr = self._resync_header(abort=abort)
            if hdr is None:
                return
            magic, ftype, length, raw_id, digest = hdr
            report_id = raw_id.rstrip(b"\x00").decode("ascii")
            body = self._read_n(length, abort=abort)
            if body is None:
                return
            if ftype in (TYPE_FULL, TYPE_RETRY):
                self._ingest_full(ftype, report_id, length, digest, body, epoch)
            elif ftype == TYPE_PREFIX:
                self._ingest_prefix(report_id, digest, body, epoch)
            elif ftype == TYPE_CONT:
                self._ingest_continuation(report_id, digest, body, epoch)
            else:
                self._log("error", f"未知帧类型 {ftype}，已丢弃 {length} 字节")

    def _resync_header(self, abort=None) -> tuple | None:
        """帧模式专用：基于持久缓冲定位 MAGIC，丢弃串报垃圾但不丢有效帧。"""
        if not self._find_magic(abort):
            return None
        hdr = self._read_n(HEADER_SIZE, abort=abort)
        if hdr is None:
            return None
        return HEADER.unpack(hdr)

    # --------------------------- 入账逻辑 ---------------------------
    def _ingest_full(self, ftype: int, report_id: str, length: int,
                     digest: bytes, body: bytes, epoch: int | None = None) -> None:
        rid = self.current_round
        if epoch is not None and epoch != self.round_epoch:
            self._log("warn", f"丢弃过期轮次的帧 {report_id}（轮次已切换）")
            return
        claimed = digest.hex()
        actual = hashlib.sha256(body).hexdigest()
        ok = len(body) == length and actual == claimed
        with self.lock:
            rnd = self._round_obj(rid)
            if ok:
                if report_id in rnd["reports"]:
                    self._log(
                        "warn",
                        f"重复投递 {report_id}（{TYPE_NAME.get(ftype, ftype)}），"
                        "忽略，不重复入账",
                    )
                    return
                kind = "retry" if ftype == TYPE_RETRY else "full"
                if kind == "retry":
                    rnd["redelivery_bytes"] += len(body)
                self._store_report(rid, report_id, body)
                rnd["reports"][report_id] = {
                    "id": report_id,
                    "length": len(body),
                    "sha256": actual,
                    "kind": kind,
                    "ts": now_iso(),
                }
                rnd["receipts"].append(self._receipt(rid, report_id, len(body), actual, kind))
                self._log(
                    "ok",
                    f"报告 {report_id} 入账（{kind}，{len(body)} 字节，"
                    f"sha256={actual[:16]}…）",
                )
            else:
                rnd["corrupt"][report_id] = {
                    "id": report_id,
                    "length_read": len(body),
                    "claimed_sha256": claimed,
                    "actual_sha256": actual,
                    "ts": now_iso(),
                }
                self._log(
                    "error",
                    f"报告 {report_id} 校验失败：声明 {length} 字节/摘要 {claimed[:16]}…，"
                    f"实读 {len(body)} 字节/摘要 {actual[:16]}…（疑似串报）",
                )

    def _ingest_prefix(self, report_id: str, prefix_digest: bytes, body: bytes,
                       epoch: int | None = None) -> None:
        with self.lock:
            if epoch is not None and epoch != self.round_epoch:
                self._log("warn", f"丢弃过期轮次的重传前缀 {report_id}")
                return
            rnd = self._round_obj()
            pref_sha = hashlib.sha256(body).hexdigest()
            if pref_sha != prefix_digest.hex():
                self._log("error", f"重传前缀 {report_id} 摘要不符，拒绝")
                return
            pend = self.pending.get(report_id)
            if pend is None:
                self._log("error", f"收到未知编号 {report_id} 的重传前缀，拒绝")
                return
            if pend.get("prefix") is not None:
                self._log("warn", f"重传前缀 {report_id} 重复到达，忽略且不重复计量")
                return
            pend["prefix"] = bytes(body)
            rnd["resend_bytes"] += len(body)
            over = rnd["resend_bytes"] > RESEND_BUDGET
            rnd["resend_budget_exceeded"] = rnd["resend_budget_exceeded"] or over
            self._log(
                "ok" if not over else "error",
                f"收到 {report_id} 重传前缀 {len(body)} 字节，累计重传 "
                f"{rnd['resend_bytes']}/{RESEND_BUDGET}"
                + ("（超预算！）" if over else ""),
            )

    def _ingest_continuation(self, report_id: str, rest_digest: bytes, body: bytes,
                             epoch: int | None = None) -> None:
        with self.lock:
            if epoch is not None and epoch != self.round_epoch:
                self._log("warn", f"丢弃过期轮次的续传 {report_id}")
                return
            rnd = self._round_obj()
            pend = self.pending.get(report_id)
            if pend is None or not pend.get("prefix"):
                self._log("error", f"收到无对应前缀的续传 {report_id}，拒绝")
                return
            if hashlib.sha256(body).hexdigest() != rest_digest.hex():
                self._log("error", f"续传 {report_id} 摘要不符，拒绝")
                return
            full = pend["prefix"] + bytes(body)
            full_sha = hashlib.sha256(full).hexdigest()
            if full_sha != pend["full_sha256"]:
                self._log(
                    "error",
                    f"拼装后 {report_id} 摘要 {full_sha[:16]}… 与原声明 "
                    f"{pend['full_sha256'][:16]}… 不符，拒绝入账",
                )
                return
            if report_id in rnd["reports"]:
                self._log("warn", f"{report_id} 已入账，重复续传忽略")
                return
            self._store_report(self.current_round, report_id, full)
            rnd["reports"][report_id] = {
                "id": report_id,
                "length": len(full),
                "sha256": full_sha,
                "kind": "assembled",
                "ts": now_iso(),
            }
            rnd["receipts"].append(
                self._receipt(self.current_round, report_id, len(full), full_sha, "assembled")
            )
            self.pending.pop(report_id, None)
            self._log(
                "ok",
                f"报告 {report_id} 前缀+续传拼装完成并按原编号入账（{len(full)} 字节，"
                f"sha256={full_sha[:16]}…）",
            )

    def _store_report(self, round_id: int, report_id: str, body: bytes) -> None:
        d = os.path.join(REPORT_DIR, f"round{round_id}")
        os.makedirs(d, exist_ok=True)
        path = os.path.join(d, f"{report_id}.bin")
        tmp = path + ".tmp"
        with open(tmp, "wb") as fh:
            fh.write(body)
        os.replace(tmp, path)

    @staticmethod
    def _receipt(round_id: int, report_id: str, nbytes: int, sha: str, kind: str) -> dict:
        return {
            "round": round_id,
            "id": report_id,
            "bytes": nbytes,
            "sha256": sha,
            "kind": kind,
            "receipt_id": f"R{round_id}-{report_id}-{sha[:12]}",
            "ts": now_iso(),
        }

    def _drain_fifo(self) -> int:
        """新轮次开始前排空上一轮留在 FIFO 和读取缓冲里的残留字节。"""
        drained = 0
        for _ in range(1000):
            try:
                chunk = os.read(self.fifo_fd, 65536)
            except BlockingIOError:
                break
            if not chunk:
                break
            drained += len(chunk)
        if self._buf:
            drained += len(self._buf)
            self._buf.clear()
        if drained:
            self._log("warn", f"新轮次开始前排空残留 {drained} 字节（FIFO+读取缓冲）")
        return drained

    # --------------------------- 控制面 ---------------------------
    def start_round(self, label: str) -> int:
        with self.lock:
            self.round_seq += 1
            rid = self.round_seq
            self._drain_fifo()
            self.round_epoch += 1
            self.rounds[rid] = {
                "label": label or f"round-{rid}",
                "started_at": now_iso(),
                "reports": {},
                "corrupt": {},
                "receipts": [],
                "resend_bytes": 0,
                "redelivery_bytes": 0,
                "resend_budget_exceeded": False,
            }
            self.current_round = rid
            self.release.clear()
            self.pending.clear()
            for fn in os.listdir(RESEND_DIR):
                os.remove(os.path.join(RESEND_DIR, fn))
            if self.rollback_pending and rid == self.rollback_effective_round:
                self.fix_enabled = False
                self.rollback_pending = False
                self.rollback_effective_round = None
                self._log("ok", f"第 {rid} 轮开始：回退生效，接收器回到 naive 模式（PID 不变）")
            else:
                mode = "framed（修复中）" if self.fix_enabled else "naive（未修复）"
                self._log("boot", f"第 {rid} 轮开始（{label or ''}），模式={mode}")
            return rid

    def enable_fix(self) -> dict:
        with self.lock:
            if self.fix_enabled:
                return {"ok": False, "reason": "修复已处于启用状态"}
            self.fix_enabled = True
            rnd = self._round_obj()
            reqs = []
            for report_id, info in list(rnd["corrupt"].items()):
                prefix_len = min(RESEND_BUDGET, info["length_read"])
                self.pending[report_id] = {
                    "full_sha256": info["claimed_sha256"],
                    "prefix_len": prefix_len,
                    "prefix": None,
                }
                req = {
                    "round": self.current_round,
                    "id": report_id,
                    "prefix_len": prefix_len,
                    "full_sha256": info["claimed_sha256"],
                }
                with open(os.path.join(RESEND_DIR, f"{report_id}.json"), "w") as fh:
                    json.dump(req, fh)
                reqs.append(req)
            self._log(
                "ok",
                f"修复已在途启用（framed 模式，PID={self.pid} 不变），"
                f"为 {len(reqs)} 份损坏报告生成重传请求: "
                + ", ".join(r["id"] for r in reqs),
            )
            return {"ok": True, "requests": reqs}

    def schedule_rollback(self) -> dict:
        with self.lock:
            if not self.fix_enabled:
                return {"ok": False, "reason": "当前未启用修复，无需回退"}
            if self.rollback_pending:
                return {"ok": False, "reason": "回退已调度，等待下一轮生效"}
            self.rollback_pending = True
            self.rollback_effective_round = self.round_seq + 1
            self._log(
                "warn",
                f"回退已调度：本轮继续 framed，第 {self.rollback_effective_round} "
                "轮起恢复 naive（PID 不变）",
            )
            return {"ok": True, "effective_round": self.rollback_effective_round}

    def release_writer(self, report_id: str) -> None:
        with self.lock:
            self.release.add(report_id)
            self._log("ok", f"已放行写端 {report_id}")

    def state_snapshot(self) -> dict:
        with self.lock:
            return {
                "pid": self.pid,
                "mode": "framed" if self.fix_enabled else "naive",
                "fix_enabled": self.fix_enabled,
                "rollback_pending": self.rollback_pending,
                "rollback_effective_round": self.rollback_effective_round,
                "current_round": self.current_round,
                "release": sorted(self.release),
                "resend_budget": RESEND_BUDGET,
                "rounds": self.rounds,
                "pending": sorted(self.pending.keys()),
                "events": list(self.events)[:80],
            }


# --------------------------- Flask 页面 / API ---------------------------
PAGE = """<!doctype html>
<html lang="zh-CN"><head><meta charset="utf-8">
<title>FIFO 报告交接台</title>
<style>
 body{font-family:system-ui,"PingFang SC","Microsoft YaHei",sans-serif;margin:24px;background:#f6f7f9;color:#1f2933}
 h1{font-size:20px} .card{background:#fff;border:1px solid #d9dee3;border-radius:8px;padding:16px;margin:12px 0}
 table{border-collapse:collapse;width:100%;font-size:13px} th,td{border:1px solid #d9dee3;padding:6px 8px;text-align:left}
 th{background:#eef1f4} code{background:#eef1f4;padding:1px 4px;border-radius:3px}
 .ok{color:#0a7d33;font-weight:600}.err{color:#c0392b;font-weight:600}.warn{color:#b26a00;font-weight:600}
 button{padding:6px 14px;border-radius:6px;border:1px solid #8a97a3;background:#fff;cursor:pointer}
 button.primary{background:#1d6fb8;color:#fff;border-color:#1d6fb8} button:disabled{opacity:.45;cursor:not-allowed}
 input{padding:6px;border:1px solid #8a97a3;border-radius:6px} .mono{font-family:ui-monospace,Menlo,Consolas,monospace;font-size:12px}
</style></head><body>
<h1>FIFO 校验报告本地交接台</h1>
<div class="card">
  <b>接收器 PID:</b> <code id="pid">{{ s.pid }}</code> &nbsp;|&nbsp;
  <b>模式:</b> <span id="mode" class="{{ 'ok' if s.fix_enabled else 'warn' }}">{{ 'framed（已修复）' if s.fix_enabled else 'naive（未修复）' }}</span>
  &nbsp;|&nbsp; <b>当前轮次:</b> <code id="round">{{ s.current_round }}</code>
  <span id="rb" {% if not s.rollback_pending %}style="display:none"{% endif %} class="warn"> — 回退将于第 {{ s.rollback_effective_round }} 轮生效</span>
  <p style="margin:10px 0 0">
  <form method="post" action="/rounds/start" style="display:inline">
    <input name="label" placeholder="轮次标签，如 cross/fix/rollback" size="22">
    <button class="primary" type="submit">开始新一轮</button></form>
  <form method="post" action="/control/fix" style="display:inline">
    <button id="btn-fix" type="submit" {% if not can_fix %}disabled{% endif %}>启用修复（在途）</button></form>
  <form method="post" action="/control/rollback" style="display:inline">
    <button id="btn-rb" type="submit" {% if not s.fix_enabled or s.rollback_pending %}disabled{% endif %}>回退（下一轮生效）</button></form>
  <form method="post" action="/control/release" style="display:inline">
    <input name="id" value="RPT-A" size="8"> <button type="submit">放行甲</button></form>
</div>

<div class="card">
  <b>重传计量（当前轮 {% if s.current_round %}#{{ s.current_round }}{% endif %}）</b><br>
  {% if rnd %}
  实际重传已发正文：<code>{{ rnd.resend_bytes }}</code> / {{ s.resend_budget }} 字节
  {% if rnd.resend_budget_exceeded %}<span class="err">超出预算！</span>{% else %}<span class="ok">未超 32 KiB</span>{% endif %}
  ；未获回执后的重投（不计入预算）：<code>{{ rnd.redelivery_bytes }}</code> 字节
  {% else %}<i>尚无进行中的轮次</i>{% endif %}
</div>

{% for rid, r in s.rounds.items()|reverse %}
<div class="card">
  <h3 style="margin:4px 0">第 {{ rid }} 轮 — {{ r.label|e }}</h3>
  <b>入账报告（{{ r.reports|length }} 份，各仅入账一次）：</b>
  <table><tr><th>编号</th><th>类型</th><th>字节</th><th>SHA-256</th><th>回执时间</th><th>下载</th></tr>
  {% for rep in r.reports.values() %}
  <tr><td>{{ rep.id|e }}</td><td>{{ rep.kind }}</td><td>{{ rep.length }}</td>
      <td class="mono">{{ rep.sha256 }}</td><td>{{ rep.ts }}</td>
      <td><a href="/reports/{{ rid }}/{{ rep.id|e }}/download">原件</a>
          · <a href="/reports/{{ rid }}/{{ rep.id|e }}/receipt">回执</a></td></tr>
  {% else %}<tr><td colspan="6"><i>暂无</i></td></tr>{% endfor %}</table>
  {% if r.corrupt %}
  <p class="err">损坏/半份：
  {% for c in r.corrupt.values() %}<code>{{ c.id }}</code>（实读 {{ c.length_read }}，声明摘要 {{ c.claimed_sha256[:16] }}…） {% endfor %}</p>
  {% endif %}
  <b>回执流：</b>
  <table><tr><th>回执号</th><th>编号</th><th>类型</th><th>字节</th><th>摘要</th></tr>
  {% for rc in r.receipts %}
  <tr><td class="mono">{{ rc.receipt_id }}</td><td>{{ rc.id|e }}</td><td>{{ rc.kind }}</td><td>{{ rc.bytes }}</td><td class="mono">{{ rc.sha256[:24] }}…</td></tr>
  {% endfor %}</table>
</div>
{% endfor %}

<div class="card"><b>事件流</b>
  <table style="margin-top:6px">{% for ev in s.events %}
  <tr><td class="mono">{{ ev.ts }}</td><td class="{{ 'err' if ev.level=='error' else ('warn' if ev.level=='warn' else 'ok') }}">{{ ev.level }}</td><td>{{ ev.msg|e }}</td></tr>
  {% endfor %}</table>
</div>
<script>
async function poll(){
  try{
    const r = await fetch('/state'); const j = await r.json();
    document.getElementById('pid').textContent = j.pid;
    document.getElementById('mode').textContent = j.mode === 'framed' ? 'framed（已修复）' : 'naive（未修复）';
    document.getElementById('mode').className = j.fix_enabled ? 'ok' : 'warn';
    document.getElementById('round').textContent = j.current_round;
    document.getElementById('btn-fix').disabled = j.fix_enabled;
    document.getElementById('btn-rb').disabled = !j.fix_enabled || j.rollback_pending;
    const rb = document.getElementById('rb');
    if (j.rollback_pending){ rb.style.display=''; rb.textContent=' — 回退将于第 '+j.rollback_effective_round+' 轮生效'; }
  }catch(e){}
}
setInterval(poll, 1000);
</script></body></html>"""


def create_app() -> tuple[Flask, Receiver]:
    rx = Receiver()
    rx.setup_fifo()
    threading.Thread(target=rx.reader_loop, name="fifo-reader", daemon=True).start()

    app = Flask(__name__)

    @app.get("/")
    def index():
        s = rx.state_snapshot()
        rnd = s["rounds"].get(s["current_round"]) if s["current_round"] else None
        can_fix = bool(rnd and rnd["corrupt"]) and not rx.fix_enabled
        return render_template_string(PAGE, s=s, rnd=rnd, can_fix=can_fix)

    @app.get("/health")
    def health():
        return jsonify(ok=True, pid=rx.pid, mode="framed" if rx.fix_enabled else "naive")

    @app.get("/state")
    def state():
        return jsonify(rx.state_snapshot())

    @app.post("/rounds/start")
    def start_round():
        rid = rx.start_round(request.form.get("label", "") or (request.json or {}).get("label", ""))
        if request.headers.get("Accept") == "application/json" or request.is_json:
            return jsonify(ok=True, round=rid)
        return (
            f'<p>第 {rid} 轮已开始。<a href="/">返回</a></p>',
            200,
            {"Content-Type": "text/html; charset=utf-8"},
        )

    @app.post("/control/fix")
    def control_fix():
        out = rx.enable_fix()
        if request.headers.get("Accept") == "application/json" or request.is_json:
            return jsonify(out), (200 if out["ok"] else 409)
        return f'<p>{out}</p><p><a href="/">返回</a></p>'

    @app.post("/control/rollback")
    def control_rollback():
        out = rx.schedule_rollback()
        if request.headers.get("Accept") == "application/json" or request.is_json:
            return jsonify(out), (200 if out["ok"] else 409)
        return f'<p>{out}</p><p><a href="/">返回</a></p>'

    @app.post("/control/release")
    def control_release():
        report_id = request.form.get("id", "") or (request.json or {}).get("id", "")
        rx.release_writer(report_id)
        if request.headers.get("Accept") == "application/json" or request.is_json:
            return jsonify(ok=True, released=report_id)
        return f'<p>已放行 {report_id}。<a href="/">返回</a></p>'

    @app.get("/resend/<int:round_id>/<report_id>")
    def resend_request(round_id: int, report_id: str):
        path = os.path.join(RESEND_DIR, f"{report_id}.json")
        if not os.path.exists(path):
            return jsonify(ok=False, reason="no request"), 404
        with open(path) as fh:
            req = json.load(fh)
        if req.get("round") != round_id:
            return jsonify(ok=False, reason="round mismatch"), 404
        return jsonify(req)

    @app.get("/reports/<int:round_id>/<report_id>/download")
    def download(round_id: int, report_id: str):
        path = os.path.join(REPORT_DIR, f"round{round_id}", f"{report_id}.bin")
        if not os.path.exists(path):
            return jsonify(ok=False, reason="not found"), 404
        with open(path, "rb") as fh:
            body = fh.read()
        return Response(
            body,
            headers={
                "Content-Type": "application/octet-stream",
                "Content-Disposition": f'attachment; filename="{report_id}.bin"',
                "X-SHA256": hashlib.sha256(body).hexdigest(),
            },
        )

    @app.get("/reports/<int:round_id>/<report_id>/receipt")
    def receipt(round_id: int, report_id: str):
        rnd = rx.rounds.get(round_id)
        if not rnd:
            return jsonify(ok=False, reason="round not found"), 404
        for rc in rnd["receipts"]:
            if rc["id"] == report_id:
                return jsonify(rc)
        return jsonify(ok=False, reason="no receipt"), 404

    return app, rx


if __name__ == "__main__":
    app, rx = create_app()
    try:
        app.run(host=LISTEN_HOST, port=LISTEN_PORT, threaded=True, use_reloader=False)
    finally:
        rx.stop = True
