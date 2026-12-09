"""写端共享的线格式工具（仅标准库）。

两个写端是各自独立的 Linux 进程/入口脚本，只通过本模块复用帧定义；
也可以把本文件分别复制到两个写端目录而不影响“独立写端”的性质。
"""
from __future__ import annotations

import hashlib
import os
import random
import struct
import time

MAGIC = b"HRPT"
# magic(4) | type(1) | report_id(8) | length(>I,4) | sha256(32)
HEADER = struct.Struct(">4sBI8s32s")
HEADER_SIZE = HEADER.size
REPORT_SIZE = 64 * 1024

TYPE_FULL, TYPE_PREFIX, TYPE_CONT, TYPE_RETRY = 0, 1, 2, 3


def make_body(report_id: str, round_id: int) -> bytes:
    """生成确定性的 64 KiB 报告正文（同一编号+轮次每次字节一致）。

    正文以编号/轮次/摘要的 ASCII 元信息开头，便于人工核对；
    并保证正文中不出现帧魔数，方便接收器重同步。
    """
    seed = int(hashlib.sha256(f"{report_id}:{round_id}".encode()).hexdigest(), 16)
    rng = random.Random(seed)
    payload = bytes(rng.getrandbits(8) for _ in range(REPORT_SIZE - 96))
    meta = f"{report_id}|round={round_id}|size={REPORT_SIZE}|".encode("ascii")
    meta = meta.ljust(96, b".")
    body = meta + payload
    assert len(body) == REPORT_SIZE
    # 极小概率魔数出现在随机载荷里，出现就换一个盐值重生成
    while MAGIC in body:
        rng.seed(rng.getrandbits(64))
        payload = bytes(rng.getrandbits(8) for _ in range(REPORT_SIZE - 96))
        body = meta + payload
    return body


def pack_frame(ftype: int, report_id: str, body: bytes, digest: bytes | None = None) -> bytes:
    if digest is None:
        digest = hashlib.sha256(body).digest()
    rid = report_id.encode("ascii")[:8].ljust(8, b"\x00")
    return HEADER.pack(MAGIC, ftype, len(body), rid, digest) + body


def split_report(body: bytes, prefix_len: int) -> tuple[bytes, bytes]:
    return body[:prefix_len], body[prefix_len:]


def open_fifo(path: str) -> int:
    """打开共享 FIFO 写端；接收器常驻读端，故不会收到 EOF。"""
    return os.open(path, os.O_WRONLY)


def write_all(fd: int, data: bytes, chunk_size: int = 8192, delay: float = 0.0,
              timeout: float = 60.0) -> int:
    """分块写入，模拟真实慢写端；带总超时，避免在满管道上无限阻塞。

    返回已写入字节数；超时抛 TimeoutError，由调用方决定退出码。
    """
    import selectors

    total = 0
    view = memoryview(data)
    deadline = time.monotonic() + timeout
    sel = selectors.DefaultSelector()
    sel.register(fd, selectors.EVENT_WRITE)
    os.set_blocking(fd, False)
    try:
        while total < len(data):
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError(f"FIFO 写入超时，已写 {total}/{len(data)} 字节")
            if not sel.select(timeout=min(0.5, remaining)):
                continue
            try:
                n = os.write(fd, view[total:total + chunk_size])
            except BlockingIOError:
                continue
            total += n
            if delay:
                time.sleep(delay)
        return total
    finally:
        sel.close()
        os.set_blocking(fd, True)
