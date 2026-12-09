# FIFO 校验报告本地交接台

两个独立 Linux 写端（甲 `RPT-A`、乙 `RPT-B`）共用**同一个命名管道（FIFO）**，
各自发送一份带编号和 SHA-256 的 **64 KiB** 校验报告。Flask 提供本地交接页，
支持查看入账、回执、原件下载，以及在流量在途时启用/回退修复。

## 背景：串报是怎么发生的

甲的报告只送了一半（帧头 + 前 32 KiB）就暂停。朴素（naive）接收器不识别消息
边界，只按甲帧头里声明的 64 KiB 长度硬读；乙此时开送，乙的正文就被算进了甲
那份，导致甲摘要校验失败、乙拿不到回执。

线格式（大端）：

```
MAGIC(4="HRPT") | TYPE(1) | LENGTH(>I,4) | REPORT_ID(8 ASCII) | SHA256(32) | BODY(LENGTH)
```

TYPE：`0=full` `1=resend-prefix`（计入重传预算）`2=continuation` `3=retry`（不计预算）

## 两种模式

| 模式 | 行为 | 结果 |
|---|---|---|
| `naive`（未修复） | 严格按流位置读固定帧头、按声明长度硬读 | 甲半份吞掉乙正文 → 串报 |
| `framed`（修复） | 持久化字节缓冲 + MAGIC 定界、按编号缓冲、坏流重同步 | 帧边界清晰，按编号独立入账 |

在途修复流程（接收器**同一进程、同一 PID**，FIFO 也不重开）：

1. 接收器读到甲的半份并产生损坏记录，网页上“启用修复”变为可点；
2. 启用后切到 `framed`，为损坏报告生成重传请求（只重传**已收到的 32 KiB 前缀**）；
3. 甲**未放行**期间，乙即可在帧模式重投完整报告并凭编号下载原件；
4. 网页放行甲后，甲重传前缀（TYPE 1，计入 ≤32 KiB 预算）+ 续传剩余 32 KiB（TYPE 2）；
5. 接收器按**原编号、原 SHA-256** 拼装，两份报告各只入账一次，页面显示实际重传量与回执；
6. 回退只调度、**从下一轮起生效**，本轮仍保持 framed。

## 目录

```
app/
  receiver.py    接收器 + Flask 交接页（单进程：读取线程 + Web 线程）
  wire.py        写端共享线格式（帧打包、确定性 64KiB 正文、带超时写）
  writer_a.py    独立写端甲：半份暂停 / 重传前缀 / 放行续传
  writer_b.py    独立写端乙：整份发送 + 回执驱动重投（按编号去重）
scripts/
  demo1_cross.py          场景 1：串报复现
  demo2_inflight_fix.py   场景 2：在途修复
  demo3_rollback.py       场景 3：回退（下一轮生效）
  strace_capture.sh       用 strace 抓串报时双方对 FIFO 的真实 read/write
  run_all.sh              三场景连跑
docker/
  Dockerfile
  docker-compose.yml
```

## 用 Docker Compose 启动

```bash
# 构建并启动接收器（交接页 http://localhost:8000）
docker compose -f docker/docker-compose.yml up -d --build receiver

# 一键端到端试跑（串报 -> 在途修复 -> 回退）
docker compose -f docker/docker-compose.yml --profile demo run --rm demo

# 也可手动驱动两个独立写端容器（共享卷里的同一个 FIFO）
docker compose -f docker/docker-compose.yml run --rm writer-a \
  python -I /app/writer_a.py --fifo /data/handover.fifo \
  --base http://receiver:8000 --round 1
docker compose -f docker/docker-compose.yml run --rm writer-b \
  python -I /app/writer_b.py --fifo /data/handover.fifo \
  --base http://receiver:8000 --round 1
```

## 本地（无 Docker）运行

```bash
python3 -m venv --without-pip .venv        # 见交付说明里的离线 pip 引导
.venv/bin/pip install -r requirements.txt
FIFO_PATH=$PWD/runs/data/handover.fifo DATA_DIR=$PWD/runs/data \
  .venv/bin/python -I app/receiver.py
# 另开终端
bash scripts/run_all.sh
bash scripts/strace_capture.sh
```

## 关键约束的落实位置

- 同一个 FIFO：`receiver.py` 常驻非阻塞读端，写端全部关闭也不收 EOF，无需重开；
- 启用/回退 PID 不变：模式与轮次只是内存标志，读取线程靠轮次代号（epoch）即时让出；
- 重传 ≤ 32 KiB：`RESEND_BUDGET`，页面实时显示 `resend_bytes` 与是否超预算；
- 各只入账一次：按 `(round, report_id)` 去重，重复帧只记日志、不重复出回执；
- 回退下一轮生效：`schedule_rollback` 仅记录 `rollback_effective_round`，新轮开始才切回 naive。
