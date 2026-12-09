# 交付说明

## 一、已实现

### 1. 共享 FIFO 与线格式
- 单一命名管道 `handover.fifo`，接收器持有常驻非阻塞读端；写端全部关闭也只在
  `selector` 上等待、不收到 EOF，**轮次切换/在途暂停/模式切换都不重开管道**。
- 帧格式（大端 49 字节帧头 + 正文）：
  `HRPT(4) | TYPE(1) | LENGTH(4) | REPORT_ID(8) | SHA256(32) | BODY`。
- 每份报告 64 KiB，正文由 `(编号, 轮次)` 确定性生成，带编号元信息与 SHA-256。

### 2. 两个独立 Linux 写端（各自独立进程/容器、独立 PID）
- `app/writer_a.py`（甲 RPT-A）：发帧头 + 前 32 KiB 后暂停；修复启用后重传已发
  前缀（TYPE 1，计入预算）；网页放行后续传剩余 32 KiB（TYPE 2），凭回执退出。
- `app/writer_b.py`（乙 RPT-B）：一次发完整 64 KiB；无回执时按 TYPE 3 重投，
  接收器按编号去重，重投字节单独计量、不计入修复重传预算。
- 写端带 SIGTERM 优雅退出和带超时的非阻塞写，不会在满管道上无限挂死。

### 3. Flask 本地交接页（`app/receiver.py`，单进程单 PID）
- 页面/API：开始轮次、启用修复（在途）、回退（下一轮生效）、放行甲、
  报告列表、原件下载（响应头带 `X-SHA256`）、回执查询、实时事件流与健康检查。
- `naive` 模式：严格按流位置读固定帧头、按声明长度硬读 —— 甲的半份会把乙的
  正文吞进同一份，真实复现串报（摘要不符记入 corrupt，乙无回执）。
- `framed` 模式：**持久化字节缓冲 + MAGIC 定界**，跨写端交错不丢帧；按编号
  缓冲前缀/续传，拼装后按原编号、原 SHA-256 入账。
- 读取线程用轮次代号（epoch）+ abort 回调即时让出；新轮开始前排空 FIFO 与
  读取缓冲，避免上一轮残留污染。

### 4. 修复与计量约束
- 修复额外重传的已发正文上限 32 KiB（`RESEND_BUDGET`）；页面实时显示
  `实际重传 N/32768`、是否超预算，以及不计入预算的重投字节和每张回执。
- 按 `(轮次, 编号)` 幂等去重，两份报告各只入账一次、各一张回执。
- 启用与回退只改内存标志，**接收器 PID 不变**；回退仅在新轮开始时切回 naive。

### 5. Docker Compose（`docker/`）
- `Dockerfile`（python:3.11-slim + strace + Flask）、`docker-compose.yml`：
  receiver / writer-a / writer-b 三服务共享同一个数据卷里的 FIFO，
  另有 `demo` profile 一键跑三场景。

## 二、已验证（本机 Debian 12，Python 3.11，Flask 3.1.3）

> 本机无 root、无 Docker 守护进程，Docker 资产已写好并通过 YAML 结构校验，
> 但**未在本机实际 `docker compose up`**；功能用本地 venv + 本地解包的
> strace 6.1 完整实测。

1. **串报（demo1）PASS**：甲半份 + 乙整帧 → RPT-A 实读 65536 但 SHA-256 与
   声明不符，RPT-B 不入账、无回执；接收器 PID 不变。
2. **strace 真实读写（scripts/strace_capture.sh）PASS**：
   - 甲对 FIFO：`write` 49 字节帧头 + 4×8192 = 32817 后停止；
   - 乙对 FIFO：完整 65585 字节（首投 + 重投各一次）；
   - 接收器在 FIFO fd 上先读到甲 `HRPT…RPT-A` 帧头与 32 KiB，随后读到乙的
     `HRPT…RPT-B` 并继续读，凑满甲声明的 65536 —— 串报的系统调用级证据。
3. **在途修复（demo2）PASS**：
   - 甲未放行，乙即在 framed 模式重投成功并凭编号下载到字节一致的原件；
   - 放行后甲重传前缀 32768 字节（恰好等于预算、未超）+ 续传，按原编号/原
     摘要拼装入账；两份报告各一张回执，下载件 SHA-256 与回执一致；PID 不变。
4. **回退（demo3）PASS**：调度后本轮仍 framed，下一轮自动回到 naive 并再次
   复现串报；PID 全程不变。
5. **无服务错误**：三场景期间连续 60 次 `/health` 探测全部 HTTP 200，
   起止 PID 相同。

## 三、待补项 / 局限

1. **Docker 未在本机实跑**：环境无 Docker 且无 root 安装权限。compose/Dockerfile
   已就绪，需在有 Docker 的机器上执行
   `docker compose -f docker/docker-compose.yml --profile demo run --rm demo` 复核。
2. **strace 为本地解包版本**：`.tools/`（Debian strace 6.1 deb + libunwind8，
   免 root 解包，ptrace 自己的子进程）；容器内用 apt 安装的标准 strace。
3. **naive 模式天然不可恢复**：串报发生后流已错位，只能靠启用 framed 重同步；
   这是演示“为什么需要帧定界”的预期行为，不是缺陷。
4. 报告正文为确定性模拟数据；接入真实校验报告时只需替换 `wire.make_body`。
5. 接收器为单实例内存账本（落盘原件 + 回执），未做多实例/重启持久化，
   符合“本地交接页”的定位。
