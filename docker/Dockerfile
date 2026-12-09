FROM python:3.11-slim-bookworm

# strace 供“查看串报时真实读写”使用；普通运行不依赖它
RUN apt-get update \
    && apt-get install -y --no-install-recommends strace \
    && rm -rf /var/lib/apt/lists/*

ENV PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    FIFO_PATH=/data/handover.fifo \
    DATA_DIR=/data \
    LISTEN_HOST=0.0.0.0 \
    LISTEN_PORT=8000

WORKDIR /app
COPY app/ /app/
COPY scripts/ /scripts/
RUN pip install --no-cache-dir flask==3.1.3 requests==2.34.2 \
    && chmod +x /scripts/*.sh /app/writer_a.py /app/writer_b.py || true

# 数据卷：FIFO、入账报告、重传请求都在这里
RUN mkdir -p /data
VOLUME ["/data"]
EXPOSE 8000

# 默认启动接收器（Flask 交接页 + FIFO 读取线程，单进程单 PID）
CMD ["python", "-I", "/app/receiver.py"]
