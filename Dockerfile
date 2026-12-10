# syntax=docker/dockerfile:1

# ---------- 阶段 1：从 C 源码编译 Linux ELF 检具样例 ----------
FROM gcc:14-bookworm AS gauge-builder
WORKDIR /build
COPY gauge_sample/gauge_receiver.c ./gauge_receiver.c
COPY gauge_sample/trigger_send.c ./trigger_send.c
# 源码内自带 #define _GNU_SOURCE，无需 -D
RUN gcc -O2 -Wall -Wextra -std=c11 -o gauge_receiver gauge_receiver.c \
    && gcc -O2 -Wall -Wextra -std=c11 -o trigger_send trigger_send.c \
    && file gauge_receiver trigger_send

# ---------- 阶段 2：零第三方依赖的排查 API 运行时 ----------
FROM python:3.12-slim-bookworm AS runtime
ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    HOST=0.0.0.0 \
    PORT=8080 \
    GAUGE_BIN=/app/gauge_receiver \
    DATA_DIR=/data
WORKDIR /app

# API 包（含内置仪表盘 web/index.html）
COPY diagnose_api/ /app/diagnose_api/

# 上一阶段编译出的 ELF 检具样例与触发工具
COPY --from=gauge-builder /build/gauge_receiver /app/gauge_receiver
COPY --from=gauge-builder /build/trigger_send /app/trigger_send
RUN chmod +x /app/gauge_receiver /app/trigger_send \
    && mkdir -p /data

VOLUME ["/data"]
EXPOSE 8080

HEALTHCHECK --interval=3s --timeout=3s --start-period=5s --retries=10 \
  CMD ["python", "-c", "import urllib.request,sys; r=urllib.request.urlopen('http://127.0.0.1:8080/api/health', timeout=2); sys.exit(0 if r.status == 200 else 1)"]

# 服务自身在容器内按轮次 fork 检具 ELF 子进程并向其发信号，
# 因此无需额外的 PID namespace / privileged 配置。
CMD ["python", "-m", "diagnose_api.main"]
