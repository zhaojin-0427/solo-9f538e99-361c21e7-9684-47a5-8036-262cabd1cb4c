FROM python:3.11-slim

# strace 用于在容器内核对“关掉的端口 vs 报错调用”
RUN apt-get update \
    && apt-get install -y --no-install-recommends strace \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /opt/udp-inspection
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY app ./app
# 核对/复测脚本（run_strace.sh、hot_switch_check.py、smoke.py），
# 供 `docker compose exec inspection ...` 在容器内对照接口与探头事件
COPY scripts ./scripts

EXPOSE 8080
# 单容器内：Flask 主进程 + 4 个探头子进程；切换/回退不重启主进程
CMD ["python", "-m", "app.app"]
