FROM python:3.12-slim

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY app/ ./app/

# 数据卷：配置、subPath 快照、样例进程日志都写在这里
ENV DATA_DIR=/data \
    PORT_BASE=9100
VOLUME ["/data"]
EXPOSE 8000

# 控制器进程；样例进程由它用同一解释器以子进程方式拉起
CMD ["uvicorn", "app.controller:app", "--host", "0.0.0.0", "--port", "8000"]
