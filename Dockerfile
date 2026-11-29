FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY . .

EXPOSE 8000

# 单 worker + 多线程：演练状态保存在进程内并落盘到 /data，
# 多 worker 会各自持有一份引擎。超时拉长到 300s：写盘闸门暂停时，
# 动作请求会在闸门处等待值班员“继续写入/模拟失败”，期间不能被 worker 杀掉。
CMD ["gunicorn", "--bind", "0.0.0.0:8000", "--workers", "1", "--threads", "8", "--timeout", "300", "wsgi:app"]
