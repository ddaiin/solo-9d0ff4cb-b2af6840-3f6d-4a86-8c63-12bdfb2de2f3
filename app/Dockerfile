FROM python:3.12-slim

WORKDIR /app

COPY app/requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

COPY app/ /app/
COPY tests/ /app/tests/

EXPOSE 8080
# exec 形式：docker stop 的 SIGTERM 直达 python，演练会在退出前清理连接与锁
CMD ["python", "-u", "main.py"]
