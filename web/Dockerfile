FROM python:3.11-slim
WORKDIR /app
RUN pip install --no-cache-dir aiohttp "redis[hiredis]>=4.6"
COPY . .
CMD ["python", "-u", "server.py"]
