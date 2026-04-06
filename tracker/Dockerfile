FROM python:3.11-slim
WORKDIR /app
# stellar-sdk is optional (enables op counting via XDR decoding)
RUN pip install --no-cache-dir redis requests stellar-sdk
COPY horizon_tracker.py .
CMD ["python", "-u", "horizon_tracker.py"]
