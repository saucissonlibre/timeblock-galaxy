FROM python:3.12-slim

RUN pip install --no-cache-dir python-snappy

WORKDIR /app
COPY collector.py .

ENTRYPOINT ["python3", "collector.py"]
