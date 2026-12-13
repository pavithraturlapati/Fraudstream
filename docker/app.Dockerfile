# One image for all Python services (producer, Feast sink, API, trainer, dashboard).
FROM python:3.11-slim

WORKDIR /app
ENV PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    KAFKA_BOOTSTRAP=redpanda:9092 \
    REDIS_ADDR=redis:6379

COPY requirements.txt .
RUN pip install -r requirements.txt

COPY . .
