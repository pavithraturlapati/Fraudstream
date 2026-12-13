# One image for all Python services (producer, Feast sink, API, trainer, dashboard).
FROM python:3.11-slim

WORKDIR /app
ENV PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    KAFKA_BOOTSTRAP=redpanda:9092

COPY requirements.txt .
RUN pip install -r requirements.txt

COPY . .
# Inside the Compose network Redis is reachable as "redis", not localhost.
RUN sed -i 's/localhost:6379/redis:6379/' feature_repo/feature_store.yaml
