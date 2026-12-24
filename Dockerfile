FROM python:3.11-slim

# Системные зависимости для confluent-kafka C-расширений
# librdkafka1 — runtime, librdkafka-dev — headers для сборки, gcc — компилятор
RUN apt-get update && apt-get install -y --no-install-recommends \
    librdkafka1 \
    librdkafka-dev \
    gcc \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY pyproject.toml ./
COPY src/ ./src/

ENV PYTHONPATH=/app/src

ENTRYPOINT ["python", "-m", "src.mcp_kafka_server.server"]
