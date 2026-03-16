# Dockerfile — Python Producer
#
# Builds the container image for the Kafka event producer.
# This image is used by the 'producer' service in docker-compose.yml.
#
# Build happens automatically when you run:
#   docker-compose up -d
#
# Base image: python:3.11-slim
#   - slim variant = no unnecessary packages, smaller image size
#   - 3.11 = stable, compatible with kafka-python and pandas

FROM python:3.11-slim

# Set working directory inside the container
WORKDIR /app

# Copy and install dependencies first — before copying source code.
# Docker caches each layer. If requirements.txt hasn't changed,
# this layer is reused on rebuild and pip install doesn't re-run.
# Copying source code second means code changes don't bust the cache.
COPY requirements.txt .
RUN pip install --no-cache-dir kafka-python==2.0.2 pandas==2.1.0

# Copy the config and producer source code
COPY config/ ./config/
COPY producer/ ./producer/

# Data directory is mounted as a volume in docker-compose.yml
# so we don't copy it into the image — it stays on the host machine.

# Default command: run the producer
CMD ["python", "producer/event_generator.py"]
