# =============================================================================
# producer/Dockerfile
#
# Builds the Kafka producer image.
#
# Base image: python:3.11-slim
#   - Small footprint (no GUI, no extras)
#   - Has pip to install confluent-kafka
#
# confluent-kafka is a high-performance Kafka client backed by librdkafka (C lib).
# =============================================================================

FROM python:3.11-slim

# Set a safe working directory inside the container
WORKDIR /app

# Install confluent-kafka (Kafka client library)
# --no-cache-dir: don't store pip's download cache → smaller image
RUN pip install --no-cache-dir confluent-kafka==2.4.0

# Copy the producer script into the image
COPY producer.py .

# Default command: run the producer
CMD ["python", "producer.py"]
