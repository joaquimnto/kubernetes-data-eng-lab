# =============================================================================
# spark/Dockerfile
#
# Extends the official Apache Spark image with our Python job.
#
# Base image: apache/spark:3.5.0
#   - Contains Spark, Java (OpenJDK 17) and Python 3
#   - Used for BOTH the driver and executor pods (same image)
#
# Kafka connector:
#   The spark-sql-kafka JAR lets Spark read from Kafka using the
#   DataFrame / Structured Streaming API.  We download it at build time
#   so the image is self-contained (no internet access needed at runtime).
# =============================================================================

FROM apache/spark:3.5.0

# Switch to root to install packages
USER root

# Download the Kafka connector JARs into the Spark jars directory so
# Spark finds them automatically without --packages or --jars flags.
#
# spark-sql-kafka-0-10: the Spark ↔ Kafka connector
# kafka-clients:        Kafka client library (dependency of the above)
# spark-token-provider-kafka-0-10: token auth support (required transitive dep)
ARG SPARK_VERSION=3.5.0
ARG SCALA_VERSION=2.12
ARG KAFKA_CLIENT_VERSION=3.4.1

RUN curl -fsSL \
      "https://repo1.maven.org/maven2/org/apache/spark/spark-sql-kafka-0-10_${SCALA_VERSION}/${SPARK_VERSION}/spark-sql-kafka-0-10_${SCALA_VERSION}-${SPARK_VERSION}.jar" \
      -o /opt/spark/jars/spark-sql-kafka.jar && \
    curl -fsSL \
      "https://repo1.maven.org/maven2/org/apache/kafka/kafka-clients/${KAFKA_CLIENT_VERSION}/kafka-clients-${KAFKA_CLIENT_VERSION}.jar" \
      -o /opt/spark/jars/kafka-clients.jar && \
    curl -fsSL \
      "https://repo1.maven.org/maven2/org/apache/spark/spark-token-provider-kafka-0-10_${SCALA_VERSION}/${SPARK_VERSION}/spark-token-provider-kafka-0-10_${SCALA_VERSION}-${SPARK_VERSION}.jar" \
      -o /opt/spark/jars/spark-token-provider-kafka.jar && \
    curl -fsSL \
      "https://repo1.maven.org/maven2/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar" \
      -o /opt/spark/jars/commons-pool2.jar

# Copy our PySpark job into the image
COPY spark_consumer.py /opt/spark/work-dir/spark_consumer.py

# Switch back to the default spark user (uid 185)
USER 185
