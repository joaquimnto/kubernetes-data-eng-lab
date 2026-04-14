"""
spark_consumer.py
=================
PySpark Structured Streaming job that reads sensor data from Kafka
and writes it as CSV files to the /output directory.

Key concept — Trigger.AvailableNow():
  In normal streaming mode, Spark runs forever, processing data in micro-batches.
  With Trigger.AvailableNow(), Spark instead processes all currently available
  data (since the last checkpoint) and then STOPS.

  This makes it perfect for Airflow:
    - Airflow submits the job every 5 minutes
    - Spark wakes up, processes all new messages since the last run
    - Spark writes a CSV file and exits
    - Airflow sees the job finished successfully → marks the task as done

Checkpointing:
  The checkpoint at /output/checkpoints/ stores which Kafka offsets have already
  been processed. On the next run, Spark starts reading from where it left off.
  Without a checkpoint, Spark would re-read all messages from the beginning.

Output:
  /output/csv/
    part-00000-<uuid>.csv    ← written by executor-0
    part-00001-<uuid>.csv    ← written by executor-1
    ...
"""

import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, to_timestamp
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

# ---------------------------------------------------------------------------
# Configuration — read from environment variables so Airflow / SparkApplication
# can override them without changing this file.
# ---------------------------------------------------------------------------
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka.lab.svc.cluster.local:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "sensor-readings")
OUTPUT_PATH = os.getenv("OUTPUT_PATH", "/output/csv")
CHECKPOINT_PATH = os.getenv("CHECKPOINT_PATH", "/output/checkpoints")

# ---------------------------------------------------------------------------
# Schema of the JSON messages produced by producer.py
# Defining a schema explicitly is much faster than inferSchema (no extra scan).
# ---------------------------------------------------------------------------
SENSOR_SCHEMA = StructType([
    StructField("timestamp", StringType(), nullable=False),
    StructField("sensor_id", StringType(), nullable=False),
    StructField("temperature", DoubleType(), nullable=True),
    StructField("humidity", DoubleType(), nullable=True),
])


def main():
    print(f"Kafka bootstrap: {KAFKA_BOOTSTRAP}")
    print(f"Topic:           {KAFKA_TOPIC}")
    print(f"Output path:     {OUTPUT_PATH}")
    print(f"Checkpoint path: {CHECKPOINT_PATH}")

    # ------------------------------------------------------------------
    # 1. Create SparkSession
    #    The Kafka connector JARs are loaded via --packages in the
    #    SparkApplication spec (spark_application.yaml), not here.
    # ------------------------------------------------------------------
    spark = (
        SparkSession.builder
        .appName("SensorStreamToCSV")
        .getOrCreate()
    )
    # Reduce default shuffle partitions from 200 → 4 for a small lab cluster
    spark.conf.set("spark.sql.shuffle.partitions", "4")

    # ------------------------------------------------------------------
    # 2. Read from Kafka as a streaming DataFrame
    #    Each row has: key, value, topic, partition, offset, timestamp, ...
    #    The sensor JSON is in the `value` column (as binary).
    # ------------------------------------------------------------------
    raw_stream = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", KAFKA_TOPIC)
        # "earliest" = read from the beginning on the FIRST run (no checkpoint yet).
        # On subsequent runs the checkpoint overrides this — Spark continues from
        # where it left off regardless of this setting.
        .option("startingOffsets", "earliest")
        .load()
    )

    # ------------------------------------------------------------------
    # 3. Parse JSON payload
    #    Cast binary `value` to string, then parse with our schema.
    #    Rename Kafka's `timestamp` column to `kafka_timestamp` to avoid
    #    collision with our sensor timestamp field.
    # ------------------------------------------------------------------
    parsed = (
        raw_stream
        .select(
            col("value").cast("string").alias("raw_json"),
            col("partition"),
            col("offset"),
            col("timestamp").alias("kafka_timestamp"),
        )
        .select(
            from_json(col("raw_json"), SENSOR_SCHEMA).alias("data"),
            col("partition"),
            col("offset"),
            col("kafka_timestamp"),
        )
        .select(
            to_timestamp(col("data.timestamp")).alias("event_time"),
            col("data.sensor_id"),
            col("data.temperature"),
            col("data.humidity"),
            col("partition"),
            col("offset"),
            col("kafka_timestamp"),
        )
    )

    # ------------------------------------------------------------------
    # 4. Write to CSV using Trigger.AvailableNow()
    #
    #    format("csv"):     write CSV files (header included)
    #    checkpointLocation: where Spark stores progress (offsets already read)
    #    trigger(availableNow=True): process all pending data, then stop
    #    outputMode("append"): only write new rows (not full recalculations)
    #
    #    awaitTermination() blocks until all data is written and Spark stops.
    # ------------------------------------------------------------------
    query = (
        parsed.writeStream
        .format("csv")
        .option("path", OUTPUT_PATH)
        .option("checkpointLocation", CHECKPOINT_PATH)
        .option("header", "true")
        .outputMode("append")
        .trigger(availableNow=True)
        .start()
    )

    query.awaitTermination()
    print("Job finished. CSV files written to", OUTPUT_PATH)


if __name__ == "__main__":
    main()
