"""
sensor_pipeline.py
==================
Airflow DAG that submits the PySpark Kafka consumer job every 5 minutes.

Components:
  - SparkKubernetesOperator: submits a SparkApplication manifest to Kubernetes
  - SparkKubernetesSensor: watches the SparkApplication until it reaches a
    terminal state (COMPLETED or FAILED)

Why two tasks instead of one?
  SparkKubernetesOperator only *submits* the job (creates the K8s resource).
  It does NOT wait for the job to finish. The Sensor task does the waiting.
  This pattern allows Airflow to:
    - Retry the sensor if there are transient API issues
    - Set separate timeouts for submission vs. execution
    - Show progress in the Airflow UI

Schedule: every 5 minutes (@every5min = "*/5 * * * *")
  Because our Spark job uses Trigger.AvailableNow(), it will process all
  messages that arrived since the last successful run, then exit.

DAG configuration:
  catchup=False:    don't backfill missed runs (important for streaming)
  max_active_runs=1: only one run at a time (prevents job overlap)
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.cncf.kubernetes.operators.spark_kubernetes import (
    SparkKubernetesOperator,
)
from airflow.providers.cncf.kubernetes.sensors.spark_kubernetes import (
    SparkKubernetesSensor,
)

# ---------------------------------------------------------------------------
# Default arguments applied to every task in the DAG
# ---------------------------------------------------------------------------
DEFAULT_ARGS = {
    "owner": "lab",
    "depends_on_past": False,           # don't wait for previous run to succeed
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}

# ---------------------------------------------------------------------------
# DAG definition
# ---------------------------------------------------------------------------
with DAG(
    dag_id="sensor_pipeline",
    description="Read Kafka sensor stream → write CSV via PySpark, every 5 min",
    default_args=DEFAULT_ARGS,
    start_date=datetime(2024, 1, 1),
    schedule_interval="*/5 * * * *",
    catchup=False,
    max_active_runs=1,
    tags=["kafka", "spark", "sensors"],
) as dag:

    # -------------------------------------------------------------------------
    # Task 1: submit_spark_job
    #
    # Reads the SparkApplication manifest and submits it to Kubernetes.
    # The `application_file` is the YAML we wrote in spark/k8s/spark_application.yaml.
    # It is embedded inline here via a Python dict to keep everything in one file.
    #
    # Note: SparkKubernetesOperator creates a new SparkApplication resource named
    # "<dag_id>-<run_id>" each time, so concurrent runs don't clash.
    # -------------------------------------------------------------------------
    submit_spark_job = SparkKubernetesOperator(
        task_id="submit_spark_job",
        namespace="lab",
        application_file="spark_application.yaml",  # path relative to dags/ folder
        kubernetes_conn_id="kubernetes_default",    # Airflow connection (auto-configured from in-cluster ServiceAccount)
        do_xcom_push=True,                          # push SparkApplication name to XCom for the sensor
        dag=dag,
    )

    # -------------------------------------------------------------------------
    # Task 2: watch_spark_job
    #
    # Polls the Kubernetes API every 20 seconds until the SparkApplication
    # moves to state COMPLETED or FAILED.
    # poke_interval=20: check every 20 seconds
    # timeout=600:      give up after 10 minutes (fail the task)
    # -------------------------------------------------------------------------
    watch_spark_job = SparkKubernetesSensor(
        task_id="watch_spark_job",
        namespace="lab",
        application_name="{{ task_instance.xcom_pull(task_ids='submit_spark_job') }}",
        kubernetes_conn_id="kubernetes_default",
        poke_interval=20,
        timeout=600,
        dag=dag,
    )

    # Task dependency: submit first, then watch
    submit_spark_job >> watch_spark_job
