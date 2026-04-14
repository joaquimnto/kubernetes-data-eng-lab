# =============================================================================
# airflow/Dockerfile
#
# Extends the official Airflow image with:
#   1. apache-airflow-providers-cncf-kubernetes
#      → provides SparkKubernetesOperator and SparkKubernetesSensor
#   2. Our DAG files baked into the image
#      → simpler than a git-sync sidecar for a lab
#
# Base image: apache/airflow:2.9.0-python3.11
# =============================================================================

FROM apache/airflow:2.9.0-python3.11

# Install the Kubernetes provider for Airflow.
# This package adds the SparkKubernetesOperator, SparkKubernetesSensor,
# and the KubernetesPodOperator (useful to know about).
RUN pip install --no-cache-dir \
    apache-airflow-providers-cncf-kubernetes==8.4.2

# Copy the DAG files into Airflow's default DAG folder
COPY dags/ /opt/airflow/dags/
