#!/usr/bin/env bash
# =============================================================================
# 03_install_spark_operator.sh
#
# Purpose: Install the Kubeflow Spark Operator.
#
# What it does:
#   The Spark Operator watches for "SparkApplication" custom resources (CRDs).
#   When Airflow submits a SparkApplication manifest, the operator:
#     1. Creates the Spark driver pod
#     2. The driver creates executor pods via the Kubernetes API
#     3. Monitors lifecycle and cleans up finished pods
#
# This is far simpler than calling spark-submit manually.
# =============================================================================
set -euo pipefail

NAMESPACE="lab"

echo "==> Adding Spark Operator Helm repo..."
helm repo add spark-operator https://kubeflow.github.io/spark-operator
helm repo update

echo ""
echo "==> Installing Spark Operator..."

helm upgrade --install spark-operator spark-operator/spark-operator \
  --namespace "$NAMESPACE" \
  --version "2.1.1" \
  --set spark.jobNamespaces[0]="$NAMESPACE" \
  --set controller.replicas=1 \
  --wait --timeout=3m

echo ""
echo "==> Spark Operator installed successfully."
kubectl get pods -n "$NAMESPACE" -l app.kubernetes.io/name=spark-operator
