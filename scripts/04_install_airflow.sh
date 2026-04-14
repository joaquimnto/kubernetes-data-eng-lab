#!/usr/bin/env bash
# =============================================================================
# 04_deploy_cronjob.sh  (formerly 04_install_airflow.sh)
#
# Purpose: Deploy the Kubernetes CronJob that triggers the PySpark job every
#          5 minutes, replacing Airflow as the scheduler.
#
# Resources applied:
#   - k8s/cronjob/rbac.yaml      → ServiceAccount + Role for kubectl pod
#   - k8s/cronjob/configmap.yaml → SparkApplication manifest as a ConfigMap
#   - k8s/cronjob/cronjob.yaml   → CronJob (schedule: every 5 minutes)
# =============================================================================
set -euo pipefail

NAMESPACE="lab"

echo "==> Deploying RBAC for spark-trigger ServiceAccount..."
kubectl apply -f k8s/cronjob/rbac.yaml

echo ""
echo "==> Deploying SparkApplication ConfigMap..."
kubectl apply -f k8s/cronjob/configmap.yaml

echo ""
echo "==> Deploying CronJob (every 5 minutes)..."
kubectl apply -f k8s/cronjob/cronjob.yaml

echo ""
echo "==> CronJob deployed. Check status with:"
echo "    kubectl get cronjob spark-trigger -n $NAMESPACE"
echo "    kubectl get jobs -n $NAMESPACE"
echo ""
echo "==> To trigger a run immediately (without waiting 5 min):"
echo "    kubectl create job --from=cronjob/spark-trigger spark-trigger-manual -n $NAMESPACE"
