#!/usr/bin/env bash
# =============================================================================
# teardown.sh
#
# Purpose: Remove everything created by this lab.
#
# This will:
#   1. Delete the CronJob and its RBAC resources
#   2. Uninstall Helm releases (Spark Operator, Kafka)
#   3. Delete all remaining Kubernetes resources in the "lab" namespace
#   4. Stop and delete the Minikube cluster
#
# NOTE: This is a DESTRUCTIVE operation. Your CSV files in ./output/ will NOT
# be deleted — only the cluster resources are removed.
# =============================================================================
set -euo pipefail

NAMESPACE="lab"
PROFILE="lab"

echo "==> Deleting CronJob and RBAC..."
kubectl delete -f k8s/cronjob/cronjob.yaml --ignore-not-found=true
kubectl delete -f k8s/cronjob/configmap.yaml --ignore-not-found=true
kubectl delete -f k8s/cronjob/rbac.yaml --ignore-not-found=true

echo ""
echo "==> Uninstalling Spark Operator..."
helm uninstall spark-operator -n "$NAMESPACE" 2>/dev/null || echo "  (skipping — not installed)"

echo ""
echo "==> Deleting Kafka manifests..."
kubectl delete -f k8s/kafka/kafka.yaml --ignore-not-found=true

echo ""
echo "==> Deleting remaining resources in namespace '$NAMESPACE'..."
kubectl delete namespace "$NAMESPACE" --ignore-not-found=true

echo ""
echo "==> Stopping and deleting Minikube cluster '$PROFILE'..."
minikube delete --profile="$PROFILE"

echo ""
echo "==> Teardown complete. CSV files in ./output/ were NOT deleted."
