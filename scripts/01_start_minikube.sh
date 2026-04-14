#!/usr/bin/env bash
# =============================================================================
# 01_start_minikube.sh
#
# Purpose: Start a Minikube cluster with enough resources for this lab.
#
# Requirements:
#   - minikube installed (https://minikube.sigs.k8s.io/docs/start/)
#   - Docker Desktop running (we use the Docker driver)
# =============================================================================
set -euo pipefail

echo "==> Starting Minikube..."

minikube start \
  --driver=docker \
  --cpus=4 \
  --memory=4024 \
  --disk-size=20g \
  --kubernetes-version=v1.30.0 \
  --profile=lab                  # named profile so it doesn't clash with other clusters

echo ""
echo "==> Minikube started. Applying base namespace..."
kubectl apply -f k8s/namespace.yaml

echo ""
echo "==> Applying Spark RBAC (ServiceAccount + Role + RoleBinding)..."
kubectl apply -f k8s/rbac/spark-rbac.yaml

echo ""
echo "==> Applying PersistentVolumeClaims (output + checkpoint)..."
kubectl apply -f k8s/storage/pvc.yaml

echo ""
echo "==> Done! Cluster status:"
minikube status --profile=lab
