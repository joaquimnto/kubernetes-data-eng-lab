#!/usr/bin/env bash
# =============================================================================
# 06_deploy_producer.sh
#
# Purpose: Deploy the Kafka producer to the cluster.
#          The producer sends a fake sensor reading to Kafka every second.
# =============================================================================
set -euo pipefail

NAMESPACE="lab"

echo "==> Deploying Kafka producer..."
kubectl apply -f producer/k8s/deployment.yaml

echo ""
echo "==> Waiting for producer pod to be ready..."
kubectl rollout status deployment/kafka-producer -n "$NAMESPACE" --timeout=60s

echo ""
echo "==> Producer is running. Tailing logs (Ctrl+C to stop):"
kubectl logs -f -l app=kafka-producer -n "$NAMESPACE"
