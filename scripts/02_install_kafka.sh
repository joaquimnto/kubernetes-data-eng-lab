#!/usr/bin/env bash
# =============================================================================
# 02_install_kafka.sh
#
# Purpose: Deploy Kafka inside the cluster using plain Kubernetes manifests
#          and the official Apache Kafka Docker image (apache/kafka).
#
# What gets created (all defined in k8s/kafka/kafka.yaml):
#   - kafka-headless  Service  — stable pod DNS for KRaft quorum
#   - kafka           Service  — ClusterIP that producers/consumers connect to
#   - kafka           StatefulSet — single KRaft broker+controller pod
#
# Then: creates the "sensor-readings" topic via kubectl exec.
# =============================================================================
set -euo pipefail

NAMESPACE="lab"

echo "==> Applying Kafka manifests (apache/kafka:3.8.0, KRaft mode)..."
kubectl apply -f k8s/kafka/kafka.yaml

echo ""
echo "==> Waiting for Kafka pod to be ready (up to 3 minutes)..."
kubectl rollout status statefulset/kafka -n "$NAMESPACE" --timeout=3m

echo ""
echo "==> Creating topic 'sensor-readings'..."
# kafka-topics.sh lives at /opt/kafka/bin/ inside the apache/kafka image
kubectl exec kafka-0 -n "$NAMESPACE" -- \
  /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server localhost:9092 \
    --create \
    --if-not-exists \
    --topic sensor-readings \
    --partitions 3 \
    --replication-factor 1

echo ""
echo "==> Kafka is ready. Bootstrap server: kafka.lab.svc.cluster.local:9092"
