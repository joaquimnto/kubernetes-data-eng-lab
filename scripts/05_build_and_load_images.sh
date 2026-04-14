#!/usr/bin/env bash
# =============================================================================
# 05_build_and_load_images.sh
#
# Purpose: Build the Docker images for the producer and Spark job directly
#          inside Minikube's Docker daemon.
#
# Why "eval $(minikube docker-env)"?
#   By default, `docker build` talks to your Mac's Docker Desktop.
#   Minikube runs its own internal Docker daemon inside the VM.
#   This command sets environment variables (DOCKER_HOST, DOCKER_TLS_VERIFY…)
#   so that the `docker` CLI in this shell session talks to Minikube's daemon.
#   Images built this way are immediately available to Kubernetes pods without
#   needing a registry push.
# =============================================================================
set -euo pipefail

echo "==> Pointing Docker CLI to Minikube's daemon..."
eval "$(minikube docker-env --profile=lab)"

echo ""
echo "==> Building producer image (lab/kafka-producer:latest)..."
docker build -t lab/kafka-producer:latest producer/

echo ""
echo "==> Building Spark job image (lab/spark-consumer:latest)..."
docker build -t lab/spark-consumer:latest spark/

echo ""
echo "==> All images built. Listing lab images:"
docker images | grep "^lab/"
