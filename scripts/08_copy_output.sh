#!/usr/bin/env bash
# =============================================================================
# 08_copy_output.sh
#
# Purpose: Copy CSV output files from the output-pvc (inside Minikube) to
#          the local ./output/csv/ folder on your Mac.
#
# Why is this needed?
#   The output PVC uses Minikube's standard StorageClass (hostpath provisioner),
#   not a minikube-mount volume. This avoids the 9p filesystem chmod issue that
#   prevents Spark from writing files. The trade-off is that files live inside
#   the Minikube VM. This script bridges that gap.
#
# Usage:
#   ./scripts/08_copy_output.sh
# =============================================================================
set -euo pipefail

NAMESPACE="lab"
LOCAL_OUTPUT="./output/csv"

mkdir -p "$LOCAL_OUTPUT"

echo "==> Spinning up a temporary pod to access output-pvc..."
kubectl run output-copy \
  --image=busybox:stable \
  --restart=Never \
  --overrides='{
    "spec": {
      "volumes": [{"name": "out", "persistentVolumeClaim": {"claimName": "output-pvc"}}],
      "containers": [{
        "name": "output-copy",
        "image": "busybox:stable",
        "command": ["sh", "-c", "sleep 30"],
        "volumeMounts": [{"name": "out", "mountPath": "/output"}]
      }]
    }
  }' \
  -n "$NAMESPACE" 2>/dev/null || true

echo "==> Waiting for pod to be ready..."
kubectl wait pod/output-copy -n "$NAMESPACE" --for=condition=Ready --timeout=30s

echo "==> Copying files from PVC to $LOCAL_OUTPUT ..."
kubectl cp "$NAMESPACE/output-copy:/output/csv" "$LOCAL_OUTPUT" 2>/dev/null || \
  echo "  (no csv directory yet — run the Spark job first)"

echo "==> Cleaning up temporary pod..."
kubectl delete pod output-copy -n "$NAMESPACE" --ignore-not-found

echo ""
echo "==> Files in $LOCAL_OUTPUT:"
ls -lh "$LOCAL_OUTPUT" 2>/dev/null || echo "  (empty)"
