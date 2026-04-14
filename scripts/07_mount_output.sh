#!/usr/bin/env bash
# =============================================================================
# 07_mount_output.sh
#
# Purpose: Mount your local ./output directory into the Minikube VM.
#
# Why is this needed?
#   Kubernetes pods have access to paths inside the Minikube VM, not your Mac.
#   `minikube mount` creates a network filesystem (9p) bridge between your Mac
#   and the VM. After this command, the Spark pods can write CSV files to
#   /output inside the VM, and you'll see them appear in ./output/ on your Mac.
#
# The process runs in the FOREGROUND intentionally — it must stay alive while
# you use the cluster. Open a SEPARATE terminal window for this script.
# =============================================================================
set -euo pipefail

# Resolve absolute path to the ./output directory
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
OUTPUT_DIR="$(cd "${SCRIPT_DIR}/../output" && pwd)"

echo "==> Mounting ${OUTPUT_DIR} -> /output in Minikube..."
echo "    (Keep this terminal open while using the cluster)"
echo ""

minikube mount "${OUTPUT_DIR}:/output" --profile=lab
