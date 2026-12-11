#!/usr/bin/env bash
# Lance la vérification comme Job Kubernetes. Usage : export BUCKET=... && bash k8s/run_on_k8s.sh
set -euo pipefail
cd "$(dirname "$0")/.."
echo "=== $(date '+%Y-%m-%d %H:%M:%S') | namespace: ${KUBERNETES_NAMESPACE:-?} ==="
kubectl delete job meteo-verify --ignore-not-found
kubectl create configmap meteo-code --from-file=src/config.py --from-file=src/03_verify.py \
  --dry-run=client -o yaml | kubectl apply -f -
kubectl create secret generic meteo-s3-credentials \
  --from-literal=BUCKET="$BUCKET" \
  --from-literal=AWS_ACCESS_KEY_ID="$AWS_ACCESS_KEY_ID" \
  --from-literal=AWS_SECRET_ACCESS_KEY="$AWS_SECRET_ACCESS_KEY" \
  --from-literal=AWS_SESSION_TOKEN="${AWS_SESSION_TOKEN:-}" \
  --from-literal=AWS_S3_ENDPOINT="$AWS_S3_ENDPOINT" \
  --from-literal=KUBERNETES_NAMESPACE="${KUBERNETES_NAMESPACE:-}" \
  --dry-run=client -o yaml | kubectl apply -f -
kubectl apply -f k8s/job-verify.yaml
kubectl wait --for=condition=complete job/meteo-verify --timeout=300s || true
kubectl get job,pods -l app=bigdata-project
kubectl logs job/meteo-verify
