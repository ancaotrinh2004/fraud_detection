#!/usr/bin/env bash
#
# Tear down Kubeflow Pipelines standalone to reclaim RAM (KFP is ~15 pods and a
# heavy opt-in component). The deleted objects are all re-creatable — see docs/deploy/kubeflow.md.
#
# NOTE: this deletes the KFP MinIO/MySQL PVCs too, so uploaded pipelines and run
# history are LOST. That is intentional for a coursework laptop — re-upload the
# compiled pipeline after a fresh install. Use --scale-only to just scale to 0
# instead (keeps state, frees most RAM).
set -euo pipefail

KFP_VERSION="2.2.0"
NS="kubeflow"

if [[ "${1:-}" == "--scale-only" ]]; then
  echo "==> Scaling all kubeflow deployments + statefulsets to 0 (state preserved)"
  kubectl scale deployment  --all -n "$NS" --replicas=0
  kubectl scale statefulset --all -n "$NS" --replicas=0 2>/dev/null || true
  echo "==> Done. Restore with: kubectl scale deploy,statefulset --all -n $NS --replicas=1"
  exit 0
fi

echo "==> Deleting platform-agnostic env"
kubectl delete -k "github.com/kubeflow/pipelines/manifests/kustomize/env/platform-agnostic?ref=${KFP_VERSION}" --ignore-not-found
echo "==> Deleting cluster-scoped resources"
kubectl delete -k "github.com/kubeflow/pipelines/manifests/kustomize/cluster-scoped-resources?ref=${KFP_VERSION}" --ignore-not-found
echo "==> Deleting leftover PVCs + namespace"
kubectl delete pvc --all -n "$NS" --ignore-not-found
kubectl delete namespace "$NS" --ignore-not-found
echo "==> Done."
