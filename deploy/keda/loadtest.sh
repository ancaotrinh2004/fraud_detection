#!/usr/bin/env bash
# Drive request-rate load through the KEDA HTTP interceptor to demonstrate autoscaling.
# Usage:
#   ./deploy/keda/loadtest.sh feature-retrieval-api    # or drift-detection-api
#
# Load is generated FROM INSIDE the cluster (a curl pod hitting the interceptor Service
# with the app's Host header) — a host port-forward is a single-tunnel bottleneck that
# cannot sustain enough request rate. It then watches the Deployment scale 1 -> 5.
set -euo pipefail

APP="${1:-feature-retrieval-api}"
NS="${NS:-ml-serving}"
KEDA_NS="${KEDA_NS:-keda}"
DURATION="${DURATION:-90}"
CONCURRENCY="${CONCURRENCY:-60}"
POD="loadgen-${APP}"
INTERCEPTOR="http://keda-add-ons-http-interceptor-proxy.${KEDA_NS}:8080"

echo "==> Baseline replicas: $(kubectl get deploy "${APP}" -n "${NS}" -o jsonpath='{.status.replicas}')"

echo "==> Starting in-cluster load generator (${CONCURRENCY} parallel, ${DURATION}s)"
kubectl delete pod "${POD}" -n "${KEDA_NS}" --ignore-not-found >/dev/null 2>&1
kubectl run "${POD}" -n "${KEDA_NS}" --image=curlimages/curl --restart=Never --command -- \
  sh -c "end=\$(( \$(date +%s) + ${DURATION} ));
    while [ \$(date +%s) -lt \$end ]; do
      seq 1 ${CONCURRENCY} | xargs -P ${CONCURRENCY} -I{} \
        curl -s -o /dev/null -H 'Host: ${APP}.keda' ${INTERCEPTOR}/healthz;
    done" >/dev/null

echo "==> Watching autoscaling (request-rate metric drives replicas 1 -> 5) ..."
for _ in $(seq 1 $(( DURATION / 6 )) ); do
  sleep 6
  replicas=$(kubectl get deploy "${APP}" -n "${NS}" -o jsonpath='{.status.replicas}')
  metric=$(kubectl get hpa "keda-hpa-${APP}" -n "${NS}" \
    -o jsonpath='{.status.currentMetrics[0].external.current.averageValue}/{.spec.metrics[0].external.target.averageValue}')
  printf 'replicas=%s  request-rate(avg)=%s\n' "${replicas}" "${metric}"
done

echo "==> Final state:"
kubectl get httpscaledobject "${APP}" -n "${NS}"
kubectl get hpa "keda-hpa-${APP}" -n "${NS}"
kubectl delete pod "${POD}" -n "${KEDA_NS}" --ignore-not-found >/dev/null 2>&1
echo "==> Load stopped. Replicas scale back to min after the cooldown (scaledownPeriod + HPA stabilization)."
