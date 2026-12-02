#!/usr/bin/env bash
# deploy.sh REVISION: apply what REVISION runs to production and wait for every rollout. Runs on the team's runner
# inside the cluster, as team-operator.
set -euo pipefail
revision=$1 namespace=otel-demo
python3 scripts/storefront.py render "$revision" > /tmp/storefront.yaml
kubectl -n "$namespace" apply -f /tmp/storefront.yaml
# Meld's reader (deploy/meld-reader.yaml): where Meld runs code to read the stores here. Not part of the shop, so it
# never fails a deploy; whether it runs is reported at the end.
kubectl -n "$namespace" apply -f deploy/meld-reader.yaml || echo "::warning::Meld's reader was not applied."
# Five minutes for everything to roll out (the machine is small and some services start slowly); what did not is named.
end=$(( $(date +%s) + 300 )) failed=()
for workload in $(kubectl -n "$namespace" get -f /tmp/storefront.yaml -o name | grep -E '^(deployment|daemonset)'); do
  left=$(( end - $(date +%s) )); [ "$left" -gt 5 ] || left=5
  kubectl -n "$namespace" rollout status "$workload" --timeout="${left}s" || failed+=("${workload#*/}")
done
if [ ${#failed[@]} -gt 0 ]; then
  echo "::error::Did not roll out: ${failed[*]}"
  kubectl -n "$namespace" get pods
  kubectl -n "$namespace" describe resourcequota || true
  kubectl -n "$namespace" get events --field-selector reason=FailedCreate --sort-by=.lastTimestamp | tail -10 || true
  exit 1
fi
if ! kubectl -n "$namespace" rollout status deployment/meld-reader --timeout=120s; then
  echo "::warning::Meld's reader is not running."
  kubectl -n "$namespace" describe replicaset -l meldhq.net/role=reader | tail -8 || true
fi
echo "Production runs $revision."
