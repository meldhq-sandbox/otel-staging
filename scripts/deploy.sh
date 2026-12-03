#!/usr/bin/env bash
# deploy.sh REVISION: apply what REVISION runs to production and wait for every rollout. Runs on the team's runner
# inside the cluster, as team-operator.
set -euo pipefail
revision=$1 namespace=otel-demo
python3 scripts/storefront.py render "$revision" > /tmp/storefront.yaml
# Meld's read-only logins for the database and the cart's cache (meldhq-brain infra/teams/otel-staging.json
# read_logins): generated once, here in the cluster, and never printed, committed or passed as an argument.
if ! kubectl -n "$namespace" get secret meld-read-logins > /dev/null 2>&1; then
  python3 - "$namespace" <<'PY' | kubectl apply -f - > /dev/null
import base64, json, secrets, sys
db, cache = secrets.token_hex(24), secrets.token_hex(24)
values = {'astronomy-db-password': db, 'valkey-cart-password': cache,
          'astronomy-db-url': f'postgresql://meld_read:{db}@astronomy-db:5432/astronomy_db',
          'valkey-cart-url': f'redis://meld_read:{cache}@valkey-cart:6379/0'}
print(json.dumps({'apiVersion': 'v1', 'kind': 'Secret', 'type': 'Opaque',
                  'metadata': {'name': 'meld-read-logins', 'namespace': sys.argv[1]},
                  'data': {k: base64.b64encode(v.encode()).decode() for k, v in values.items()}}))
PY
  echo "Created Meld's read-only logins (meld-read-logins)."
fi
kubectl -n "$namespace" apply -f /tmp/storefront.yaml
# Meld no longer runs anything here: its code runs on its own workstation, reaching this namespace through its
# Kubernetes connection. The reader an earlier deploy installed goes.
kubectl -n "$namespace" delete deployment meld-reader --ignore-not-found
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
echo "Production runs $revision."
