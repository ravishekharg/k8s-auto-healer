#!/usr/bin/env bash
# Error-rate outlier experiment: one replica starts failing half of its requests while staying Running, Ready and
# responsive (POST /degrade?ratio=0.5). Traffic every 0.1 s through the Service. Three runs:
#   A) Kubernetes alone: probes never fail, the pod is never replaced.
#   B) With the healer: it reads each pod's /metrics, sees one replica far worse than its siblings, evicts it.
#   C) Every replica degraded at once (a shared cause): the healer must NOT evict anything.
#
# Same requirements as mttr-experiment.sh (images healer:local and healer-demo-app:local in the cluster).
#   KUBE_CONTEXT=kind-healer scripts/outlier-experiment.sh
set -euo pipefail
cd "$(dirname "$0")/.."
CONTEXT=${KUBE_CONTEXT:-$(kubectl config current-context)}
DEMO_NS=${DEMO_NS:-outlier-demo}
HEALER_NS=${HEALER_NS:-healer-outliers}
WINDOW=${WINDOW:-90}
k() { command kubectl --context "$CONTEXT" "$@"; }
h() { command helm --kube-context "$CONTEXT" "$@"; }

cleanup() {
  h uninstall healer -n "$HEALER_NS" >/dev/null 2>&1 || true
  k delete namespace "$DEMO_NS" "$HEALER_NS" --wait=false >/dev/null 2>&1 || true
}
[ "${KEEP:-}" = "1" ] || trap cleanup EXIT

echo "== Deploying catalog (3 replicas, request counters at /metrics) in $DEMO_NS"
k create namespace "$DEMO_NS" >/dev/null 2>&1 || true
k create namespace "$HEALER_NS" >/dev/null 2>&1 || true
k -n "$DEMO_NS" apply -f demo/manifests/demo.yaml >/dev/null
k -n "$DEMO_NS" scale deploy/shop --replicas=0 >/dev/null       # only catalog matters here
k -n "$DEMO_NS" rollout status deploy/catalog --timeout=180s >/dev/null

start_traffic() {
  k -n "$DEMO_NS" delete pod traffic --ignore-not-found --wait=true >/dev/null
  k -n "$DEMO_NS" run traffic --image=curlimages/curl:8.11.1 --restart=Never --command -- sh -c \
    'while true; do printf "%s %s\n" "$(date +%s)" "$(curl -s -o /dev/null -m 2 -w "%{http_code}" http://catalog/work)"; sleep 0.1; done' >/dev/null
  k -n "$DEMO_NS" wait --for=condition=Ready pod/traffic --timeout=90s >/dev/null
}

degrade() {   # degrade <how many pods> : returns their names
  local n=$1 pod ip
  for pod in $(k -n "$DEMO_NS" get pods -l app=catalog -o jsonpath='{.items[*].metadata.name}' | tr ' ' '\n' | head -"$n"); do
    ip=$(k -n "$DEMO_NS" get pod "$pod" -o jsonpath='{.status.podIP}')
    k -n "$DEMO_NS" exec traffic -- curl -s -X POST "http://$ip:8080/degrade?ratio=0.5" >/dev/null
    echo "$pod"
  done
}

pod_uids() { k -n "$DEMO_NS" get pods -l app=catalog -o jsonpath='{.items[*].metadata.uid}' | tr ' ' '\n' | sort; }

measure() {   # measure <label> <pods to degrade>
  local label=$1 n=$2 t0 before after
  start_traffic
  sleep 10
  before=$(pod_uids)
  t0=$(date +%s)
  echo "   degraded: $(degrade "$n" | tr '\n' ' ') at $(date -u +%T); observing ${WINDOW}s"
  sleep "$WINDOW"
  after=$(pod_uids)
  k -n "$DEMO_NS" logs traffic > "/tmp/outlier-$label.log"
  replaced=$(comm -23 <(echo "$before") <(echo "$after") | grep -c . || true)
  python3 - "$t0" "$WINDOW" "$label" "/tmp/outlier-$label.log" "$replaced" <<'EOF'
import sys
t0, window, label, path, replaced = int(sys.argv[1]), int(sys.argv[2]), sys.argv[3], sys.argv[4], int(sys.argv[5])
rows = [l.split() for l in open(path) if len(l.split()) == 2]
after = [(int(t), c) for t, c in rows if int(t) >= t0]
last20 = [c for t, c in after if t >= t0 + window - 20]
failed = sum(c != "200" for _, c in after)
tail_rate = sum(c != "200" for c in last20) / max(len(last20), 1)
print(f"   requests: {len(after)}, failed: {failed} ({failed / max(len(after), 1):.0%}); "
      f"error rate in the last 20 s: {tail_rate:.0%}; pods replaced: {replaced}")
open(f"/tmp/outlier-result-{label}", "w").write(f"{len(after)} {failed} {tail_rate:.3f} {replaced}\n")
EOF
}

reset_catalog() {
  k -n "$DEMO_NS" rollout restart deploy/catalog >/dev/null
  k -n "$DEMO_NS" rollout status deploy/catalog --timeout=180s >/dev/null
}

echo "== A) Kubernetes alone, one replica degraded"
measure alone 1
reset_catalog

echo "== B) With the healer, one replica degraded"
h upgrade --install healer chart/k8s-auto-healer -n "$HEALER_NS" \
  --set image.repository=healer --set image.tag=local --set image.pullPolicy=IfNotPresent \
  --set "watchNamespaces={$DEMO_NS}" --set intervalSeconds=5 --set failureThreshold=3 \
  --set startupGraceSeconds=10 --set cooldownSeconds=30 --set outliers.windowSeconds=30 \
  --wait --timeout 180s >/dev/null
sleep 15
measure healer 1
echo "   healer events:"
k -n "$DEMO_NS" get events --field-selector reason=ErrorRateOutlier -o custom-columns=MSG:.message --no-headers | sed 's/^/     /'
reset_catalog
sleep 15

echo "== C) With the healer, every replica degraded (shared cause)"
measure systemic 3

read -r A_REQ A_FAIL A_TAIL A_REP < /tmp/outlier-result-alone
read -r B_REQ B_FAIL B_TAIL B_REP < /tmp/outlier-result-healer
read -r C_REQ C_FAIL C_TAIL C_REP < /tmp/outlier-result-systemic
echo
echo "| Run | Requests | Failed | Error rate, last 20 s | Pods replaced |"
echo "|---|---|---|---|---|"
echo "| A) one bad replica, Kubernetes alone | $A_REQ | $A_FAIL | $A_TAIL | $A_REP |"
echo "| B) one bad replica, with the healer | $B_REQ | $B_FAIL | $B_TAIL | $B_REP |"
echo "| C) every replica bad, with the healer | $C_REQ | $C_FAIL | $C_TAIL | $C_REP |"
ok=1
[ "$B_REP" -ge 1 ] || { echo "FAIL: the healer didn't replace the bad replica"; ok=0; }
awk -v t="$B_TAIL" 'BEGIN { exit !(t < 0.05) }' || { echo "FAIL: errors continued after the healer acted"; ok=0; }
[ "$C_REP" = 0 ] || { echo "FAIL: the healer evicted pods during a shared failure"; ok=0; }
[ "$ok" = 1 ]
