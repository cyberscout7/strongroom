#!/usr/bin/env bash
# Deploys to the current kubectl cluster, then backs up and restores while a storage pod is
# killed. The strongroom:local image must already be loaded into the cluster.
set -euo pipefail
cd "$(dirname "$0")/.."
work=$(mktemp -d)
trap 'kill $(jobs -p) 2>/dev/null || true; rm -rf "$work"' EXIT
k() { kubectl -n strongroom "$@"; }

go build -o "$work/strongroom" ./cmd/strongroom
kubectl apply -k k8s/
k rollout status statefulset/postgres statefulset/node deployment/coordinator --timeout=180s

forward() {
  # Not through k(): $! would then be a subshell, and killing it would leave kubectl running.
  kubectl -n strongroom port-forward "$1" 18080:8080 >/dev/null & forward_pid=$!
  for _ in $(seq 30); do curl -fs "$STRONGROOM_URL/readyz" >/dev/null && return; sleep 1; done
  echo "$1 did not become reachable" >&2; exit 1
}
export STRONGROOM_URL=http://127.0.0.1:18080 STRONGROOM_TOKEN=dev-api-token
forward svc/coordinator

mkdir "$work/data"
head -c 50M /dev/urandom > "$work/data/one.bin"
"$work/strongroom" backup -source smoke -retain-days 1 "$work/data"

echo "== scale to two storage nodes, back up and restore without the third"
k scale statefulset/node --replicas=2
k wait --for=delete pod/node-2 --timeout=60s
head -c 20M /dev/urandom > "$work/data/two.bin"
"$work/strongroom" backup -source smoke -retain-days 1 "$work/data"
"$work/strongroom" restore -source smoke "$work/out"
diff -r "$work/data" "$work/out"

echo "== bring it back, repair, and check the retention lock"
k scale statefulset/node --replicas=3
k rollout status statefulset/node --timeout=120s
for _ in $(seq 30); do
  report=$("$work/strongroom" repair)
  echo "$report"
  [[ $report == *'"nodes_down":[]'* ]] && break
  sleep 2
done
[[ $report == *'"nodes_down":[]'* && $report == *'"lost":0'* ]]
answer=$("$work/strongroom" delete 1 2>&1 || true)
echo "$answer"
[[ $answer == *"is locked until"* ]]

echo "== kill one coordinator and restore through the other straight away"
kill "$forward_pid"; wait "$forward_pid" 2>/dev/null || true
read -r first second < <(k get pod -l app=coordinator -o jsonpath='{.items[*].metadata.name}{"\n"}')
k delete pod "$first" --now
forward "pod/$second"
rm -rf "$work/out"
"$work/strongroom" restore -source smoke "$work/out"
diff -r "$work/data" "$work/out"
echo "smoke test passed"
