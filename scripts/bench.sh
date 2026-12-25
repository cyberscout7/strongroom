#!/usr/bin/env bash
# Measures deduplication, backup and restore speed, and recovery from a lost node, against a
# fresh docker compose stack. It deletes that stack's volumes before and after.
set -euo pipefail
cd "$(dirname "$0")/.."
export COMPOSE_PROJECT_NAME=strongroom-bench
work=$(mktemp -d)
trap 'docker compose down -v >/dev/null 2>&1; rm -rf "$work"' EXIT
export STRONGROOM_URL=http://127.0.0.1:8080 STRONGROOM_TOKEN=dev-api-token
go build -o "$work/sr" ./cmd/strongroom
docker compose down -v >/dev/null 2>&1
docker compose up -d >/dev/null 2>&1
ready() { for _ in $(seq 60); do curl -fs $STRONGROOM_URL/readyz >/dev/null && return; sleep 0.5; done; exit 1; }
metric() { curl -fs $STRONGROOM_URL/metrics | awk -v m="$1" '$1==m{printf "%.0f", $2/1048576}'; }
ready

echo "== 10 daily backups of 512 MiB: each day rewrites ten 256 KiB regions and inserts one line near the start"
python3 -I - "$work" <<'PY'
import os, random, sys
random.seed(1)
os.mkdir(sys.argv[1] + "/data")
for i in range(8):
    open(f"{sys.argv[1]}/data/db{i}.img", "wb").write(random.randbytes(64 << 20))
PY
for day in $(seq 10); do
  if [ "$day" -gt 1 ]; then
    python3 -I - "$work/data" "$day" <<'PY'
import random, sys
d, day = sys.argv[1], int(sys.argv[2])
random.seed(day)
for _ in range(10):
    with open(f"{d}/db{random.randrange(8)}.img", "r+b") as f:
        f.seek(random.randrange(63 << 20)); f.write(random.randbytes(256 << 10))
p = f"{d}/db{day % 8}.img"
b = open(p, "rb").read()
open(p, "wb").write(b[:1000] + b"one inserted line\n" + b[1000:])
PY
  fi
  "$work/sr" backup -source bench "$work/data"
done
logical=$(metric strongroom_logical_bytes) unique=$(metric strongroom_unique_bytes)
echo "protected ${logical} MiB, stored ${unique} MiB before replication"

echo "== restore the latest"
"$work/sr" restore -source bench "$work/out" && diff -r "$work/data" "$work/out" && rm -rf "$work/out"

echo "== kill one storage node in the middle of a backup of 256 MiB of new data"
mkdir "$work/new" && head -c 256M /dev/urandom > "$work/new/new.img"
"$work/sr" backup -source during-failure "$work/new" & pid=$!
sleep 1; docker compose kill node2 >/dev/null 2>&1; echo "node2 killed"
wait $pid

echo "== restore everything with that node still down"
"$work/sr" restore -source during-failure "$work/out" && diff -r "$work/new" "$work/out" && rm -rf "$work/out"
"$work/sr" restore -source bench "$work/out" && diff -r "$work/data" "$work/out" && rm -rf "$work/out"

echo "== erase the dead node's disk, bring it back empty and repair"
docker compose rm -f node2 >/dev/null 2>&1; docker volume rm ${COMPOSE_PROJECT_NAME}_node2 >/dev/null
docker compose up -d node2 >/dev/null 2>&1; sleep 3
for _ in $(seq 10); do
  start=$(date +%s.%N); report=$("$work/sr" repair)
  echo "$report in $(python3 -c "import time;print(round(time.time()-$start,1))")s"
  [[ $report == *'"nodes_down":[]'* ]] && break; sleep 1
done
"$work/sr" repair
