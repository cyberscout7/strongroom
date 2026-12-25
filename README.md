# Strongroom

A small distributed backup system in Go. It keeps each piece of data on three storage nodes, stores
repeated data once, locks snapshots so they cannot be deleted early, and warns when a backup looks
like ransomware got there first.

**Go 1.27 · gRPC · PostgreSQL 16 · Docker Compose · Kubernetes · Prometheus metrics · GitHub Actions**

**At a glance** (measured on one 4-core machine running everything; see [Results](#results))

- Ten daily backups of 512 MiB took **585 MiB** instead of 5,120 MiB, before replication.
- Backups and restores keep working with **one of three storage nodes dead**, and a wiped node is
  refilled automatically.
- Flags **6 of 7** simulated ransomware patterns, and wrongly flags 1 of 9 harmless ones.
- **33 tests** under the race detector, 15 of them end to end on real PostgreSQL and gRPC nodes.

## How it works

```
 strongroom CLI ──HTTP──▶ coordinator (any number) ──gRPC──▶ node 1 ─ disk
 split, hash, upload        │ placement, quorum      ──────▶ node 2 ─ disk
 only what is missing       ▼ repair, GC, detection  ──────▶ node 3 ─ disk
                        PostgreSQL: snapshots, chunk list, retention locks
```

**Backup.** The client cuts files into chunks of 64 KiB to 1 MiB (256 KiB expected before the limits)
at points chosen by content, and names each by its SHA-256. It asks which are missing and uploads
only those. Each goes to 3 nodes and succeeds once 2 have it on disk (fsynced). The snapshot is then
committed in one database transaction.

**Restore.** The client fetches chunks from any node with a good copy. The node, the coordinator and
the client each check the hash.

**Repair** re-reads every chunk on every node, sets damaged ones aside and re-creates missing copies.
**Garbage collection** removes chunks no snapshot uses.

## Results

**Backup, restore, failure** ([`scripts/bench.sh`](scripts/bench.sh), output in
[`results/benchmark.txt`](results/benchmark.txt)). Data is random; each day rewrites ten 256 KiB
regions and inserts one line near the start of a file.

| | |
|---|---|
| First backup, 512 MiB | 8.5 s (about 61 MiB/s, written to 3 nodes) |
| Each later backup | about 2.1 s, uploading 7 to 11 MiB |
| 10 backups: protected / stored | 5,120 MiB / 585 MiB |
| Restore 512 MiB | 3.6 s |
| Back up 256 MiB while one node is killed | 3.7 s, succeeded; restored identical |
| Refill a wiped node: 2,762 chunks | 8.3 s |

**Ransomware detection** ([`tools/simulate`](tools/simulate), 50 generated file trees per scenario, table in
[`results/detection.md`](results/detection.md)). Six attacks were flagged in all 50 trees. Attackers who
write encrypted data as base64 text were missed in all 50. The only false alarm was a user encrypting a
whole folder on purpose, which looks the same. The scenarios are synthetic and written by the same
person as the detector: they show it behaves as designed, not how it does against real malware.

### What testing found (and what changed)

1. **Garbage collection could judge by an outdated view.** A stress test with almost no grace period
   ran backups against the collector. The `DELETE` waited for a commit, then still evaluated its "no
   snapshot uses this" check as of before that commit. The foreign key refused the delete, so nothing
   was lost, but the logic was wrong. The row is now locked in a statement of its own first.
2. **A vanished pod made every write wait 5 s.** On Docker a dead node refuses connections at once. On
   Kubernetes its address went silent, so a 20 MiB backup took 20 s. Nodes that do not answer are now
   left alone for 10 s, provided the rest can still make a quorum. The same backup now takes 5.7 s: one
   timeout instead of several.
3. **Encrypting a little per day went unnoticed.** Each step was compared only with the last clean
   snapshot. The oldest of the last 7 clean snapshots is now checked too.
4. **Repair copied one chunk at a time.** Eight workers cut refilling a node from 22.6 s to 8.3 s.

## Design decisions

| Choice | Why |
|---|---|
| Content-defined chunks, not fixed blocks | Inserting a byte shifts every later fixed block; here only nearby chunks change |
| Rendezvous hashing for placement | Every coordinator computes the same nodes with no shared table |
| Write to 3, succeed at 2 | One node can be down without stopping backups. Chunks never change, so any copy with the right hash is right, and reads need only one |
| Retention lock as a database trigger | A bug or a leaked API token cannot bypass it |
| Entropy **and** unknown file type | Photos and zip files are high-entropy too, but keep a known signature; encryption destroys it |
| Coordinators keep nothing on disk | Run several; a PostgreSQL advisory lock lets one do maintenance at a time |

## Run it

```bash
docker compose up -d --build
```

```bash
export STRONGROOM_TOKEN=dev-api-token
```

```bash
go run ./cmd/strongroom backup -source laptop -retain-days 7 ~/Documents
```

```bash
go run ./cmd/strongroom list
```

```bash
go run ./cmd/strongroom restore -source laptop /tmp/restored
```

Restoring by `-source` picks the latest snapshot that was not flagged; `-snapshot ID` picks any.

**Kubernetes:** load the `strongroom:local` image into your cluster, then `kubectl apply -k k8s/`.
[`scripts/k8s-smoke.sh`](scripts/k8s-smoke.sh) deploys, takes a storage pod away during use, and restores
through the surviving coordinator. It passed on k3s 1.34 (single machine); CI runs it on kind.

**Tests:** need a PostgreSQL server the tests may create databases on.

```bash
docker run -d --rm -p 55432:5432 -e POSTGRES_PASSWORD=test postgres:16-alpine
```

```bash
TEST_DATABASE_URL=postgres://postgres:test@127.0.0.1:55432/postgres go test -race ./...
```

## Known limitations

- **PostgreSQL is a single point of failure.** The nodes are replicated, the metadata is not. Real use
  needs a replicated database and its own backups.
- **The retention lock stops API users and mistakes, not an administrator** who can drop the trigger or
  wipe the disks.
- **No encryption** at rest or between services; put it behind TLS. There is one API token, no per-user access.
- The client reports each file's entropy and type. A compromised client could lie and hide an attack.
- Encrypting fewer than 10 files, or under 10% of them, does not raise the alarm.
- Links and special files are skipped (the CLI says how many); owners and timestamps are not restored.
- Files that change while being read are not captured at one instant.
- Tested with three nodes on one machine. Behaviour at hundreds of nodes is unmeasured.
