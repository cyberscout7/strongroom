# Learning guide

Read this before you present the project. The aim is to explain any part without notes, and to have
changed the code yourself. Plan about two weeks.

## Order to read the code

| Day | Read | Be able to explain |
|---|---|---|
| 1–2 | [A Tour of Go](https://go.dev/tour/): basics, methods, interfaces, concurrency | goroutine, channel, `defer`, `context`, error wrapping |
| 3 | `internal/chunker` | Why does inserting one line change only a chunk or two? |
| 4 | `internal/chunkstore/store.go` | Why temp file, fsync, rename, then fsync the directory? |
| 5 | `internal/placement` | What moves when a node leaves? |
| 6–7 | `internal/cluster` | What happens, step by step, when a node dies mid-write? |
| 8–9 | `internal/meta`, `schema.sql` | Which three things protect a chunk from being deleted too soon? |
| 10 | `internal/detect` | Why is entropy alone not enough? |
| 11 | `internal/api`, `internal/client` | Which requests are retried, and why not commit? |
| 12 | `k8s/`, `scripts/k8s-smoke.sh` | Why a StatefulSet for nodes and a Deployment for coordinators? |

## Break it yourself

1. Run a backup, `docker compose kill node2`, back up again, restore. Read the coordinator's log.
2. Overwrite a chunk file inside a node's volume. Restore, then run `strongroom repair`.
3. In `CollectGarbage`, remove the `SELECT ... FOR UPDATE` statement and run the race test:
   `go test -race -run Racing ./internal/api`. Explain the error.
4. Try `DELETE FROM snapshots;` in `psql` on a locked snapshot.

## Questions to expect

**Why 2 of 3 and not all 3?** All 3 would stop backups when one node is down. With 2, one more failure
before repair still leaves a copy.

**Do you need read quorums?** No. A chunk's name is the hash of its content, so it never has versions. Any
copy that matches its hash is correct.

**Where is the consistency boundary?** The PostgreSQL commit. Chunks uploaded without a commit are
garbage, never a half-visible snapshot.

**How can GC delete a chunk a running backup is counting on?** The backup touches each chunk; GC skips
those touched within the grace period. If the grace runs out anyway, commit finds the chunk missing and
refuses with 409. The foreign key backs that up.

**How would an attacker beat the detector?** Write base64, keep the file header intact, stay under 10
files or 10%, or stretch the attack over more than 7 backups.

**What breaks first at scale?** Repair and GC list every chunk in memory and re-read every disk. Next:
split the hash range into shards and scrub a few at a time. The snapshot's file list is one JSON value too.

**How is this different from Rubrik?** It shares ideas: immutability, deduplication, anomaly detection. It
is a learning project and has no VM or database integration, encryption, access control or scale.

## Add something of your own

Each is a day or two, and gives you a commit history and a story that are yours:

- Compress chunks with zstd before storing. (Where: before or after hashing? Why?)
- Catch base64: text with entropy very close to 6 bits per byte and almost no spaces.
- Encrypt chunks with AES-GCM. What happens to deduplication if every client has its own key?
- TLS between coordinator and nodes.
- A `diff` command that compares two snapshots.

## Be straightforward about how it was made

If asked, say you built it with an AI assistant, then show what you understand and what you changed.
Interviewers find out quickly when someone cannot explain their own code.
