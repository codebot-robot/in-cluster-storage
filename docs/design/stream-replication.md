# Design Note: Streamserver High-Availability Replication

> **Project:** structured-data-streams
> **Status:** Proposal — not needed today. A single `wal-buffer` backed by a PV suffices for current deployments.

## 1. Motivation

A single `wal-buffer` backed by a persistent volume meets current durability and availability requirements. This note records our future HA replication design so we do not default to Raft if HA becomes necessary later, and documents how a 2-replica primary-backup protocol compares against PVs and cloud-specific appendable object stores.

Streamserver HA is simpler than general-purpose consensus for two reasons: the replicated state is an append-only byte stream (not an arbitrary state machine), and a linearizable cloud object store already sits directly underneath the buffer and can serve as the reconfiguration and fencing authority.

## 2. Options Compared

| Option | Durability | Write latency | Hard-crash failover | Cloud portability |
| :--- | :--- | :--- | :--- | :--- |
| Single-zone PV / Regional PD | 1 zone (2 w/ Regional PD) | < 1–2 ms | Tens of seconds–minutes (CSI attach) | Regional PD is GCP-specific |
| Zonal appendable object store | 1 zone | Sub-ms–single-digit ms | Fast (no CSI attach) | Cloud-specific (no R2 append) |
| 3-node Raft / Paxos | Multi-zone (3 replicas) | 1 cross-zone RTT | Hundreds of ms | Cloud-agnostic |
| 2-replica Primary-Backup + CAS | Multi-zone (2 replicas) | 1 cross-zone RTT | ~100 ms-class (flush + 1 PUT) | Cloud-agnostic (S3, GCS, R2) |

- **Single-zone PV / Regional PD:** Low write latency and zero per-operation API cost. On GCP, Regional PD provides synchronous 2-zone disk durability, but `ReadWriteOnce` PV failover after a hard node crash still waits on Kubernetes node eviction and CSI volume detach/attach (tens of seconds to minutes).
- **High-speed single-zone appendable object stores:**
  - *GCS Rapid Storage:* Zonal buckets with Hierarchical Namespace (HNS) and stateful bidirectional gRPC appendable objects supporting built-in single-writer takeover at sub-millisecond latency.
  - *AWS S3 Express One Zone:* Directory buckets supporting `PutObject` with `x-amz-write-offset-bytes` exact-offset CAS at single-digit millisecond latency, capped at 10,000 appends/parts per object (requiring periodic segment rolls).
  - *Cloudflare R2:* Immutable objects and multipart uploads only; no native append operation.
  - *Takeaway:* Zonal appendable stores eliminate CSI PV attach stalls and fixed PVC size limits, but remain single-zone, cloud-specific, and carry higher storage and per-operation API costs.
- **3-node Raft / Paxos:** Voting quorums, leader elections, joint consensus, log truncation, and follower catch-up are heavyweight machinery we do not need when replicating an append-only stream backed by a linearizable object store.
- **2-replica Primary-Backup with object-store epoch fencing (PacificA / Azure Storage pattern):** Synchronous multi-zone durability with only **2 replicas (`P` + `B`)**, ~100 ms-class failover with no CSI detach/attach wait, and full cloud portability across S3, GCS, and Cloudflare R2—all three support linearizable `PutObject` with `If-None-Match: *`.

## 3. Protocol Overview

The protocol follows the PacificA / Azure Storage pattern: a 2-replica chain (`P`, `B`) handles steady-state appends in memory/local disk, while immutable epoch manifests in object storage serialize every failover and membership change.

### 3.1 Epoch manifest

Each epoch is an immutable object at `streams/wal/epochs/<epoch>.json` with zero-padded `<epoch>` (matching the zero-padded `streams/wal/segments/%012d-%012d.wal` layout in [`docs/streams.md`](../streams.md) so `ListObjects` returns numeric order; or scoped per shard range to compose with `e<epoch>ss<start>se<end>`), containing:

```json
{"primary": "<id/addr>", "backup": "<id/addr>", "prev_epoch_end": 1048576}
```

Epoch transitions advance from `epoch` to `epoch+1` by writing `streams/wal/epochs/<epoch+1>.json` with `PutObject` conditioned on `If-None-Match: *`. Adding conditional create to `pkg/objectstore.Backend` is the only object-store prerequisite.

### 3.2 Steady-state `Append`

Steady-state writes take **one cross-zone RTT and zero object-store calls**:

1. `P` assigns monotonic log positions, appends the batch locally, and streams `(epoch, pos, bytes)` over a persistent gRPC stream to `B`.
2. `B` verifies `epoch == current_epoch`, writes the batch locally, and acks `pos` back to `P`.
3. `P` advances `replicated_pos` once `pos` is durable on both `P` and `B`, and only then acknowledges `Witness` clients or serves `Tail` reads up to `replicated_pos`.

Steady-state flushes to object storage (periodic, size-triggered, and explicit `Flush` RPCs), `Permanent` (`s3Seq`) acks, and per-stream `StreamStore` writes/sealing (`streams/<uuid>/from<from>-to<to>.wal`) must all stay bounded by `<= replicated_pos` so `P` never permanently acknowledges or seals records that `B` does not hold.

### 3.3 Failover and partition recovery

When `B` detects that `P` has failed, or when `P` detects that `B` has failed or stalled, the surviving replica initiates an epoch transition:

1. Immediately stop accepting new writes for `epoch`.
2. Flush all locally durable records from the last flushed position through its highest local position `N` to object storage as immutable, epoch-tagged segment(s), without sending acks or sealing per-stream objects for records `> replicated_pos` unless step 3 succeeds.
3. Race `PutObject(..., If-None-Match: *)` on `streams/wal/epochs/<epoch+1>.json` with `prev_epoch_end: N` and the new `{primary, backup}` pair.

Because `P` never acknowledges a record until `B` has stored it, **both** `P` and `B` hold 100% of acknowledged records (`N >= replicated_pos`). Under a network partition where both replicas race to advance the epoch, the object store's conditional PUT guarantees that exactly one commits `streams/wal/epochs/<epoch+1>.json`; the loser receives `412 Precondition Failed` and steps down.

Because starting a cold replacement pod in Kubernetes takes seconds rather than ~100 ms, keeping failover in the ~100 ms class requires either (a) promoting a warm standby as `B_new` directly in `epoch+1`, or (b) committing a temporary solo epoch `{primary: survivor, backup: ""}` in `epoch+1`—accepting either degraded 1-replica `Witness` durability or `Permanent`-only acks—until Kubernetes starts `B_new` and `epoch+2` adds it.

### 3.4 Zero-catch-up backup replacement

Because every epoch transition flushes the entire un-flushed tail of `epoch` (`..N`) to object storage *before* committing `streams/wal/epochs/<epoch+1>.json`, a replacement backup `B_new` (whether joining from a warm standby in `epoch+1` or after a solo epoch in `epoch+2`) starts completely empty at `prev_epoch_end`. No backup log catch-up or snapshot transfer protocol is needed; any read prior to `prev_epoch_end` is served from immutable object-store segments.

## 4. Invariants and Edge Cases

- **Strict `replicated_pos` bound on acks, flushes, and `Tail`:** `P` must never return `Witness` or `Permanent` (`s3Seq`) acks, emit `Tail` records, run steady-state flushes (periodic, size-triggered, or explicit `Flush`), or write/seal per-stream `StreamStore` objects (`streams/<uuid>/from<from>-to<to>.wal`, which are not truncated by `prev_epoch_end`) above `replicated_pos`. Records written locally on `P` but not yet acked by `B` can be truncated if `B` wins `epoch+1` with a smaller `N`; exposing or sealing them would break durability-before-visibility or leak truncated records into per-stream files. Failover step 2 may flush through local `N`, but records `> replicated_pos` are only committed if its `epoch+1` manifest PUT wins.
- **Epoch-tagged segments and reader truncation:** Flushed segment keys live under `streams/wal/segments/e<epoch>-<first>-<last>.wal` (with zero-padded fields). Because `B` replicates `(epoch, pos, bytes)` verbatim from `P`, any overlapping segments flushed from the same `epoch` are byte-identical on their overlap; if a partitioned `P` flushes past the winning `prev_epoch_end` before receiving `412`, those trailing records are orphaned, and readers walking epoch `e` truncate at `streams/wal/epochs/<e+1>.json`'s `prev_epoch_end` and ignore any segment or record beyond it.
- **Preserving per-stream `writer_epoch` across failover:** Today `wal-buffer` stores per-stream writer epochs and locks only in local `<data-dir>/writer-locks/<stream_id>` files. Under HA replication, `writer_epoch` advances must survive primary failover—for example, by logging writer-epoch transitions as control records in the replicated streamserver log so `B` holds the exact `writer_epoch` state on takeover without separate local-only lock files. `P` must wait for a `writer_epoch` transition to reach `replicated_pos` before returning `HelloAck`, otherwise failover to `B` would lose the new epoch and let a superseded leader keep appending.
- **Simultaneous 2-replica / 2-zone failure trade-off:** Running `P` and `B` on `emptyDir` or local NVMe minimizes write latency and simplifies pod replacement, but loses un-flushed `Witness` data if both replicas (or both zones) fail simultaneously. Backing each replica with a persistent disk preserves un-flushed tails across correlated node restarts at the cost of PV lifecycle management.
- **Client discovery and reconnect:** Existing stream clients already handle failover cleanly: on reconnect to the new primary, `Hello`/`HelloAck` reconciles watermarks, `wal-buffer` deduplicates retries by `(stream_id, stream_seq)`, and superseded leaders are refused with `NotLeader` and `writer_epoch`. Clients only need routing or discovery to reach the current epoch's `primary`.

## 5. Open Questions

1. **Bounding failover flush latency:** How to size `--flush-bytes` and `--flush-interval` so the un-flushed tail flushed during step 2 of failover stays small enough for fast takeover without inflating steady-state object-store PUT costs.
2. **Health checks and failover timeouts:** Choosing probe intervals and failure thresholds that trigger quick takeover on real crashes while avoiding spurious epoch bumps during GC pauses or brief network hiccups.
3. **Writer-lock control records:** Whether to log per-stream `writer_epoch` and holder transitions inline as control records in the replicated streamserver log (filtering them out of client `Tail`) or replicate them through a dedicated metadata record stream.
4. **Composing with sharding:** How per-shard `(P, B)` replica epoch chains compose with shard splitting and merging (`e<epoch>ss<start>se<end>`) in [`docs/streams.md`](../streams.md)—specifically whether shard splits share the same epoch manifest or nest a replica epoch inside each shard epoch.
