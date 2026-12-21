# Streams (WAL) Architecture & Design

> **Project:** structured-data-streams

This document describes the design, implementation, durability semantics, wire formats, and roadmap for the **Streams** service (historically implemented under the `wal` package) in the `in-cluster-storage` project.

---

## Overview

**Streams** provides a lightweight, high-performance, tiered write-ahead log (WAL) and streaming ingestion system designed for Kubernetes clusters. It combines ultra-low latency local-disk commits, fast in-cluster network replication to a central witness buffer, and asynchronous batch flushing to permanent cloud object storage (e.g. Google Cloud Storage or Amazon S3).

Streams supports flexible acknowledgement modes depending on application consistency and durability requirements:
1. **Mode 1 — Write locally and ack (`Local`):** Acks immediately after appending and fsyncing to fast node-local disk (< 1 ms latency). Asynchronous replication streams records in the background to the central buffer service.
2. **Mode 2 — Ack when written to central service (`Witness`):** Acks once the record is transmitted over gRPC, micro-batched into a group commit, and fsynced to the central witness buffer's local disk (~2–10 ms latency).
3. **Mode 3 — Ack when flushed to permanent object storage (`Permanent`):** Acks only once the record is sealed into an immutable segment object and committed in cloud object storage (typical on-demand GCS/S3 write latency of ~200 ms – 2 s).

Streams enables workloads to achieve:
- **Sub-millisecond write latency:** Workloads can write locally and achieve immediate durability against local process crashes.
- **Resilient in-cluster durability:** Changes are asynchronously streamed over bidirectional gRPC to a central witness buffer (`streamserver`) that performs group commits with fsync.
- **Cost-effective permanent retention:** The WAL buffer multiplexes multiple client streams into a streamserver log and periodically flushes streamserver log segments to object storage as immutable self-describing segments.
- **Unified catch-up and real-time tailing:** Consumers can tail per-stream records seamlessly across historical object storage files, local disk files, and live commits, or tail merged streamserver log records in global position order from local segment files and live commits.

---

## Layers

The storage stack is divided into five layers:

| # | Name | What it is | Where |
|---|---|---|---|
| 1 | **Object store** | S3/GCS. Durable; each write is slow and costs money. | external |
| 2 | **Streamserver log** | One log per buffer process. Records from all streams are interleaved, written to local disk first, then flushed to the object store in batches. This layer does both the local buffering and the multiplexing. | `pkg/wal/streamserver` |
| 3 | **Stream** | What a client sees: a named sequence of opaque records, numbered by `stream_seq`. The stream client holds an `Append` session to the stream server over gRPC and is acknowledged as records reach local disk and then the object store. Today the stream server treats a second append at a sequence number it already has as a retry, so it assumes one writer per stream; whether a stream may have one writer or several is decided by the layers above. | `pkg/wal/streamserver`, `pkg/wal/client` |
| 4 | **Structured data stream** | A convention inside the record payload: a type id plus a protobuf body, and above that the change log and snapshots. The stream server never looks inside a payload. | `pkg/sds` |
| 5 | **Application** | The ObjectFS controller, with one metadata stream per volume. | `pkg/objectfs/controller` |

Layer 3 has two ends: the **stream client** is the library in the application's process (`pkg/wal/client`), and the **stream server** is the WAL buffer process (`cmd/streamserver`, `pkg/wal/streamserver`) that serves streams and implements the streamserver log. Layers 2 and 3 are distinct: the streamserver log is about batching and durability across multiple streams, while a stream is about ordered records identified by `stream_seq`.

The stream client keeps its own copy of its records in its **local buffer** (records are kept in memory for sending and replay, and in segment files under the directory passed to `Open`), which belongs to layer 3, not the streamserver log; how much to keep locally is the client's trade of durability against speed. Each acknowledgement level defines where a record is placed: `Local` is the stream client's local buffer, `Witness` is the stream server's disk (the local part of the streamserver log), and `Permanent` is the object store.

---

## Architectural Design

```
+---------------------------------------------------------------------------------+
|                                Kubernetes Node                                  |
|                                                                                 |
|  +--------------------+        Local Disk Fsync                                 |
|  | Application / Pod  | -----------------------------> [ stream-<id>-*.wal ]   |
|  | (e.g. DB / Client) |                               (ClientSegmentStore)      |
|  +--------------------+                                         |               |
|            |                                                    | (S3 Ack GC)   |
|            | (Streams Client Library)                           v               |
|            +==================== gRPC Stream ===================+               |
+--------------------------------------|------------------------------------------+
                                       |
                                       | Bidirectional Append
                                       v
+---------------------------------------------------------------------------------+
|                      Central Witness Service (streamserver)                     |
|                                                                                 |
|  +---------------------------------------------------------------------------+  |
|  | Group Commit Engine (Batching & Monotonic Position Assignment)            |  |
|  +---------------------------------------------------------------------------+  |
|         |                                              |                        |
|         v (Local Fsync)                                v (Tail Subscribers)     |
|  [ log-*.wal ]                                   +----------------------+       |
|  (LogSegmentStore)                               | StreamServer.Tail()  |       |
|         |                                        +----------------------+       |
|         v (Periodic / Size-triggered Flush)                                     |
+---------|-----------------------------------------------------------------------+
          |
          v
+---------------------------------------------------------------------------------+
|                             Permanent Object Storage                            |
|                                                                                 |
|  streams/wal/segments/000000000001-000000000500.wal                             |
|  streams/wal/segments/000000000501-000000001000.wal                             |
+---------------------------------------------------------------------------------+
```

### Top-Level Object Storage Layout

An object storage bucket is divided into top-level prefixes by subsystem:

```
streams/<uuid>/...            per-stream files and snapshots
streams/wal/segments/...      the streamserver log all per-stream files derive from
blobs/                        content-addressed file data
volumes/<pvc>/stream.id       PVC to stream pointers
```

- `streams/<uuid>/`: Per-stream WAL files (`from<from>-to<to>.wal`) and projection snapshots (`snapshots/<format>/...`).
- `streams/wal/segments/`: Streamserver log segment files (`<first_pos>-<last_pos>.wal`) committed across all streams.
- `blobs/`: Content-addressed data chunks and packfiles managed by the blob store.
- `volumes/`: Metadata mapping PVCs / volume IDs to stream IDs.

### Key Components

1. **Client Library (`pkg/wal/client`):**
   - Embedded in writer pods or node daemons.
   - Manages a local `ClientSegmentStore` on node storage (`/data/wal/stream-<stream_id>-*.wal`).
   - Appends records locally (deferring `fsync` to `Wait`/`Flush`), guarantees per-stream strictly increasing sequence numbers (`stream_seq`), and handles automatic backpressure if un-flushed data exceeds `maxRetainedBytes`.
   - Maintains a background streaming gRPC connection to `streamserver`, replaying unacknowledged records after disconnections or server restarts.
   - Automatically cleans up local segment files once object storage acknowledges durability (`DeleteSegmentsBeforeS3Ack`).

2. **Central Buffer Service (`cmd/streamserver`, `pkg/wal/streamserver`):**
   - Deployed as a Kubernetes `StatefulSet` or Service (`streamserver`).
   - Takes an exclusive advisory lock (`flock`) on its data directory, waiting a bounded time if another process holds it, to ensure only one stream server process serves from it at a time.
   - Merges concurrent appends from multiple independent streams into a single globally ordered sequence of log records identified by a monotonic 64-bit `position` (the streamserver log).
   - Uses a micro-batched **group commit loop** (`batchMaxDelay`, `batchMaxSize`) to fsync batches to the streamserver log on local disk (`LogSegmentStore`).
   - Periodically packages committed records into immutable, self-describing streamserver log segment objects in cloud storage (`streams/wal/segments/<first_pos>-<last_pos>.wal`).

3. **Unified Tail Reader (`StreamServer.Tail`):**
   - When `stream_id` is set, delegates to per-stream tailing across remote sealed per-stream objects, local per-stream files, and live commits.
   - When `stream_id` is unset, provides a continuous stream of merged records ordered by `position` directly from local streamserver log segment files (`LogSegmentStore.ReadFrom`, covering both flushed `<first>-<last>.wal` and active `log-<first>.wal` files) and live commits via real-time waiter notifications.

---

## Durability Levels & Watermarks

Streams defines three progressive durability levels:

| Level | Watermark Name | Description | Latency Profile |
| :--- | :--- | :--- | :--- |
| **`Local`** | `localSeq` | Record is written and fsynced to the client node's local disk. | < 1 ms (NVMe / SSD) |
| **`Witness`** | `witnessSeq` | Record is received by the central buffer service, assigned a global `position`, and fsynced to the streamserver log on the buffer's disk. | Network RTT + Group Commit Fsync (~2–10 ms) |
| **`Permanent`** | `s3Seq` | Record is included in a sealed segment uploaded to object storage. | Typical cloud object store write latency (~200 ms – 2 s on-demand `Flush()`, or 10–60 s periodic background flush) |

### Lifecycle of an Append

```
Client Appends Payload
       │
       ▼
1. Write to local client segment ────> Returns localSeq; Wait(..., Local) fsyncs (Mode 1)
       │
       ▼
2. Send AppendRecord over gRPC stream
       │
       ▼
3. Server batches with other streams into streamserver log & fsyncs to local disk ──> Sends Ack(witnessSeq) (Mode 2)
       │
       ▼
4. Server uploads segment to Object Storage ──> Sends Ack(s3Seq) (Mode 3)
       │
       ▼
5. Client deletes local segments whose records <= s3Seq
```

### Client API Reference

See [`pkg/wal/client/client.go`](../pkg/wal/client/client.go) for Go client definitions (`Stream` interface, `Open`, `Append`, `Wait`, `Flush`, `Watermarks`, and `Close`).

---

## Crash-Safety & Failure Assumptions

This section states the crash-safety contract enforced by the current implementation in `pkg/wal`, `pkg/wal/client`, and `pkg/wal/streamserver`, including what is *not* guaranteed. Higher layers (SDS, ObjectFS) should rely only on the guarantees documented here.

### Durability Guarantees vs. Failure Modes

`Append` writes a `WALC` record to the client's local segment file **without calling `fsync`** and queues it for asynchronous replication. `Wait` (at `Local`, `Witness`, or `Permanent`) and `Flush` call `fsync` on the client's active local segment file (unless `WithoutFsync()` was configured for tests) before waiting on any remote watermark. `Witness` waits for `streamserver` to assign a global `position` and `fsync` the batch to `--data-dir` (`LogSegmentStore.AppendBatch`). `Permanent` waits for `Witness` first, then waits for `streamserver` to upload an immutable streamserver log segment (`streams/wal/segments/<first_pos>-<last_pos>.wal`) via `PutObject`.

| Acknowledgement | Client crash, local WAL dir preserved | Client crash, local WAL dir lost | `streamserver` `SIGKILL`, `--data-dir` preserved | `streamserver` `SIGKILL`, `--data-dir` lost |
| :--- | :--- | :--- | :--- | :--- |
| **Un-`Wait`ed `Append`** | Survives process crash while OS page cache survives; **not** guaranteed across node crash/power loss (no `fsync`). | **Not guaranteed** (lost unless background sender already replicated and `streamserver` committed it). | Survives on client; replayed on reconnect. | Survives on client; replayed on reconnect. |
| **`Local`** | **Guaranteed** on local disk (`fsync`ed); replayed on reopen unless another writer diverged the stream on `streamserver`. | **Not guaranteed** (lost unless already witnessed by `streamserver`). | Survives on client; replayed on reconnect. | Survives on client; replayed on reconnect. |
| **`Witness`** | **Guaranteed** on `streamserver` `--data-dir` (and client local disk). | **Guaranteed** on `streamserver` `--data-dir` until flushed to object storage. | **Guaranteed**: recovered from `--data-dir` on startup and queued for startup flush. | **Not guaranteed** on `streamserver` alone; recovers only to `s3_acked_stream_seq`. Survives only if a client still has the record locally and replays it; **lost** if both `--data-dir` and client local WAL dir are lost before flush. |
| **`Permanent`** | **Guaranteed** in object storage. | **Guaranteed** in object storage. | **Guaranteed** in object storage. | **Guaranteed** in object storage. |

Additional failure-mode behavior:

- **Buffer local write/fsync failure:** `LogSegmentStore.AppendBatch` makes up to 4 attempts total (`WriteAt` + `fsync` at the same offset: initial attempt plus up to 3 retries, 10 ms apart). If all attempts fail, `streamserver` stops fatally without advancing `witnessSeq` or acknowledging the batch.
- **Buffer data-directory lock:** `streamserver` acquires an exclusive advisory `flock` on `<data-dir>/lock` (waiting up to `--data-dir-lock-timeout`, default `30s`) so two server processes do not serve the same directory simultaneously. This lock is host-local and does not coordinate across nodes sharing a network filesystem.
- **Torn trailing writes on disk:**
  - *Client segments (`stream-<id>-*.wal`):* On open, `NewClientSegmentStore` scans every segment file. If a trailing record is truncated, fails magic/length checks, or fails its CRC32C checksum, it copies the file to `<file>.<unix-nano>.recover`, truncates to the last valid record boundary, and `fsync`s. Empty or 0-record files are removed. A torn or invalid 16-byte `OFWL` segment header is **not** auto-repaired and causes `Open` to fail.
  - *Buffer local segments (`<data-dir>/segments/`):* On startup, `NewLogSegmentStore` repairs torn trailing writes **only in the newest un-rolled** `log-*.wal` file (truncated/corrupt trailing record -> `.recover` backup, truncate, and `fsync`; torn `OFWL` header -> `.recover` backup and remove; 0-record file -> remove) and renames non-empty un-rolled files to closed `<first>-<last>.wal` files. Closed `<first>-<last>.wal` files and older un-rolled files are opened read-only without repair, so corruption or truncation fails `streamserver` startup instead of silently dropping committed history.
  - *Flushed object-storage segments:* Read strictly without tail repair; any truncated or corrupt record fails startup (aggregated segments) or per-stream `Tail` (sealed per-stream objects).
- **Object storage unavailability:**
  - *At `streamserver` startup:* `NewServerWithRetry` refuses to start serving until it can list `streams/wal/segments/` and read uncovered segments to establish `last_flushed_position` and stream watermarks. While the backend returns `objectstore.ErrUnavailable`, it retries with exponential backoff (`1s` doubling to `15s`); any other error fails startup immediately. The best-effort startup flush of a recovered local-only tail logs a warning on failure and lets the server start, retrying in the background flush loop.
  - *During normal operation:* On flush, `streamserver` rolls the active append file into a closed `<first>-<last>.wal` file and uploads its bytes directly. Failed uploads keep that closed file queued and retry the same object name and bytes every `5s` (`flushRetry`), while returning errors to explicit `Flush` RPC callers; new commits accumulate in the next active file. `Append`, `Local`, and `Witness` acks continue for streams already discovered in `streamserver`, bounded by client `maxRetainedBytes` backpressure (default `256 MB`, since `s3Seq` stops advancing) and `streamserver` disk capacity. `Permanent` waits block or fail until object storage recovers and a flush succeeds. `StreamStore.listings` caches each stream's remote listing for the lifetime of the `streamserver` process (including across idle stream eviction), so only a stream not yet successfully listed in this process calls `ListObjects` on `streams/<stream_id>/`; on `objectstore.ErrUnavailable`, `streamserver` refuses `Hello` with `codes.Unavailable` (1 s resend hint, which also fails `client.Open` immediately) rather than treating the stream as empty. Per-stream `Tail` requests that must read evicted historical objects from object storage fail during the outage.

### Single-Writer Assumption & Current Boundaries

The stream layer enforces **at most one active leader per `stream_id`** using durable server-issued writer epochs and a per-stream writer lock. On `streamserver`, any incoming `Append` record with `stream_seq <= witnessSeq` is treated as an idempotent retry (silently dropped without comparing payloads, triggering an `Ack`), and any record with `stream_seq > witnessSeq + 1` is rejected as a sequence gap (`codes.InvalidArgument`).

How single-writer leadership is coordinated today:

- **Durable writer-lock & epoch file:** `pkg/wal/client` generates one random UUID per process (`client_id`) sent in `Hello.client_id`; `streamserver` rejects an empty `client_id` with `codes.InvalidArgument`. For each stream, `streamserver` (`pkg/wal/streamserver/writer_lock.go`) persists both the current writer `epoch` and `holder` (`<epoch> <hex-holder>\n`) to `<data-dir>/writer-locks/<stream_id>` via temp file, `fsync`, atomic rename, and directory `fsync`. The persisted `epoch` survives clean release, grace-period expiry, idle stream eviction, and `streamserver` restarts (clearing the holder rewrites the file with an empty holder while keeping `epoch` intact).
- **Fresh claims (`Hello.epoch == 0`) & grace period:** When `client.Open` opens a stream handle, it sends `Hello.epoch == 0` to request a fresh writer claim (`pkg/wal/streamserver/server.go`). While another `client_id` has an active session attached, has `inFlight` commits draining, or is within its grace period (`--writer-lock-grace`, default `15s`), `streamserver` refuses the claim with `codes.Unavailable` and a resend delay (causing `client.Open` to fail immediately instead of retrying). Once granted, `streamserver` advances the stream's epoch—incrementing the persisted epoch, or seeding from wall-clock nanoseconds (`now.UnixNano()`, falling back to `1`) when no lock file exists—persists `{epoch, holder}` atomically before returning `HelloAck(witness_acked_stream_seq, s3_acked_stream_seq, epoch)`, and broadcasts the stream's condition variable so any live session from an older epoch (including another handle opened in the same process) is immediately superseded.
- **Reconnects & superseded-leader refusal (`NotLeader` / `ErrNotLeader`):** After a handle completes initial reconciliation and enters its ready state (`pkg/wal/client/client.go`), every subsequent reconnect presents its issued non-zero `Hello.epoch`. `streamserver` validates `Hello.epoch` against the stream's persisted epoch before checking the writer lock: any mismatch is terminally refused with `codes.FailedPrecondition` carrying a `wal.v1alpha1.NotLeader` detail (`stream_id`, `writer_epoch`, `accepted_epoch`). Active sessions from an older epoch are likewise terminated with `NotLeader`, and `commitItems` checks `item.epoch < acceptedEpoch` under `Server.mu` so no queued `inFlight` record from a superseded leader can commit after the new leader's `HelloAck`. On receiving `NotLeader`, `pkg/wal/client` transitions the handle to a terminal refused state, stops replication, fails pending and future `Append`, `Wait`, and `Flush` calls with `*NotLeaderError` (matching `ErrNotLeader` via `errors.Is`, and exposed via `Stream.LostLeadership()`), permanently preventing the superseded leader from appending even if the newer leader later closes or expires. On reconnect of a ready handle, a mismatched `HelloAck.epoch` or `witnessHead > localSeq` is also treated as a terminal invariant violation.
- **Clean release vs. crash/disconnect:** Calling `Stream.Close()` half-closes the `Append` RPC (`CloseSend()`, bounded by a `2s` release timeout). Once `streamserver` drains `inFlight` records and observes clean EOF on a session at the current epoch, it clears the holder in memory and persists the cleared holder (preserving `epoch`) immediately so a replacement writer can claim the stream without waiting. Any unclean disconnect (crash, network drop, `Close` timeout, or lost leadership) sets `lastSessionEnd` on disconnect and keeps the holder reserved until both `--writer-lock-grace` (default `15s`) has elapsed and any remaining `inFlight` commits have drained. The current leader may reconnect by presenting its matching `epoch` (without advancing the epoch or waiting on grace checks), while other clients requesting a fresh claim are refused during the grace period. After a `streamserver` restart with `--data-dir` preserved, a loaded holder file gets one grace period counted from server startup.
- **Client-side divergence handling (`ErrRecordDiscarded`):** On initial connect (`HelloAck(witnessHead, s3Seq, epoch)`, before the handle enters its ready state):
  - If `witnessHead > localSeq`, the client advances `localSeq = witnessHead` and does not resend stale local records `<= witnessHead`.
  - If `witnessHead > 0 && localSeq > witnessHead` and the client still retains a local record at `witnessHead`, it tails `streamserver` at `witnessHead` and compares payloads. On mismatch, it truncates the local segment store after `witnessHead` (`TruncateAfter`, persisted before updating memory), trims retained records above `witnessHead`, resets `localSeq = witnessHead`, and fails in-flight and subsequent `Wait` calls for sequences `> witnessHead` with `ErrRecordDiscarded`. If `TruncateAfter` fails, the stream enters `Degraded` (`DegradedError`), rejects operations, and retries truncation in the background (`1s` to `1m`) before re-verifying.

Current gaps and limits (not enforced by the stream layer today):

- **Loss of `--data-dir` discards persisted lock and epoch files:** Writer-lock files (`<data-dir>/writer-locks/<stream_id>`) live only in `streamserver`'s local `--data-dir`, not in object storage. Losing `--data-dir` discards active grace-period reservations (allowing a replacement writer to claim the stream immediately instead of waiting for `--writer-lock-grace`) and resets persisted epochs to `0`. This is mitigated for epoch safety by wall-clock seeding: a fresh claim (`Hello.epoch == 0`) after `--data-dir` loss seeds a new epoch from wall-clock nanoseconds (`now.UnixNano()`) so it does not collide with earlier epochs, and any existing handle reconnecting with its pre-wipe non-zero epoch is refused with `NotLeader` (both against the wiped `0` epoch and against any newly seeded epoch).
- **Divergence check scope:** The client-side check runs on initial connect and inspects only the single record at `witnessHead` when `witnessHead > 0`, `localSeq > witnessHead`, and `witnessHead` is still in `retainedRecords`. It does not surface `ErrRecordDiscarded` when `witnessHead == 0`, when `witnessHead >= localSeq` (stale local records `<= witnessHead` are silently skipped), when `witnessHead` was already GC'd from `retainedRecords`, or when the payloads at `witnessHead` happen to be byte-identical.

### Recovery & Tail Invariants

Callers can rely on the following invariants across restarts:

- **`stream_seq` monotonicity and contiguity:** Valid sequences start at `1` (`0` is rejected with `codes.InvalidArgument`). During group commit (`planBatchLocked`), `streamserver` accepts a record only if `stream_seq == accepted + 1`, drops `<= accepted` as idempotent duplicates, and refuses `> accepted + 1` as a sequence gap (`codes.InvalidArgument`, terminating that session). Committed stream history is therefore strictly increasing and contiguous (`1..N`) unless explicitly trimmed.
- **Provisional global `position` above `last_flushed_position`:** Global `position` is monotonic within a server run and fixed once `position <= last_flushed_position`. Positions `> last_flushed_position` are provisional: preserved across a `streamserver` restart when `--data-dir` survives, but reset to `last_flushed_position` and reassigned on replay if `--data-dir` is lost before flush. Unfiltered `Tail` (`stream_id` unset) clamps `from_position > last_flushed_position + 1` down to `last_flushed_position + 1` and reports the effective start in `resumed_from`.
- **Deduplication expectations:** A healthy `streamserver` deduplicates incoming retries (`stream_seq <= witnessSeq`) before committing, and `StreamStore.Recover` processes object-storage segments before local segments (first occurrence wins). Unfiltered `Tail` consumers **must** deduplicate by `(stream_id, stream_seq)` across reconnects/restarts because position clamping and provisional position reassignment can redeliver records. Per-stream `Tail` (`stream_id` set, or `client.TailStream`) resumes by `from_stream_seq` (strictly yielding `stream_seq > from_stream_seq` in order), which is immune to global position reassignment and avoids duplicates when the caller advances `from_stream_seq`.
- **Immutable flushed segments:** Uploaded streamserver log segments (`streams/wal/segments/<first_pos>-<last_pos>.wal`) and sealed per-stream files (`streams/<uuid>/from<from>-to<to>.wal`) are written once via `PutObject` and never mutated in place. Streamserver log segments are deleted by aggregated segment GC only after every record they contain is covered by uploaded sealed per-stream files. Sealed per-stream files are not deleted automatically; they are removed only via explicit `TrimStreamHistory`, which clamps deletion to `snapshotSeq` (and does nothing if `snapshotSeq == 0`).

---

## Wire & Storage Formats

Streams utilizes zero-overhead, length-prefixed binary records protected by CRC32C (Castagnoli) checksums, leveraging hardware-accelerated CPU instructions on AMD64 (`SSE4.2` / `CRC32`) and ARM64 (`PMULL` / `CRC32`).

All integer fields in record headers are serialized in **big-endian** format (network byte order). Big-endian is standard for network wire formats (e.g. TCP/IP), ensures that natural lexicographical `[]byte` ordering matches numeric ordering, and incurs no measurable CPU overhead as modern AMD64 and ARM64 processors provide single-cycle byte-swapping instructions (`BSWAP` / `REV`).

### 1. Client Record Format (`WALC`)

Stored in client node segment files (`stream-<uuid>-<firstSeq>.wal`):

```
+---------------+-------------------+--------------------+------------------+------------------+-------------------------+
|  Magic (4B)   |  StreamID (16B)   |  StreamSeq (8B)    |   Length (4B)    |   CRC32C (4B)    |     Payload (N bytes)   |
|   "WALC"      |    (UUIDv4)       |      (uint64)      |     (uint32)     |     (uint32)     |                         |
+---------------+-------------------+--------------------+------------------+------------------+-------------------------+
|<--------------------------------- Fixed 36-Byte Header ------------------------------------->|
```

- **Checksum:** Computed over the 36-byte header (with CRC32C field zeroed during calculation) and the payload bytes using Castagnoli CRC32C.
- **Torn Write Protection:** On startup/recovery, `ScanClientSegmentFile` detects trailing partial or corrupted records, creates a backup snapshot (`<file>.<timestamp>.recover`), and truncates the file back to the last clean record boundary.

### 2. Streamserver Log Record Format (`WALL`)

Stored in streamserver log local cache segments and permanent object store segments (`streams/wal/segments/<first>-<last>.wal`):

```
+---------------+--------------------+-------------------+--------------------+------------------+------------------+-------------------------+
|  Magic (4B)   |   Position (8B)    |  StreamID (16B)   |  StreamSeq (8B)    |   Length (4B)    |   CRC32C (4B)    |     Payload (N bytes)   |
|   "WALL"      |      (uint64)      |    (UUIDv4)       |      (uint64)      |     (uint32)     |     (uint32)     |                         |
+---------------+--------------------+-------------------+--------------------+------------------+------------------+-------------------------+
|<------------------------------------------ Fixed 44-Byte Header ------------------------------------------------->|
```

- **Position:** 64-bit monotonically increasing sequence number assigned globally by the buffer service in the streamserver log.

### 3. Permanent Segment Storage & Discovery (`streams/wal/segments/`)

Segments stored in permanent object storage are immutable, self-describing sealed files named by their position ranges:

```
streams/wal/segments/000000000001-000000000500.wal
streams/wal/segments/000000000501-000000001000.wal
```

- **Self-Describing Range:** Segment file keys use fixed-width, 12-digit zero-padded integers (`%012d-%012d.wal`). This guarantees that lexicographical key ordering matches numeric sequence position ordering across all object stores (GCS, S3, filesystem).
- **Manifest-Free Discovery:** The buffer service and tail readers discover existing streamserver log segments and calculate the current durable watermarks (`last_flushed_position` and per-stream `s3_acked_stream_seq`) via object storage prefix listing (`streams/wal/segments/`) and segment record recovery.
- **Skew Prevention & Contention Free:** Eliminating the separate central manifest file (`streams/wal/manifest.json`) avoids dual-write consistency skew (where one file succeeds but the other fails) and removes single-object write contention/bottlenecks in cloud object storage.

### 4. Optional Client-Side Per-Record Encryption (`XChaCha20-Poly1305`)

`pkg/wal/client` supports optional client-side per-record encryption via `WithEncryption(EncryptionConfig)` (for `Open` and `TailStream`/`TailStreamRecords`) and `WithTailEncryption(resolveKey)` (for read-only tailing):

- **Envelope & AAD:** Before writing a record to the local client segment file or sending it to `streamserver`, the client seals the payload with `pkg/crypto/aead.SealRecord` using a random 24-byte nonce (`Version(1B) | Algorithm(1B) | KeyVersion(2B BE) | Nonce(24B) | Ciphertext || Tag(16B)`). Associated data binds the envelope header together with `streamID (16B) || streamSeq (8B BE)`, preventing cross-stream or cross-sequence record swapping as well as payload tampering.
- **Key-free `streamserver`:** `streamserver`, its local segments, aggregated segments, and sealed per-stream files in object storage remain completely key-free—CRC32C checksums and replication operate over the opaque sealed payload bytes.
- **Transparent decryption & rotation:** Local recovery (`Open` / `RecoveredRecords`), divergence comparison, `Stream.Tail`, `TailStream`, and `TailStreamRecords` authenticate and open each record via `resolveKey(keyVersion)`, allowing seamless key-version rotation while decrypting older records.

---

## Permanent Object Storage Archiving (GCS / S3)

Streams integrates with cloud object storage backends through the unified `pkg/objectstore` abstraction (`objectstore.Backend`).

### Supported Storage Backend Schemes

The buffer service (`streamserver`) accepts a `--backend` URL configured via CLI flag or container args:

| Scheme / URL Format | Backend Provider | Description & Parameters |
| :--- | :--- | :--- |
| `gs://<bucket>/<prefix>` or `gcs://<bucket>/<prefix>` | **Google Cloud Storage (GCS)** | Uses Google Cloud SDK (`cloud.google.com/go/storage`). Authenticates automatically via Application Default Credentials (ADC) or Kubernetes Workload Identity. |
| `s3://<bucket>/<prefix>?endpoint=<url>&region=<region>&use_path_style=true` | **Amazon S3 / MinIO** | Uses AWS SDK v2 (`github.com/aws/aws-sdk-go-v2/service/s3`). Supports standard AWS credentials, IRSA/EKS pod identities, and custom endpoints like MinIO (`endpoint=http://minio:9000`). |
| `file:///path/to/dir` | **Local / HostPath Filesystem** | Persists segments directly into a filesystem directory. |
| `memory://` or `memory` | **In-Memory Storage** | Ephemeral storage used for unit testing and local development. |

### Buffer Archiving Configuration

The `streamserver` daemon exposes the following flags to tune archiving and cache behavior:

- `--backend`: Object storage backend URL (e.g. `gs://my-bucket/wal`, `s3://wal-bucket/logs?endpoint=http://minio:9000`, `file:///store`, or `memory://`).
- `--flush-interval`: Maximum duration between automatic segment flushes to permanent storage (default: `60s`).
- `--flush-bytes`: Accumulation byte threshold that triggers an immediate segment flush before the periodic interval (default: `64MB`).

### Archival Lifecycle

1. **Micro-batched Group Commit:** Incoming client records are validated, assigned global monotonic sequence numbers (`position`), and appended to the active streamserver log file (`<data-dir>/segments/log-<first_pos>.wal`) with `fsync`.
2. **Segment Roll & Upload:** When `flushBytes` accumulates or `flushInterval` elapses (or an explicit client `Flush` RPC is received), the active append file is closed at a batch boundary, renamed to `<data-dir>/segments/<first_pos>-<last_pos>.wal`, and its bytes are uploaded directly via `Backend.PutObject` to `streams/wal/segments/<first_pos>-<last_pos>.wal`. No secondary manifest file is written.
3. **Watermark Advancement & Segment GC:** The buffer service advances its flushed position and per-stream `s3Seq` watermarks from the closed file. Closed local segment files remain on disk until all streams they contain are sealed and uploaded as per-stream objects, at which point segment GC deletes both the local file and the object.
4. **Client Notification & GC:** Stream clients receive `Ack(s3Seq)` updates, permitting them to safely garbage-collect local client segment files (`stream-<id>-*.wal`) whose records have been durably committed to permanent object storage.

---

## gRPC Protocol Specification

The gRPC service contract is defined in [`proto/wal.proto`](../proto/wal.proto) (`StreamServer` service, `Append`, `Flush`, and `Tail`).

### Connection Handshake & Replay Semantics

1. When opening the stream, the client sends `Hello(stream_id, epoch, client_id)` (`epoch = 0` for a fresh claim, or its previously issued non-zero `epoch` on reconnect).
2. The server responds with `HelloAck(witness_acked_stream_seq, s3_acked_stream_seq, epoch)`.
3. If the server restarted, `witness_acked_stream_seq` might have reset to the last flushed watermark (`s3_acked_stream_seq`). The client automatically scans its retained records and replays all records where `stream_seq > witness_acked_stream_seq`.
4. Idempotency: The buffer server discards any incoming records with `stream_seq <= witnessSeq` and sends an updated `Ack`.

### Incarnation Safety & Tail Semantics

- **Positions above `last_flushed_position` are provisional:** In the event of a witness crash before flushing to object storage, provisional positions may be reassigned upon restart.
- **Tail clamping:** If a `Tail` request specifies `from_position > last_flushed_position + 1`, the server clamps it to `last_flushed_position + 1` and returns the effective starting position in `resumed_from`.
- **Consumer deduplication:** Consumers tailing the streamserver log must deduplicate records based on `(stream_id, stream_seq)`.
- **Per-Stream Tail & Filtering:** `TailRequest` allows filtering server-side by `stream_id` and resuming from a known sequence number `from_stream_seq` (returning records where `stream_seq > from_stream_seq`). When `stream_id` is set, the buffer filters records across all tiers (object storage segments, local disk segments, and live commits). `from_position` serves as an optional lower-bound position hint. Resuming by `stream_seq` is robust against server restarts and position reassignments because `stream_seq` is assigned by the stream client and immutable.
- **Client Helper:** The client package (`pkg/wal/client`) provides `TailStream(ctx, target, streamID, fromSeq)` returning a Go iterator (`iter.Seq2[uint64, []byte]`) yielding `(stream_seq, payload)` pairs.

---

## Potential Use Cases

### 1. Continuous Backup of SQL Database WALs
- **PostgreSQL / MySQL / SQLite:**
  - Database engines produce write-ahead logs (e.g. Postgres WAL segments, SQLite WAL frame pages, MySQL binary logs) required for crash recovery and point-in-time recovery (PITR).
  - Rather than uploading multi-megabyte completed segment files periodically (which risks losing up to several minutes of transactions in a disaster), database pods can write streaming log records to Streams with `Local` or `Witness` durability.
  - Achieves **near-zero Recovery Point Objective (RPO)** with minimal impact on database transaction commit latency.

### 2. Underpinning for FUSE-based ObjectFS
- **Distributed Multi-Writer Coordination:**
  - ObjectFS nodes require a low-latency append-only log to record filesystem mutations (file writes, directory creations, renames, unlinks) before aggregating them into immutable read-only layers (like EROFS or CAS blobs).
  - Streams provides the durable write-through channel and ordering foundation for cross-node cache invalidation and metadata synchronization.

### 3. Lightweight Change Data Capture (CDC) & Event Ingestion
- Ingests event streams, audit logs, and operational telemetry from microservices running across the cluster directly into object storage.
- Avoids the resource and operational overhead of provisioning and managing dedicated Kafka, Pulsar, or ZooKeeper clusters for in-cluster streaming.

### 4. Distributed State Machine Replication
- Serves as the streamserver log for distributed controllers, leader election state synchronization, and reproducible workflow execution logs.

### 5. Structured Data Streams (SQL / OLTP / OLAP)
- A typed payload format (varint type id + proto body, with table schemas defined in-band) turns a stream into a logical row-change log, with SQLite and Parquet snapshots as derived projections. See [`docs/structured-data-streams.md`](structured-data-streams.md).

---

## How We Scale in the Future (Sharding Streamservers)

**We do not need this today.** A single stream server (`streamserver`) meets current throughput needs; this note records our future scaling direction if a single stream server ever becomes a throughput bottleneck.

### Partitioning `stream_id` Across Streamservers by Epoch

To scale write throughput horizontally across multiple stream servers, we can partition the `stream_id` space into shards (for example, hashing `stream_id` into a fixed shard range) and assign each stream server a contiguous shard range `[ss, se]` for a given sharding **epoch**:

- **Self-describing object names:** Each stream server writes its own streamserver log segments to GCS/S3 with the epoch and shard range encoded directly into the segment filename—for example, `e12ss32se63` for epoch `12`, shard start `32`, shard end `63` (alongside the segment's position range).
- **Scoped global positions & contiguous per-stream history:** Global streamserver log `position` values only need to be sequential within a single `(epoch, shard_range)`. When splitting or merging shard ranges into a new epoch, the previous epoch's stream server flushes its buffered records and steps down before the new epoch accepts appends for those shards, so per-stream `stream_seq` remains contiguous across epoch transitions.
- **Simple shard recovery:** Readers recovering shard `k` simply walk epochs in order and skip any streamserver log file whose `[ss, se]` range does not contain `k`, without requiring a central shard-history manifest.

### Next Scaling Limit

In this design, **a single stream (`stream_id`) cannot span two stream servers simultaneously**, so the throughput of any individual stream remains bounded by a single stream server. This does not appear to be a problem in practice—in ObjectFS each volume is its own stream, so cluster throughput scales with the number of volumes—but it is the explicit scaling boundary of this approach.

---

## Roadmap & TODO List

- [ ] **Package & Name Refactoring:** Rename `wal` package, proto services, CLI binaries, Docker images, and Kubernetes manifests to `streams` (e.g. `streams-buffer`, `streams-client`, `proto/streams.proto`).
- [x] **Eliminate Manifest File:** Remove central `streams/wal/manifest.json` from object storage to avoid atomic single-object contention, race conditions, dual-write skew, and consistency bottlenecks; use self-describing segment files and object prefix listing instead.
- [ ] **Opaque Stream Offsets (Hide Global Monotonic Positions):** Hide global streamserver log monotonic positions from individual stream clients. Clients should only reason about their own `stream_id` and `stream_seq`. Expose global positions only as opaque resumption tokens/cookies for consumers.
- [ ] **Stress & Chaos Testing:**
  - High-concurrency randomized multi-client benchmark tests to stress group commits and tail subscribers.
  - Chaos testing with simulated network partitions, abrupt client/server pod terminations (`SIGKILL`), and disk full conditions.
  - Property-based fuzzing for record serialization, segment parsing, and torn file recovery.
- [ ] **Security & Transport Encryption:**
  - Support TLS and mutual TLS (mTLS) authentication for gRPC endpoints.
  - Coherent security model with Kubernetes ServiceAccount token authentication or SPIFFE/SPIRE workload identities.
  - Optional client-side payload encryption (e.g. AES-GCM / ChaCha20-Poly1305) ensuring zero-knowledge storage in untrusted object buckets.
- [ ] **Multi-Tenant Stream Isolation & Quotas:**
  - Namespace and stream-level authorization policies.
  - Rate limiting, bandwidth quotas, and storage tiering per stream.
- [ ] **High-Availability (HA) Witness Buffering:**
  - 2-replica Primary-Backup witness replication with object-store epoch fencing to avoid buffer downtime during node upgrades and crashes; see [`docs/design/stream-replication.md`](design/stream-replication.md).
- [ ] **Compaction & Retention Lifecycle:**
  - Automated segment compaction and retention policies (TTL or max-bytes) for archived stream segments in object storage.
