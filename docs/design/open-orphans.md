# Design Note: Open Orphans Without Per-Open RPCs

> **Project:** objectfs
> **Status:** Implemented (#174, via #1798, #1801, #1803)

## 1. What an Open Orphan Is (POSIX Semantics)

In POSIX, a file's directory entries (names) are decoupled from the file's inode and data:

- `unlink(2)` removes a directory entry and decrements the target inode's link count (`nlink`).
- `rename(2)` over an existing file atomically replaces the destination directory entry and decrements the overwritten target's `nlink`.

When `nlink` reaches `0` while one or more processes still hold an open file descriptor or `mmap(2)` mapping to the file, the file becomes an **open orphan**:

- Its directory entry is gone immediately—`open(2)` and `stat(2)` on the old path return `ENOENT`, `readdir(3)` omits it, and a new file can be created at the same path right away.
- The inode, its attributes, extended attributes, and data blocks remain alive. Existing descriptors continue to `read(2)`, `write(2)`, `fstat(2)`, and `fsync(2)` normally.
- Space and metadata are reclaimed only after the last open file descriptor and memory mapping close (when the kernel delivers FUSE `Release`).

## 2. Why Open Orphans Are Worth the Complexity

Many real-world POSIX applications rely on open-orphan semantics for crash safety and lock-free atomic updates, and break loudly when a filesystem deletes an inode immediately at `unlink`/`rename`:

- **Crash-safe anonymous temporary files:** `tmpfile(3)`, Python's `tempfile.TemporaryFile`, and SQLite temporary/sort files create a file and immediately `unlink(2)` it while keeping the descriptor open. The file has no visible name in the directory and is guaranteed to be reclaimed by the OS even if the process crashes or receives `SIGKILL`.
- **Atomic replacement while readers are active:** The standard POSIX update pattern writes a new file to a temporary path, `fsync`s it, and calls `rename(tmp, target)` while other processes still have the old `target` open. Package managers (`dpkg`, `rpm`, `pip`), compilers and linkers overwriting binaries, LSM/TSDB compaction (RocksDB, LevelDB, Prometheus), `logrotate`, and running executables or `mmap`'d shared libraries (`.so`) all depend on readers finishing against the old inode without hitting `ENOENT`/`ESTALE`, torn reads, or `SIGBUS`.
- **Why NFS's "silly rename" is not enough:** Stateless NFS clients (notably NFSv3) emulate open orphans by renaming an unlinked-while-open file to a hidden `.nfsXXXX` entry in the same directory and removing it on final close. That workaround leaks into the namespace: `rmdir(2)` on the parent directory fails with `EBUSY`/`ENOTEMPTY` while any descriptor remains open, directory scans observe `.nfsXXXX` pollution, and a crashed client leaves orphaned `.nfsXXXX` files behind permanently.

## 3. How ObjectFS Implements Open Orphans Without Per-Open RPCs (#174)

### Previous Design (Per-Open Controller Handles)

Originally, `pkg/objectfs/fuse` issued an `Open` RPC on every `open(2)` and a `Release` RPC on every `close(2)` (and `CreateFile` allocated a server-side handle). The controller tracked open handles in memory (`handles` and `openInodes`), kept an unlinked inode alive whenever `openInodes[ino] > 0`, and deleted it on the final `Release`. On volume load, reclaiming orphans leaked by crashed clients required scanning the entire `Inode` table (`O(inodes)`).

Paying two synchronous controller RPCs on every `open(2)`/`close(2)` penalized metadata-heavy workloads (builds, `git`, package installs, small-file reads) purely to support the rare case where an open file is unlinked before it closes.

### Current Client-Tracked Design (#1798, #1801, #1803)

On standard volumes (`consistency: standard`, the default), open handles are tracked locally in the FUSE daemon so the common path issues **zero** `Open` or `Release` RPCs, while preserving POSIX open orphans across unlinks, renames, retries, and controller restarts:

1. **Local open handle tracking (`pkg/objectfs/fuse/fs.go`, #1801):**
   - `ObjectFS` maintains `localHandles` (`fh -> ino`), `openInodes` (`ino -> refcount`), and `localOrphans` (`set[ino]`) under `handlesMu`.
   - `Create` sends `CreateFileRequest{NoHandle: true}` and allocates a local handle (`allocateLocalHandle`).
   - `Open` allocates a local handle, sets `FOPEN_KEEP_CACHE`, and returns immediately with zero controller RPCs (triggering `DiskBlobCache` prefetch when configured).
   - `Release` decrements `openInodes[ino]` via `releaseLocalHandle`; for normal non-orphan files, it returns with zero controller RPCs.

2. **`keep_orphan` on `Unlink`/`Rename` + idempotent `Release(ino, 0)` (#1801):**
   - Before sending `Unlink` or `Rename`, `ObjectFS` resolves the locally tracked dentry (`lookupTrackedDentry`) and checks `hasLocalOpenHandles`. If the unlinked file (or overwritten rename target, when target != source) is open locally, it sets `keep_orphan: true` on `UnlinkRequest` / `RenameRequest`.
   - In `pkg/objectfs/controller/volume.go`, when a regular file's `nlink` drops to `0` and `request.GetKeepOrphan() || v.hasOpenHandlesLocked(ino)` is true, the controller retains the `Inode` (`nlink == 0`), `FileChunk`, and `XAttr` rows and atomically inserts an `Orphan` row in the same SDS transaction instead of deleting them.
   - After the RPC succeeds, FUSE calls `markLocalOrphan(ino)`. If the last local handle already closed while `Unlink`/`Rename` was in flight, `markLocalOrphan` returns `true` and FUSE immediately issues a handleless `Release(ino, 0)` so the orphan is not leaked.
   - Otherwise, when the final local handle later closes in `Release`, `releaseLocalHandle` clears `localOrphans[ino]` and FUSE sends `Release(ino, 0)` (retried on transient errors via `grpcutil.Retry`).
   - On the controller, `Release(ino, 0)` verifies no server-side `openInodes` remain for `ino`, then atomically deletes `Inode`, `FileChunk`, `XAttr`, and `Orphan` rows (and drops unstable local-pack overlay entries). If the inode is already gone (`ENOENT`), `Release` succeeds idempotently.

3. **Dedicated `Orphan` SDS table (`proto/objectfs.proto`, #1798):**
   - `message Orphan { optional uint64 ino = 1; }` (primary key `ino`) is registered in the volume SDS stream alongside `Inode`, `DirEntry`, `FileChunk`, and `XAttr`.
   - `Orphan` rows are inserted atomically in `Unlink`/`Rename` and deleted atomically in `Release` or startup cleanup.
   - Volume startup (`cleanOrphanInodesLocked`) scans only the `Orphan` table instead of scanning every `Inode` row—making startup orphan discovery `O(orphans)` rather than `O(inodes)`.

4. **Startup grace period + `WatchVolume` re-registration (#1803):**
   - Because client-tracked handles live in node-daemon memory, immediately sweeping `Orphan` rows when a controller restarts would delete files that surviving FUSE clients still have open.
   - On volume open, if `Orphan` rows exist and `orphanCleanupGracePeriod > 0` (`DefaultOrphanCleanupGracePeriod = 30s`, configurable via `WithOrphanCleanupGracePeriod`; `0` sweeps synchronously), the controller snapshots the startup candidate inodes and schedules a delayed sweep (`scheduleOrphanCleanupLocked`, cancelled and joined on `Volume.Close` and `RestoreSnapshot`).
   - Whenever `StartWatcher` establishes or reconnects a `WatchVolume` stream, it attaches all currently open unlinked orphan IDs from `localOrphans` in `WatchVolumeRequest.open_orphan_inodes` (`collectOpenOrphanInodes`).
   - The controller registers those IDs in `registeredOrphans` via `Volume.RegisterOrphans` for the lifetime of the watch stream (`pkg/objectfs/controller/service.go`).
   - When the grace period expires, `cleanOrphanInodesTxLocked` skips any candidate protected by `isOrphanProtectedLocked` (`openInodes[ino] > 0 || registeredOrphans[ino] > 0`) and atomically deletes the remaining unprotected orphans—preserving live open orphans across controller restarts while still reclaiming orphans abandoned by crashed or unmounted clients.

```
Standard-volume open orphan lifecycle:
  Create(no_handle=true) / Open   ──► localHandles / openInodes only (0 Open RPCs)
  Unlink / Rename (locally open)  ──► RPC with keep_orphan=true ──► controller inserts Orphan row
                                  ──► FUSE records localOrphans[ino]
  Controller restart (if any)     ──► volume loads Orphan rows, starts 30s grace timer
                                  ──► WatchVolume reconnect sends open_orphan_inodes ──► protected
  Final local close (Release)     ──► Release(ino, 0) (retried) ──► deletes Inode/Chunks/XAttrs/Orphan
```

## 4. Known Trade-Offs and Limitations

| Mode | `Open` / `Release` RPCs (common path) | Same-node open orphans | Cross-node unlink/rename while open | Survives controller restart |
| :--- | :--- | :--- | :--- | :--- |
| `consistency: standard` *(default)* | 0 RPCs (orphan close sends `Release(ino, 0)`) | Preserved (`keep_orphan`) | Deleted immediately (`ENOENT` on controller I/O) | Yes, if watcher reconnects within grace period (30 s) |
| `consistency: close-to-open` | 1 `Open` + 1 `Release(ino, fh)` | Preserved (server `openInodes`) | Preserved (server `openInodes`) | No (server handles live only in controller memory) |
| `mode: exclusive-local` | 0 RPCs (local OverlayFS) | Preserved (Linux kernel) | N/A (single-node exclusive) | Yes (local kernel state) |

- **Cross-node unlink/rename-while-open on standard volumes:** On `consistency: standard` volumes, Node B does not know which inodes Node A holds open locally. If Node B calls `Unlink(F)` or `Rename(tmp, F)` while Node A has `F` open, Node B sends `keep_orphan: false` and the controller sees no server-side open handles (`hasOpenHandlesLocked(ino) == false`), so it deletes `F`'s inode immediately. Subsequent controller RPCs (`ReadFile`, `WriteFile`, `GetAttr`, `Fsync`) on Node A's open descriptor fail with `ENOENT` (bytes already cached in Node A's kernel page cache or `NodeCache` may still be served locally until evicted or flushed).
  - **Why this trade-off was chosen:** Avoiding two synchronous controller RPCs on every `open(2)`/`close(2)` eliminates substantial latency and controller load on the common path. The vast majority of open-orphan workloads (`tmpfile`, SQLite temp files, compilers, package managers, compaction, `logrotate`) open and unlink/replace files on the same node, where client-tracked `keep_orphan` matches local POSIX behavior with zero steady-state RPC overhead.
- **`CLOSE_TO_OPEN` volumes (`consistency: close-to-open`):** Close-to-open already requires an `Open` RPC on every `open(2)` (and `CreateFile` with `no_handle: false`) so readers receive fresh `EntryAttr` and `stream_position` for cache invalidation, paired with `Release(ino, fh)` on close. Because the controller maintains server-side `openInodes` for these volumes, `hasOpenHandlesLocked(ino)` automatically preserves cross-node unlink/rename-while-open—at the cost of per-open/close RPCs. However, because `CLOSE_TO_OPEN` relies on controller-memory handles rather than client `localOrphans`, open orphans held only via `CLOSE_TO_OPEN` handles are not re-registered via `open_orphan_inodes` across a controller restart.
- **Controller restart grace-period & post-reconnect crash bounds:** If a surviving standard-volume client stays disconnected longer than `DefaultOrphanCleanupGracePeriod` (30 s) across a controller restart, its open orphan can be swept before `WatchVolume` reconnects. Conversely, if a client re-registers an orphan after a controller restart and then crashes without sending `Release`, `unregisterOrphans` clears the registration on watch disconnect and the orphan is reclaimed on the next controller restart (since startup cleanup runs once per volume load).
- **Exclusive-local volumes (`mode: exclusive-local`):** Single-node OverlayFS mounts handle open orphans natively in the local Linux kernel with no controller RPCs or orphan rows.
