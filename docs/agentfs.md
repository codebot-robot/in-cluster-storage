# AgentFS

> **Project:** agentfs  
> **Status:** Planned (not yet built)

AgentFS extends [ObjectFS](objectfs.md) with features for agentic applications. Nothing in `agentfs` is built yet; every feature described in this document is **planned**.

An earlier CSI driver in this repository was also called AgentFS and became `objectfs`'s `exclusive-local` mode; older documents under `docs/experiments/` and `docs/research/` that mention AgentFS refer to that earlier driver.

---

## Position in the Stack

```
agentfs                   (.agentfs/ inside mounted volumes — planned)
  └── objectfs            (POSIX file system and CSI driver)
        └── structured-data-streams  (object store, shared log, stream, structured data stream)
```

`agentfs` does not replace the POSIX file system interface provided by `objectfs`. Instead, it adds an in-volume control and inspection surface on top of an `objectfs` volume.

---

## Planned Features

Inside a mounted volume, `agentfs` reserves one directory at the volume root: `.agentfs/`. Workloads use ordinary POSIX file system calls for volume data and reach `agentfs` features only through `.agentfs/`.

### 1. In-Volume gRPC Socket (Planned)

A gRPC interface exposed on a Unix domain socket inside `.agentfs/`. It answers questions that a POSIX file system call cannot express—for example, the history of a file (earlier revisions, metadata changes, and timestamps). Because the socket is inside the mounted volume, a process with access to the mount can call it without network access to `objectfs-controller` or controller credentials.

### 2. Snapshot Directories at `.agentfs/snapshots/...` (Planned)

A directory tree under `.agentfs/snapshots/...` where the volume's snapshots can be reached as directories using ordinary file system calls (`open`, `read`, `readdir`, `stat`).

---

## What Already Exists Underneath

`agentfs` will build on existing mechanisms in `structured-data-streams` and `objectfs`:

- **Metadata stream (source for file history):** In `objectfs`, the controller acts as an **application** on `structured-data-streams` ([`docs/streams.md`](streams.md)). Each volume has a **structured data stream** carried by a **stream**—written by the controller's **stream client** to the **stream server** (`wal-buffer`), multiplexed into the **shared log**, and flushed to the **object store** (S3 or GCS). That metadata stream already records every change to the volume, which is what file history will be read from.
- **Volume snapshots:** Volume snapshots exist today only through the controller's `CreateSnapshot`, `ListSnapshots`, `RestoreSnapshot`, and `DeleteSnapshot` calls (`proto/objectfs.proto`) and `objectfsctl snapshots`.
- **Not yet built:** There is no Unix domain socket inside a mounted volume, no `.agentfs/` directory, no `.agentfs/snapshots/...` view, and no file history call today.

---

## Open Questions

The following design details are still open and have not been decided:

- **Socket file name:** The name of the Unix domain socket file inside `.agentfs/`.
- **gRPC service definition:** The protobuf package, service, RPC methods, and semantics (including how file history handles renames, unlinks, and trimmed streams, and what authorization applies to callers on the socket).
- **Snapshot directory layout:** The directory and naming layout below `.agentfs/snapshots/`, including read-only semantics and how snapshots are exposed across `fuse` and `exclusive-local` mount modes.
- **Reserved directory handling:** How `.agentfs/` behaves if a workload tries to create, rename, or remove `.agentfs` at the volume root in either mount mode.
