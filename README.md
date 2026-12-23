# in-cluster-storage

This repository contains three projects stacked on each other:

```
agentfs                   (.agentfs/ inside mounted volumes — planned)
  └── objectfs            (file system and CSI driver — implemented, alpha)
        └── structured-data-streams  (streamserver log, streams, change log, snapshots — implemented, alpha)
```

Each project builds on the one below it. Existing package and binary names (`pkg/wal`, `cmd/streamserver`, `pkg/sds`, `pkg/objectfs`, `cmd/objectfs-*`) are unchanged.

## Projects

### 1. structured-data-streams

**Status:** Implemented (alpha; wire format v0 draft).

A library and format for writing streams to an **object store** (S3 or GCS) and building typed state on top of them. It covers the first four layers in [`docs/streams.md`](docs/streams.md): the **object store**, the **streamserver log** (`pkg/wal/streamserver`), the **stream** (the **stream client** in `pkg/wal/client` and the **stream server** in `cmd/streamserver`), and the **structured data stream** (record typing, the logical change log, and snapshots in `pkg/sds`, with CLI tooling in `cmd/sds`).

- [`docs/streams.md`](docs/streams.md) — streamserver log, stream client/server, durability levels, and wire format
- [`docs/structured-data-streams.md`](docs/structured-data-streams.md) — structured data stream design and projections
- [`docs/sds-spec.md`](docs/sds-spec.md) — wire format specification
- [`docs/sds-snapshot-format.md`](docs/sds-snapshot-format.md) — table snapshot format specification
- [`docs/per-stream-files.md`](docs/per-stream-files.md) — periodic per-stream WAL files derived from the streamserver log
- [`site/`](site/) — website source for `structured-data-streams.com`

### 2. objectfs

**Status:** Implemented (alpha).

A POSIX-like file system and Kubernetes CSI driver built as an **application** on `structured-data-streams`. It stores each volume's metadata as a structured data stream with periodic snapshots and stores file contents in a content-addressable blob store (`pkg/objectfs/blob`), implemented across `objectfs-controller`, `objectfs-node-daemon`, `objectfs-fuse-holder`, and `objectfsctl` with two mount modes (`fuse` and `exclusive-local`).

- [`docs/objectfs.md`](docs/objectfs.md) — architecture, mount modes, durability, and protocol
- [`docs/install.md`](docs/install.md) — Kubernetes deployment with GCS or S3
- [`docs/runbooks/upgrading.md`](docs/runbooks/upgrading.md) — rolling upgrade order and verification
- [`docs/runbooks/disaster-recovery.md`](docs/runbooks/disaster-recovery.md) — cold-bucket recovery and KEK rotation
- [`docs/runbooks/observability.md`](docs/runbooks/observability.md) — OTLP collector config, dashboards, and alerts
- [`docs/design/close-to-open.md`](docs/design/close-to-open.md) — close-to-open consistency design note
- [`docs/torture-test.md`](docs/torture-test.md) — multi-node chaos and concurrency test
- [`llms.txt`](llms.txt) — concise index for users and operators deploying and running ObjectFS

### 3. agentfs

**Status:** Planned (not yet built).

Extends `objectfs` with features for agentic applications by reserving `.agentfs/` at the root of a mounted volume: a gRPC interface on a Unix domain socket in `.agentfs/` (for questions a file system call cannot ask, such as the history of a file) and `.agentfs/snapshots/...` where volume snapshots can be reached as directories.

- [`docs/agentfs.md`](docs/agentfs.md) — planned design, existing primitives underneath, and open questions

### Shared documentation

- [`docs/glossary.md`](docs/glossary.md) — canonical terminology across streams, SDS, and ObjectFS (including leadership and durability terms)

---

## ObjectFS

ObjectFS is an in-cluster, container-native distributed filesystem and Container Storage Interface (CSI) driver designed for Kubernetes. Engineered to bridge cloud object storage (Google Cloud Storage, Amazon S3) with low-latency local execution, ObjectFS provides POSIX filesystem semantics backed by structured data streams and content-addressable blob storage.

---

### Architecture

ObjectFS separates metadata management from object payload storage, composed of the following core components:

1. **ObjectFS Controller (`objectfs-controller`)**
   - Managed as a stateful service within the cluster (e.g., as a `StatefulSet`).
   - Maintains authoritative volume metadata, directory hierarchies, and inode attributes.
   - Coordinates with the write-ahead log (WAL) and Structured Data Streams (SDS) for deterministic crash recovery and linearizable mutation sequencing.
   - Persists point-in-time index snapshots and manages content-addressable blob manifests.

2. **ObjectFS Node Daemon (`objectfs-node-daemon`)**
   - Deployed as a `DaemonSet` on every node in the Kubernetes cluster.
   - Implements the CSI node plugin interfaces (`NodePublishVolume`, `NodeUnpublishVolume`).
   - Serves standard FUSE mounts via a high-performance user-space client (`go-fuse`) with local node caching and push-based cache invalidation.
   - Manages kernel-native `exclusive-local` OverlayFS mounts with eager materialisation and automated checkpointing.

3. **Streamserver (`streamserver`)**
   - Central append-only streaming buffer providing sub-millisecond durable logging for metadata mutations before they are batched to cloud object storage.

---

### Mount Modes

ObjectFS offers two distinct mount modes depending on workload access patterns:

#### 1. Standard FUSE Mode
- Ideal for shared, multi-reader, or distributed workloads.
- Near-instant volume readiness without upfront data synchronization.
- Read and write requests are handled on-demand via the node FUSE daemon, backed by intelligent in-memory and disk caching with write-through fsync semantics.

#### 2. Exclusive-Local Mode (`mode: exclusive-local`)
- Designed for high-throughput single-writer workloads (e.g., machine learning training, compilation, local databases) requiring native disk I/O performance.
- Dynamically provisions via the `objectfs-exclusive-local` `StorageClass` with `ReadWriteOncePod` access mode.
- Eagerly materialises volume files to node-local storage and mounts them using kernel-native **OverlayFS**.
- The pod runs at raw local filesystem speed without FUSE indirection.
- Upper-layer mutations are cleanly checkpointed back to the controller:
  - Automatically upon pod termination (`NodeUnpublishVolume`).
  - At configurable periodic intervals (`interval` attribute).
  - On-demand via explicit `objectfsctl checkpoint` RPC triggers.

---

### Deployment

Deploy the ObjectFS components to your Kubernetes cluster:

```bash
# 1. Deploy the WAL buffer service
kubectl apply -f k8s/wal.yaml

# 2. Deploy ObjectFS controller, node daemon, and storage classes
kubectl apply -f k8s/objectfs.yaml
```

#### Example Pod Usage (CSI Ephemeral Volume)

```yaml
apiVersion: v1
kind: Pod
metadata:
  name: objectfs-example-pod
spec:
  containers:
    - name: app
      image: alpine
      command: ["/bin/sh", "-c", "echo 'hello from objectfs' > /data/message.txt && sleep 3600"]
      volumeMounts:
        - name: data
          mountPath: /data
  volumes:
    - name: data
      csi:
        driver: objectfs.labs.gke.io
        volumeAttributes:
          volumeID: my-shared-volume
```

For persistent volume claim (PVC) workflows and detailed configuration options, see the [ObjectFS Documentation](docs/objectfs.md) and [Installation Guide](docs/install.md).

---

### Testing & Verification

The repository contains comprehensive unit, integration, chaos, and end-to-end test suites.

#### Running Unit Tests
Execute standard Go unit tests across all packages:
```bash
GOTOOLCHAIN=auto go test -v ./...
```

#### Running E2E Presubmit Groups
The end-to-end test suite runs against local `kind` clusters and is divided into focused presubmit groups (which can also be run directly with `OBJECTFS_E2E_GROUP=<key> RUN_E2E=1 go test ./tests/e2e/`):
```bash
# Core single-node ObjectFS and WAL tests (default when OBJECTFS_E2E_GROUP is unset)
GOTOOLCHAIN=auto ./dev/ci/presubmits/ap-e2e

# Multi-node failover and cross-node visibility tests
GOTOOLCHAIN=auto ./dev/ci/presubmits/ap-e2e-multinode

# Fault injection, crash mid-write, outage, and WAL restart tests
GOTOOLCHAIN=auto ./dev/ci/presubmits/ap-e2e-chaos

# Exclusive-local checkpoint, unmount durability, interval, and daemon kill tests
GOTOOLCHAIN=auto ./dev/ci/presubmits/ap-e2e-exclusive
```

#### Race Detection
Run unit and integration tests with the Go race detector enabled:
```bash
GOTOOLCHAIN=auto ./dev/ci/presubmits/ap-test-race
```

---

## Contributing

This project is licensed under the [Apache 2.0 License](LICENSE).

We welcome contributions! Please see [docs/contributing.md](docs/contributing.md) for more information.

We follow [Google's Open Source Community Guidelines](https://opensource.google.com/conduct/).

## Disclaimer

This is not an officially supported Google product.

This project is not eligible for the Google Open Source Software Vulnerability Rewards Program.
