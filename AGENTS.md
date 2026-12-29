# Developer & Agent Guidelines

This document describes how to set up your environment and run the full end-to-end (E2E) test suite (`dev/ci/presubmits/ap-e2e`) locally or within autonomous agent containers before submitting code changes (sections 1–3), how to handle errors (section 4), how to write commit messages and PR descriptions (section 5), the Go API rules we hold code to (section 6), PR scope (section 7), naming (section 8), logging (section 9), testing (section 10), telemetry (section 11), and core storage invariants (section 12).

---

## Prerequisites

To run the E2E tests, the following tools must be available in your execution environment:

1. **Go Toolchain** (Go 1.27.5 or later, or run with `GOTOOLCHAIN=auto`)
2. **Docker Client CLI** (pointing to a running Docker daemon via `DOCKER_HOST` if containerized)
3. **kind** (Kubernetes in Docker)
4. **kubectl** (Kubernetes command-line tool)

---

## 1. Setting Up the Environment (Inside Agent Containers)

If you are running within a headless agent pod or similar isolated CI environment, you can dynamically download and prepare the missing client binaries using these commands:

```bash
# 1. Download and install kubectl
curl -Lo /usr/local/bin/kubectl "https://dl.k8s.io/release/v1.30.0/bin/linux/amd64/kubectl"
chmod +x /usr/local/bin/kubectl

# 2. Download and install kind
curl -Lo /usr/local/bin/kind "https://kind.sigs.k8s.io/dl/v0.23.0/kind-linux-amd64"
chmod +x /usr/local/bin/kind

# 3. Extract and install the Docker client CLI
curl -fsSL https://download.docker.com/linux/static/stable/x86_64/docker-26.1.3.tgz -o /tmp/docker.tgz
tar -C /usr/local/bin -xzvf /tmp/docker.tgz docker/docker --strip-components=1
rm /tmp/docker.tgz
```

Ensure your `DOCKER_HOST` environment variable is exported and points to the running dockerd socket.

---

## 2. Running the E2E Tests

Once the prerequisites are satisfied, you can execute the E2E test suite locally using the repository's presubmit wrapper scripts:

```bash
# Force the Go toolchain to auto-resolve matching versions and execute the E2E runner
GOTOOLCHAIN=auto ./dev/ci/presubmits/ap-e2e
```

The E2E suite will:
1. Spin up shared local `kind` Kubernetes clusters (`objectfs-shared-single` for single-node core tests, `objectfs-shared-multinode` for 2-worker multi-node and chaos tests).
2. Compile and build the `objectfs-controller:e2e`, `objectfs-node-daemon:e2e`, and `streamserver:e2e` Docker images once per test process.
3. Load the built images directly into the `kind` cluster nodes.
4. Deploy the ObjectFS controller StatefulSet, node daemon DaemonSet, WAL buffer, and FakeS3 object storage (`k8s/wal.yaml` and `k8s/objectfs.yaml`).
5. Create and run test pods in isolated namespaces verifying standard FUSE operations, StatefulSet volumes, cross-node migration, failover, crash recovery, and exclusive-local OverlayFS checkpoints.
6. Automatically clean up and teardown the clusters upon exit via `TestMain`.

Set `OBJECTFS_E2E_KEEP_CLUSTERS=1` to keep the shared clusters running after test completion when iterating locally. Stale clusters from previously aborted runs are automatically cleaned up at the start of a new run.

### E2E Presubmit Groups

The E2E suite is split into named presubmit jobs with per-group timeouts, attribution, and cluster shapes:
- `ap-e2e` (`dev/ci/presubmits/ap-e2e`): core single-node ObjectFS and WAL tests (`TestObjectFSE2E`, `TestObjectFSStatefulSetE2E`, `TestObjectFSPersistentE2E`, `TestWALE2E`, `TestWALS3E2E`).
- `ap-e2e-multinode` (`dev/ci/presubmits/ap-e2e-multinode`): two-worker cluster failover and visibility tests (`TestObjectFSMultiNodeFailoverE2E`, `TestObjectFSCrossNodeVisibilityE2E`).
- `ap-e2e-chaos` (`dev/ci/presubmits/ap-e2e-chaos`): two-worker chaos and fault-injection tests (`TestObjectFSControllerCrashMidWriteE2E`, `TestObjectFSControllerOutageE2E`, `TestObjectFSWalBufferRestartE2E`, `TestObjectFSWalBufferInFlightFsyncAcrossKillE2E`).
- `ap-e2e-exclusive` (`dev/ci/presubmits/ap-e2e-exclusive`): two-worker exclusive-local OverlayFS checkpoint and recovery tests (`TestObjectFSExclusiveLocalE2E`, `TestObjectFSExclusiveLocalKillE2E`, `TestObjectFSExclusiveLocalIntervalE2E`, `TestObjectFSExclusiveLocalDaemonKillE2E`).
- `ap-torture` (`dev/ci/periodics/ap-torture`): nightly periodic torture test (`TestObjectFSTortureE2E`).

You can run core with `./dev/ci/presubmits/ap-e2e`, a specific group with `./dev/ci/presubmits/ap-e2e-<key>`, or by hand with `OBJECTFS_E2E_GROUP=<key> RUN_E2E=1 go test ./tests/e2e/`:
```bash
# Core group (default when OBJECTFS_E2E_GROUP is unset)
GOTOOLCHAIN=auto ./dev/ci/presubmits/ap-e2e

# Multi-node failover and visibility tests
GOTOOLCHAIN=auto ./dev/ci/presubmits/ap-e2e-multinode

# Chaos and fault-injection tests
GOTOOLCHAIN=auto ./dev/ci/presubmits/ap-e2e-chaos

# Exclusive-local checkpoint tests
GOTOOLCHAIN=auto ./dev/ci/presubmits/ap-e2e-exclusive

# Or by hand directly with go test
OBJECTFS_E2E_GROUP=exclusive RUN_E2E=1 go test ./tests/e2e/
```

E2E test scripts format output via `gotestsum`, pinned via Go's `tool` directive in `tools/` and run by hand with `go -C tools tool gotestsum ...`.

### Race Detection Gate (`ap-test-race`)

`dev/ci/presubmits/ap-test-race` is the race gate that runs unit and integration tests with the Go race detector enabled (`-race -count=1 -short`). Packages are added to it as they become race-clean (currently `pkg/crypto/...`, `pkg/healthz/...`, `pkg/lifecycle/...`, `pkg/spiffe/...`, `pkg/sds/...`, `pkg/wal/...`, `pkg/objectfs/fuse/...`, `pkg/objectfs/blob/...`, `pkg/objectfs/controller/...`, and `cmd/...`). Always run `ap-test-race` locally (e.g., `GOTOOLCHAIN=auto ./dev/ci/presubmits/ap-test-race`) before pushing changes to those packages.

### Repository-Local Linters (`ap-lint-local`)

`dev/ci/presubmits/ap-lint-local` runs repository-local Go analyzers built from `dev/linters/` against every Go module in the repository for Linux (a temporary presubmit until `ap lint` discovers `dev/linters/` itself). `dev/linters/` is its own Go module so `golang.org/x/tools` stays out of the root module; each analyzer lives in `dev/linters/<name>/` exporting `var Analyzer *analysis.Analyzer` with `analysistest` fixtures in `testdata/`, and `dev/linters/main.go` registers them with `unitchecker.Main`. Run it via `./dev/ci/presubmits/ap-lint-local`, or by hand with `go -C dev/linters build -o /tmp/linters . && GOOS=linux go vet -vettool=/tmp/linters ./...`.

---

## 3. Troubleshooting & Diagnostics

- **Docker Communication Errors**: Run `docker ps` to verify that the Docker CLI can communicate successfully with the daemon.
- **YAML Manifest Errors**: Ensure that modifications to the CSI driver arguments in `k8s/objectfs.yaml` or `k8s/wal.yaml` are clean, properly indented, and have correctly matched quotes.
- **Inspecting Logs**: If a test pod hangs, inspect node driver logs via `kubectl logs daemonset/objectfs-node-daemon -n default -c objectfs-node-daemon` or controller logs via `kubectl logs statefulset/objectfs-controller -n default -c objectfs-controller`.
- **Exclusive-Local Diagnostics**: If unmount or publish hangs during exclusive-local tests, verify whether unmount checkpoint completed and check the upper layer directory state on the node.

---

## 4. Error Handling Mandate

**Never ignore errors silently.** Silently discarding errors hides corrupted state, data loss, and race conditions. Every error must be handled in one of three ways:

1. **Return to the caller** when the current function cannot safely complete or recover:
   ```go
   if err := doSomething(); err != nil {
       return fmt.Errorf("failed to do something: %w", err)
   }
   ```

2. **Log with technical context** when the operation is best-effort or part of cleanup where failure should not abort the caller:
   ```go
   if err := unmount(path); err != nil {
       klog.Warningf("failed to unmount %s: %v", path, err)
   }
   ```

3. **Handle explicitly** when a specific error code or condition is expected and benign:
   ```go
   if err := syscall.Unmount(path, 0); err != nil && err != syscall.EINVAL {
       return fmt.Errorf("failed to unmount %s: %w", path, err)
   }
   ```

### Safe Cleanup Helpers (`pkg/errutil`)

For closing `io.Closer` resources without dropping errors, use the helpers in `pkg/errutil`:

- **`errutil.CloseAndLog(c, what)`**: For read-only resources (files opened for reading, HTTP response bodies, network connections) where a close failure does not affect data durability:
  ```go
  stream, err := blobStore.GetBlob(ctx, sha)
  if err != nil {
      return err
  }
  defer errutil.CloseAndLog(stream, "blob stream")
  ```

- **`errutil.CloseWithErr(c, &err)`**: For writable resources (files or streams opened for writing) where buffered data is flushed on close, so a close failure must be returned if no earlier error occurred:
  ```go
  func writeToFile(path string, data []byte) (err error) {
      f, err := os.Create(path)
      if err != nil {
          return err
      }
      defer errutil.CloseWithErr(f, &err)
      _, err = f.Write(data)
      return err
  }
  ```

### Enforcement & Ratchet Baseline

`ap lint` enforces error handling via the `droppederrors` check. All grandfathered sites across the repository have been burned down to zero and `.ap/droppederrors-baseline.txt` has been removed (#189 closed). Every dropped error in new or modified code is a lint failure; no baseline file exists.

---

## 5. Commit Messages and PR Descriptions

**The code and its commit history must stand on their own.** PR descriptions do not become part of the repository; commit messages do. Anything a future reader needs to understand a change belongs in the commit messages, and the PR description carries only the issue reference.

- **Subject line:** `area: imperative summary`, about 72 characters at most, where `area` is the package or component touched (for example `objectfs`, `objectfs/fuse`, `sds/view`, `proto/objectfs`, `ci/posix`, `docs`).
- **Body: explain why, not just what.** Include whatever the diff alone doesn't make obvious:
  - **Bug fixes:** the symptom, the root cause, why the change fixes it, and the test that reproduces it.
  - **Design changes:** the approach taken, and the alternatives considered and why they were rejected.
  - **Performance changes:** the numbers, how they were measured, and in what configuration.
  - **Review answers:** if a reviewer had to ask, the answer probably belongs in the message.
- **One logical change per commit**, each building and passing tests where practical (for example: proto changes, then implementation, then tests or CI).
- **Keep messages true to the final code.** When review changes the approach, make sure the commit messages describe what the code does now, not the history of attempts. Either amend the original commit, or add `fixup!` commits and leave them in place: do not squash them. The fixups are useful history, because code that needed many rounds of tweaking is also the code most likely to still hold bugs, and the record shows where that was. A `fixup!` commit whose diff speaks for itself needs no body; one that changes behaviour or reverses a decision gets a body saying what changed and why. Whichever route you take, never leave a message describing code that was later removed.
- **Reference issues** in the commit body: `Fixes #N` for the commit that completes an issue, `Part of #N` otherwise.
- **Keep the PR description to bookkeeping:** normally just `Fixes #N` or `Part of #N`. Do not summarise or sell the change, do not paste the commit messages, and do not maintain a changelog of review revisions in the description. The code and the commits stand on their own; a reviewer who needs more should find it in the commit messages, and if it is missing there, add it to the commits.

---

## 6. Go API Rules

**No variadic parameters as a substitute for optional arguments.** When a function needs a new input, add a parameter and update every call site. Do not write `f(ctx, x, trigger ...Trigger)` so that existing callers keep compiling and silently receive a zero value.

The reason is the point of using a strongly typed language: when a function's inputs change we want to think about every caller, and we want proof that we did. A new required parameter gives that proof for free, because a forgotten call site does not compile. A variadic optional hides exactly the call sites that most need thought, and the zero value they get (`UNSPECIFIED`, `nil`, `0`) is usually the one behaviour nobody designed.

Variadics are fine where the list is genuinely a list: `fmt`-style arguments, `errors.Join(errs...)`, and the functional-options idiom (`opts ...Option`) for *configuration* that has a sensible default by design. They are not fine for a single value that changes what the function does, such as a mode, a trigger, a flag, or a device number.

If a change touches many call sites, that is information, not a problem: it says the function has many callers who now have to decide something. Make the decision visible at each one.

---

## 7. Scope

- **One idea, one issue, one PR.** If a PR can be split into two ideas, split it; problems found during review that are outside the PR's idea become new issues.
- **A good PR changes at most 200 lines, including tests.** The time to review and understand a PR grows roughly with the square of the lines in the diff, so two 100-line PRs cost a quarter of one 200-line PR. If the one idea needs more than 200 lines, say so on the issue before pushing and propose where to cut or how to order the parts.
- **Issues carry a line budget** for the same reason; an issue without one should be given one before it is assigned.

---

## 8. Naming

**Do not abbreviate identifiers.** Write the word: `header` not `hdr`, `entry` not `ent`, `buffer` not `buf`, `registry` not `reg`, `definition` not `def`, `decoder` not `dec`. An abbreviation saves the writer a few keystrokes and costs every reader a lookup, and review time is the bottleneck.

Exceptions, all of them conventional Go and nothing else:
- `i`, `j`, `k` as integer loop indices;
- a one- or two-letter method receiver (`p *IncrementalPack`);
- `ctx`, `err`, `ok`, `wg`, `mu` and `tx`, which are idioms across the Go ecosystem and this codebase (`context` and `error` are also package and type names);
- a protocol or on-disk field name that is itself the abbreviation (`ino`, `fd`, `sha256`, `uid`).

Names must also match signatures: a function returning `[]byte` is `build...`, not `write...`; `write...` takes an `io.Writer` or a destination slice. Use one name per concept: do not introduce `prepared` beside `encoded` for the same thing.

---

## 9. Logging

New and touched code logs through `scoped.Log(ctx)` with key/value pairs (`log.Info("sealed pack", "volume", id, "pack", packID)`), errors through `log.Error(err, "...")`.

- **No new package-level `klog.*` calls.** All logging in new or touched code must go through `scoped.Log(ctx)`.
- **Verbosity:** `klog.V(n)` becomes `log.V(n)`.
- **Migration per package:** Existing call sites are migrated per package in their own issues, not mixed into feature PRs.

---

## 10. Testing

**We prefer to catch failures with the real code: in the e2e suites and in the stress (torture) tests.** Those suites run on every pull request and every night, and they keep finding real edge cases. Assume they will keep running. A change does not need its own test that rebuilds the system out of fakes to prove what those suites already exercise.

- **Test the outcome, not the implementation.** A test that restates the code's logic (the order of internal calls, how many times a collaborator was invoked, a mock for every dependency) passes when the code is wrong in the same way and fails when the code is improved. It checks that the code is what it is, rather than checking what it does.
- **Keep tests in proportion to the change.** A short test that checks the inputs and outputs of a function is welcome: an encoder against its decoder, a key builder against the generic one, a parser on its edge cases. A 300-line test for a 20-line fix is not: every later change has to carry it, and it makes the next improvement harder.
- **The compiler already checks that the code runs.** In Python or Ruby a unit test also proves the code has no typos and calls things that exist. In Go it does not need to, so a test has to earn its place by checking behaviour.
- **When the e2e or torture tests cannot reach a failure, extend them.** Add the fault, the workload or the assertion there (for example a new disruption in `TestObjectFSTortureE2E`) before writing a scenario test around fakes. A test-only pull request that adds a large mocked scenario is suspect.
- **For a fix, ask which existing suite would catch the regression,** and say so in the commit message. "A new test that fails without the fix" is not a requirement; it is one way to answer that question, and the right one only when the answer is small.

---

## 11. Telemetry

**Emit the source data on the span; choose the metrics later.** We do not select metrics in advance. An operation records what it was given, what it did and what it observed as attributes of its span (`scoped.StartSpan` / `scoped.EndSpan`), and metrics are derived from spans when the data is read, with any span attribute available as a dimension. The full guidance, with links to OpenTelemetry's own, is in [docs/telemetry.md](docs/telemetry.md).

- **One span per operation worth timing on its own;** no span per call on a hot path.
- **A metric instrument is the exception:** for a path too hot to trace per call, or for state that must be visible while no operation runs. Choose it by OpenTelemetry's instrument-selection procedure, give it attributes from small fixed sets only, and create it through `pkg/scoped`.
- **Well-known attributes** live in `pkg/scoped/attributes.go`, with one key and helper per value class (for example `scoped.VolumeID(volumeID)`), so a trace query can find every span that touches the same volume across packages. A value of a well-known class is recorded only through its helper; a new class gets a helper in the same change.
- **Names** follow OpenTelemetry's naming rules: lowercase, dotted from the component inward, declared as constants.
- **A number that will be summed or graphed is not a log line.**

---

## 12. Core Storage Invariants

**Check every storage design change and PR against these invariants side by side.** They are non-negotiable and must not drift across multi-PR refactors.

1. **Blob-before-metadata ordering:** No metadata record committed to durable WAL (`streamserver`) or snapshot in object storage may ever reference a blob that has not already been durably uploaded to object storage. Controller-local pack buffering is allowed only when dependent stream writes are held on the controller until those packs finish uploading to object storage.

2. **No synchronous object-store round-trip on non-`fsync` writes or closes (default path):** In the default durability mode, `write()` and `close()` do not block on S3/GCS PUTs; file data coalesces into packs and uploads asynchronously or on `fsync()`, snapshots, and graceful shutdown (`blob-durability: object-store` remains an explicit opt-in for sync-on-close).

3. **`fsync` means durable in object storage and WAL:** Returning success from explicit `fsync()` guarantees both file data (in object storage) and metadata (in durable WAL) survive controller pod and local-PVC loss. Un-fsynced writes may roll back atomically on client crash, but must never leave dangling blob references (`EIO`) or silent corruption.

4. **A controller crash is not a client crash (active-window replay):** A surviving FUSE client must never lose un-fsynced writes across a controller restart or allow a subsequent `fsync()` to succeed with missing data. Namespace operations (`Create`, `Mkdir`, `Rename`, `Unlink`, `SetAttr`, etc.) commit directly to the durable WAL so inodes never vanish across a controller restart, and the FUSE client retains an active window of un-confirmed `WriteFile` data until confirmed durable (by `fsync()` or background pack upload and WAL commit), replaying it to a restarted controller before any `fsync()` succeeds.

5. **Single-writer leadership fencing:** Each volume stream has at most one active writer epoch enforced by `streamserver`; a controller that loses leadership stops serving mutations and drops/reloads the volume rather than continuing to append or drain stale state.

6. **Client-side encryption when enabled:** When volume encryption is configured, all object-store packs, SDS snapshots, and WAL payloads are encrypted client-side before leaving the controller (`K_vol`, per-volume DEKs, `K_stream`), never relying on bucket-side encryption.

7. **Strict lock hierarchy:** Maintain a single lock order (`Server.mu` -> `Volume.mu` -> `stagingMu`) with no cycles, and never hold volume or staging locks across blocking network/stream I/O (`stream.Append`, `Wait`, object-store `PutObject`).
