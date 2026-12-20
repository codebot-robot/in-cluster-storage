/*
Copyright 2026 Google LLC

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package controller

import (
	"context"
	"strings"
	"testing"
	"time"

	pb "github.com/gke-labs/in-cluster-storage/pkg/api/objectfs/v1alpha1"
	walpb "github.com/gke-labs/in-cluster-storage/pkg/api/wal/v1alpha1"
	"github.com/gke-labs/in-cluster-storage/pkg/wal/buffer/buffertest"
	walclient "github.com/gke-labs/in-cluster-storage/pkg/wal/client"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestExclusiveHold_GenerationMonotonicLifecycle(t *testing.T) {
	ctx := t.Context()
	backend := NewMemoryBackend()
	server := NewTestServer(t, backend, WithExclusiveLeaseTTL(60*time.Millisecond))
	defer func() { _ = server.Close() }()

	const volumeID = "test-gen-lifecycle"

	// 1. Initial acquire issues generation 1.
	firstAcquire, err := server.AcquireExclusive(ctx, &pb.AcquireExclusiveRequest{
		VolumeId: volumeID,
		NodeId:   "node-1",
		MountId:  "/mnt/1",
	})
	if err != nil {
		t.Fatalf("first AcquireExclusive failed: %v", err)
	}
	if got := firstAcquire.GetHold().GetGeneration(); got != 1 {
		t.Fatalf("first AcquireExclusive generation = %d, want 1", got)
	}

	volume, err := server.getOrCreateVolume(ctx, volumeID)
	if err != nil {
		t.Fatalf("getOrCreateVolume failed: %v", err)
	}
	posAfterFirstAcquire := volume.Position()

	// 2. Idempotent re-acquire and renewal keep generation 1 and do not commit SDS records.
	idempotentAcquire, err := server.AcquireExclusive(ctx, &pb.AcquireExclusiveRequest{
		VolumeId: volumeID,
		NodeId:   "node-1",
		MountId:  "/mnt/1",
	})
	if err != nil {
		t.Fatalf("idempotent AcquireExclusive failed: %v", err)
	}
	if got := idempotentAcquire.GetHold().GetGeneration(); got != 1 {
		t.Fatalf("idempotent AcquireExclusive generation = %d, want 1", got)
	}

	renewResp, err := server.RenewExclusive(ctx, &pb.RenewExclusiveRequest{
		VolumeId: volumeID,
		NodeId:   "node-1",
		MountId:  "/mnt/1",
	})
	if err != nil {
		t.Fatalf("RenewExclusive failed: %v", err)
	}
	if got := renewResp.GetHold().GetGeneration(); got != 1 {
		t.Fatalf("RenewExclusive generation = %d, want 1", got)
	}
	if gotPos := volume.Position(); gotPos != posAfterFirstAcquire {
		t.Fatalf("stream position changed on in-memory renewal/re-acquire: got %d, want %d", gotPos, posAfterFirstAcquire)
	}

	// 3. Release clears active hold while advancing stream and preserving generation counter.
	if _, err := server.ReleaseExclusive(ctx, &pb.ReleaseExclusiveRequest{
		VolumeId: volumeID,
		NodeId:   "node-1",
		MountId:  "/mnt/1",
	}); err != nil {
		t.Fatalf("ReleaseExclusive failed: %v", err)
	}
	getAfterRelease, err := server.GetExclusiveHold(ctx, &pb.GetExclusiveHoldRequest{VolumeId: volumeID})
	if err != nil {
		t.Fatalf("GetExclusiveHold after release failed: %v", err)
	}
	if getAfterRelease.GetHold() != nil {
		t.Fatalf("expected nil hold after release, got %v", getAfterRelease.GetHold())
	}

	// 4. Re-acquiring after release increments generation to 2.
	secondAcquire, err := server.AcquireExclusive(ctx, &pb.AcquireExclusiveRequest{
		VolumeId: volumeID,
		NodeId:   "node-1",
		MountId:  "/mnt/1",
	})
	if err != nil {
		t.Fatalf("second AcquireExclusive failed: %v", err)
	}
	if got := secondAcquire.GetHold().GetGeneration(); got != 2 {
		t.Fatalf("second AcquireExclusive generation = %d, want 2", got)
	}

	// 5. After lease expiry, takeover by another node increments generation to 3.
	time.Sleep(90 * time.Millisecond)
	takeoverAcquire, err := server.AcquireExclusive(ctx, &pb.AcquireExclusiveRequest{
		VolumeId: volumeID,
		NodeId:   "node-2",
		MountId:  "/mnt/2",
	})
	if err != nil {
		t.Fatalf("takeover AcquireExclusive failed: %v", err)
	}
	if got := takeoverAcquire.GetHold().GetGeneration(); got != 3 {
		t.Fatalf("takeover AcquireExclusive generation = %d, want 3", got)
	}

	// 6. After lease expiry, re-acquire by the same node increments generation to 4.
	time.Sleep(90 * time.Millisecond)
	expiredSameNodeAcquire, err := server.AcquireExclusive(ctx, &pb.AcquireExclusiveRequest{
		VolumeId: volumeID,
		NodeId:   "node-2",
		MountId:  "/mnt/2",
	})
	if err != nil {
		t.Fatalf("post-expiry same-node AcquireExclusive failed: %v", err)
	}
	if got := expiredSameNodeAcquire.GetHold().GetGeneration(); got != 4 {
		t.Fatalf("post-expiry same-node AcquireExclusive generation = %d, want 4", got)
	}

	// 7. After lease expiry, renew by a new node takes over and increments generation to 5.
	time.Sleep(90 * time.Millisecond)
	renewTakeover, err := server.RenewExclusive(ctx, &pb.RenewExclusiveRequest{
		VolumeId: volumeID,
		NodeId:   "node-3",
		MountId:  "/mnt/3",
	})
	if err != nil {
		t.Fatalf("post-expiry RenewExclusive takeover failed: %v", err)
	}
	if got := renewTakeover.GetHold().GetGeneration(); got != 5 {
		t.Fatalf("post-expiry RenewExclusive takeover generation = %d, want 5", got)
	}
}

func TestExclusiveHold_PersistsAcrossRestart(t *testing.T) {
	ctx := t.Context()
	const volumeID = "test-hold-restart"

	backend := NewMemoryBackend()
	bufferTest, _ := buffertest.Start(ctx, t, buffertest.WithBackend(backend))
	conn, err := grpc.NewClient(bufferTest.Target, bufferTest.DialOpts...)
	if err != nil {
		t.Fatalf("dial WAL buffer failed: %v", err)
	}
	defer func() { _ = conn.Close() }()
	walClient := walpb.NewWalBufferClient(conn)

	// Controller 1 acquires generation 1 and shuts down cleanly.
	controller1 := startLeadershipTestController(t, backend, bufferTest, walClient, t.TempDir(), "controller-1",
		WithExclusiveLeaseTTL(10*time.Second),
	)
	acq1, err := controller1.AcquireExclusive(ctx, &pb.AcquireExclusiveRequest{
		VolumeId: volumeID,
		NodeId:   "node-1",
		MountId:  "/mnt/1",
	})
	if err != nil {
		t.Fatalf("controller1 AcquireExclusive failed: %v", err)
	}
	if got := acq1.GetHold().GetGeneration(); got != 1 {
		t.Fatalf("controller1 generation = %d, want 1", got)
	}
	shutdownCtx, shutdownCancel := context.WithTimeout(ctx, 5*time.Second)
	defer shutdownCancel()
	if err := controller1.Shutdown(shutdownCtx, 5*time.Second, 100*time.Millisecond); err != nil {
		t.Fatalf("controller1 Shutdown failed: %v", err)
	}

	// Controller 2 starts fresh against the same WAL buffer and backend.
	controller2 := startLeadershipTestController(t, backend, bufferTest, walClient, t.TempDir(), "controller-2",
		WithExclusiveLeaseTTL(10*time.Second),
	)

	// Hold and generation must survive restart immediately with a fresh lease window.
	gotHold, err := controller2.GetExclusiveHold(ctx, &pb.GetExclusiveHoldRequest{VolumeId: volumeID})
	if err != nil {
		t.Fatalf("controller2 GetExclusiveHold failed: %v", err)
	}
	if gotHold.GetHold() == nil || gotHold.GetHold().GetNodeId() != "node-1" || gotHold.GetHold().GetMountId() != "/mnt/1" || gotHold.GetHold().GetGeneration() != 1 {
		t.Fatalf("controller2 GetExclusiveHold = %v, want node-1 /mnt/1 generation 1", gotHold.GetHold())
	}

	// Another node must be rejected while the post-restart lease is live.
	_, err = controller2.AcquireExclusive(ctx, &pb.AcquireExclusiveRequest{
		VolumeId: volumeID,
		NodeId:   "node-2",
		MountId:  "/mnt/2",
	})
	if status.Code(err) != codes.Aborted {
		t.Fatalf("controller2 conflicting AcquireExclusive code = %v (err=%v), want Aborted", status.Code(err), err)
	}

	// Original holder renewing keeps generation 1.
	renewResp, err := controller2.RenewExclusive(ctx, &pb.RenewExclusiveRequest{
		VolumeId: volumeID,
		NodeId:   "node-1",
		MountId:  "/mnt/1",
	})
	if err != nil {
		t.Fatalf("controller2 RenewExclusive failed: %v", err)
	}
	if got := renewResp.GetHold().GetGeneration(); got != 1 {
		t.Fatalf("controller2 RenewExclusive generation = %d, want 1", got)
	}

	// Release hold and restart again: released state and generation counter must both survive.
	if _, err := controller2.ReleaseExclusive(ctx, &pb.ReleaseExclusiveRequest{
		VolumeId: volumeID,
		NodeId:   "node-1",
		MountId:  "/mnt/1",
	}); err != nil {
		t.Fatalf("controller2 ReleaseExclusive failed: %v", err)
	}
	shutdownCtx2, shutdownCancel2 := context.WithTimeout(ctx, 5*time.Second)
	defer shutdownCancel2()
	if err := controller2.Shutdown(shutdownCtx2, 5*time.Second, 100*time.Millisecond); err != nil {
		t.Fatalf("controller2 Shutdown failed: %v", err)
	}

	controller3 := startLeadershipTestController(t, backend, bufferTest, walClient, t.TempDir(), "controller-3",
		WithExclusiveLeaseTTL(10*time.Second),
	)
	gotAfterRelease, err := controller3.GetExclusiveHold(ctx, &pb.GetExclusiveHoldRequest{VolumeId: volumeID})
	if err != nil {
		t.Fatalf("controller3 GetExclusiveHold failed: %v", err)
	}
	if gotAfterRelease.GetHold() != nil {
		t.Fatalf("controller3 expected nil hold after release+restart, got %v", gotAfterRelease.GetHold())
	}

	// Next acquire must issue generation 2 (never reuse generation 1).
	acq2, err := controller3.AcquireExclusive(ctx, &pb.AcquireExclusiveRequest{
		VolumeId: volumeID,
		NodeId:   "node-2",
		MountId:  "/mnt/2",
	})
	if err != nil {
		t.Fatalf("controller3 AcquireExclusive failed: %v", err)
	}
	if got := acq2.GetHold().GetGeneration(); got != 2 {
		t.Fatalf("controller3 AcquireExclusive generation = %d, want 2", got)
	}
}

func TestExclusiveHold_PersistsAcrossSnapshotAndFreshRestart(t *testing.T) {
	ctx := t.Context()
	const volumeID = "test-hold-snapshot-restart"

	backend := NewMemoryBackend()
	server1 := NewTestServer(t, backend, WithExclusiveLeaseTTL(10*time.Second))

	if _, err := server1.AcquireExclusive(ctx, &pb.AcquireExclusiveRequest{
		VolumeId: volumeID,
		NodeId:   "node-1",
		MountId:  "/mnt/1",
	}); err != nil {
		t.Fatalf("first acquire failed: %v", err)
	}
	if _, err := server1.ReleaseExclusive(ctx, &pb.ReleaseExclusiveRequest{
		VolumeId: volumeID,
		NodeId:   "node-1",
		MountId:  "/mnt/1",
	}); err != nil {
		t.Fatalf("release failed: %v", err)
	}
	acq2, err := server1.AcquireExclusive(ctx, &pb.AcquireExclusiveRequest{
		VolumeId: volumeID,
		NodeId:   "node-2",
		MountId:  "/mnt/2",
	})
	if err != nil {
		t.Fatalf("second acquire failed: %v", err)
	}
	if got := acq2.GetHold().GetGeneration(); got != 2 {
		t.Fatalf("second acquire generation = %d, want 2", got)
	}

	if err := server1.FlushAll(ctx); err != nil {
		t.Fatalf("FlushAll failed: %v", err)
	}
	if err := server1.Close(); err != nil {
		t.Fatalf("server1.Close failed: %v", err)
	}

	// Start a completely fresh server with a brand-new WAL buffer, recovering solely from the snapshot in backend.
	server2 := NewTestServer(t, backend, WithExclusiveLeaseTTL(10*time.Second))
	defer func() { _ = server2.Close() }()

	gotHold, err := server2.GetExclusiveHold(ctx, &pb.GetExclusiveHoldRequest{VolumeId: volumeID})
	if err != nil {
		t.Fatalf("server2 GetExclusiveHold failed: %v", err)
	}
	if gotHold.GetHold() == nil || gotHold.GetHold().GetNodeId() != "node-2" || gotHold.GetHold().GetGeneration() != 2 {
		t.Fatalf("server2 GetExclusiveHold = %v, want node-2 generation 2", gotHold.GetHold())
	}
}

func TestExclusiveHold_ProtectedByStreamLeadership(t *testing.T) {
	ctx := t.Context()
	const volumeID = "test-hold-leadership"

	backend := NewMemoryBackend()
	clock := &testClock{now: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
	bufferTest, _ := buffertest.Start(ctx, t,
		buffertest.WithBackend(backend),
		buffertest.WithWriterLockGrace(writerLockGracePeriod),
		buffertest.WithClock(clock),
	)

	connA, err := grpc.NewClient(bufferTest.Target, bufferTest.DialOpts...)
	if err != nil {
		t.Fatalf("dial WAL buffer for controllerA failed: %v", err)
	}
	defer func() { _ = connA.Close() }()
	clientA := &partitionableWalBufferClient{WalBufferClient: walpb.NewWalBufferClient(connA)}

	connB, err := grpc.NewClient(bufferTest.Target, bufferTest.DialOpts...)
	if err != nil {
		t.Fatalf("dial WAL buffer for controllerB failed: %v", err)
	}
	defer func() { _ = connB.Close() }()
	clientB := walpb.NewWalBufferClient(connB)

	controllerA := startLeadershipTestController(t, backend, bufferTest, clientA, t.TempDir(), "controller-a",
		WithExclusiveLeaseTTL(80*time.Millisecond),
	)
	controllerB := startLeadershipTestController(t, backend, bufferTest, clientB, t.TempDir(), "controller-b",
		WithExclusiveLeaseTTL(80*time.Millisecond),
	)

	// Controller A acquires generation 1 for node-1.
	acqA, err := controllerA.AcquireExclusive(ctx, &pb.AcquireExclusiveRequest{
		VolumeId: volumeID,
		NodeId:   "node-1",
		MountId:  "/mnt/1",
	})
	if err != nil {
		t.Fatalf("controllerA AcquireExclusive failed: %v", err)
	}
	if got := acqA.GetHold().GetGeneration(); got != 1 {
		t.Fatalf("controllerA generation = %d, want 1", got)
	}
	volumeA, err := controllerA.getOrCreateVolume(ctx, volumeID)
	if err != nil {
		t.Fatalf("controllerA getOrCreateVolume failed: %v", err)
	}

	// Partition controllerA, wait for wal-buffer to observe the disconnect, then expire the grace period.
	clientA.Cut()
	for deadline := time.Now().Add(2 * time.Second); time.Now().Before(deadline); {
		_, err := controllerB.GetExclusiveHold(ctx, &pb.GetExclusiveHoldRequest{VolumeId: volumeID})
		if err == nil || !strings.Contains(err.Error(), "held by another client") {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	clock.Advance(writerLockGracePeriod + time.Second)

	holdOnB, err := controllerB.GetExclusiveHold(ctx, &pb.GetExclusiveHoldRequest{VolumeId: volumeID})
	if err != nil {
		t.Fatalf("controllerB GetExclusiveHold failed: %v", err)
	}
	if holdOnB.GetHold() == nil || holdOnB.GetHold().GetNodeId() != "node-1" || holdOnB.GetHold().GetGeneration() != 1 {
		t.Fatalf("controllerB GetExclusiveHold = %v, want node-1 generation 1", holdOnB.GetHold())
	}

	// After lease expires on controllerB, node-2 takes over at generation 2.
	time.Sleep(110 * time.Millisecond)
	acqB, err := controllerB.AcquireExclusive(ctx, &pb.AcquireExclusiveRequest{
		VolumeId: volumeID,
		NodeId:   "node-2",
		MountId:  "/mnt/2",
	})
	if err != nil {
		t.Fatalf("controllerB takeover AcquireExclusive failed: %v", err)
	}
	if got := acqB.GetHold().GetGeneration(); got != 2 {
		t.Fatalf("controllerB takeover generation = %d, want 2", got)
	}

	// Heal controllerA so it learns it lost leadership.
	clientA.Restore()
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); {
		if volumeA.LostLeadership() != nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if volumeA.LostLeadership() == nil {
		t.Fatalf("expected controllerA to report lost leadership")
	}

	// Stale controllerA must fail with Unavailable (not FailedPrecondition) while controllerB holds leadership.
	_, err = controllerA.RenewExclusive(ctx, &pb.RenewExclusiveRequest{
		VolumeId: volumeID,
		NodeId:   "node-1",
		MountId:  "/mnt/1",
	})
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("controllerA RenewExclusive after lost leadership code = %v (err=%v), want Unavailable", status.Code(err), err)
	}

	// Shut down controllerB and verify controllerA reloads and observes generation 2 held by node-2.
	shutdownCtx, shutdownCancel := context.WithTimeout(ctx, 5*time.Second)
	defer shutdownCancel()
	if err := controllerB.Shutdown(shutdownCtx, 5*time.Second, 100*time.Millisecond); err != nil {
		t.Fatalf("controllerB Shutdown failed: %v", err)
	}

	reloadedHold, err := controllerA.GetExclusiveHold(ctx, &pb.GetExclusiveHoldRequest{VolumeId: volumeID})
	if err != nil {
		t.Fatalf("controllerA GetExclusiveHold after reload failed: %v", err)
	}
	if reloadedHold.GetHold() == nil || reloadedHold.GetHold().GetNodeId() != "node-2" || reloadedHold.GetHold().GetGeneration() != 2 {
		t.Fatalf("controllerA GetExclusiveHold after reload = %v, want node-2 generation 2", reloadedHold.GetHold())
	}
}

func TestExclusiveHold_RestoreSnapshotPreservesGeneration(t *testing.T) {
	ctx := t.Context()
	const volumeID = "test-hold-restore-snap"

	backend := NewMemoryBackend()
	bufferTest, _ := buffertest.Start(ctx, t, buffertest.WithBackend(backend))
	conn, err := grpc.NewClient(bufferTest.Target, bufferTest.DialOpts...)
	if err != nil {
		t.Fatalf("dial WAL buffer failed: %v", err)
	}
	defer func() { _ = conn.Close() }()
	walClient := walpb.NewWalBufferClient(conn)

	controller1 := startLeadershipTestController(t, backend, bufferTest, walClient, t.TempDir(), "controller-1",
		WithExclusiveLeaseTTL(10*time.Second),
	)

	// Acquire gen 1, create file and snapshot snap-1.
	acq1, err := controller1.AcquireExclusive(ctx, &pb.AcquireExclusiveRequest{
		VolumeId: volumeID,
		NodeId:   "node-1",
		MountId:  "/mnt/1",
	})
	if err != nil || acq1.GetHold().GetGeneration() != 1 {
		t.Fatalf("first acquire failed: resp=%v err=%v", acq1, err)
	}
	if _, err := testCreateFile(ctx, controller1, volumeID, "/before.txt", 0644, []byte("v1"), 0, 0); err != nil {
		t.Fatalf("create file failed: %v", err)
	}
	if _, err := controller1.CreateSnapshot(ctx, &pb.CreateSnapshotRequest{
		VolumeId: volumeID,
		Name:     "snap-1",
	}); err != nil {
		t.Fatalf("CreateSnapshot failed: %v", err)
	}

	// Release gen 1 and acquire gen 2 for node-2.
	if _, err := controller1.ReleaseExclusive(ctx, &pb.ReleaseExclusiveRequest{
		VolumeId: volumeID,
		NodeId:   "node-1",
		MountId:  "/mnt/1",
	}); err != nil {
		t.Fatalf("ReleaseExclusive failed: %v", err)
	}
	acq2, err := controller1.AcquireExclusive(ctx, &pb.AcquireExclusiveRequest{
		VolumeId: volumeID,
		NodeId:   "node-2",
		MountId:  "/mnt/2",
	})
	if err != nil || acq2.GetHold().GetGeneration() != 2 {
		t.Fatalf("second acquire failed: resp=%v err=%v", acq2, err)
	}

	// Restore snap-1: filesystem reverts, but hold state must NOT rewind to node-1 gen 1.
	if _, err := controller1.RestoreSnapshot(ctx, &pb.RestoreSnapshotRequest{
		VolumeId:     volumeID,
		SnapshotName: "snap-1",
	}); err != nil {
		t.Fatalf("RestoreSnapshot failed: %v", err)
	}

	holdAfterRestore, err := controller1.GetExclusiveHold(ctx, &pb.GetExclusiveHoldRequest{VolumeId: volumeID})
	if err != nil {
		t.Fatalf("GetExclusiveHold after restore failed: %v", err)
	}
	if holdAfterRestore.GetHold() == nil || holdAfterRestore.GetHold().GetNodeId() != "node-2" || holdAfterRestore.GetHold().GetGeneration() != 2 {
		t.Fatalf("hold after restore = %v, want node-2 generation 2", holdAfterRestore.GetHold())
	}

	// Restart controller to verify replay of RestoreSnapshot also preserves generation 2.
	shutdownCtx, shutdownCancel := context.WithTimeout(ctx, 5*time.Second)
	defer shutdownCancel()
	if err := controller1.Shutdown(shutdownCtx, 5*time.Second, 100*time.Millisecond); err != nil {
		t.Fatalf("controller1 Shutdown failed: %v", err)
	}

	controller2 := startLeadershipTestController(t, backend, bufferTest, walClient, t.TempDir(), "controller-2",
		WithExclusiveLeaseTTL(10*time.Second),
	)
	holdAfterRestart, err := controller2.GetExclusiveHold(ctx, &pb.GetExclusiveHoldRequest{VolumeId: volumeID})
	if err != nil {
		t.Fatalf("controller2 GetExclusiveHold failed: %v", err)
	}
	if holdAfterRestart.GetHold() == nil || holdAfterRestart.GetHold().GetNodeId() != "node-2" || holdAfterRestart.GetHold().GetGeneration() != 2 {
		t.Fatalf("hold after restore+restart = %v, want node-2 generation 2", holdAfterRestart.GetHold())
	}
}

func TestExclusiveHold_CreateVolumeFromSnapshotClearsSourceHold(t *testing.T) {
	ctx := t.Context()
	backend := NewMemoryBackend()
	server := NewTestServer(t, backend, WithExclusiveLeaseTTL(10*time.Second))
	defer func() { _ = server.Close() }()

	const sourceVolumeID = "test-hold-src-vol"
	const clonedVolumeID = "test-hold-clone-vol"

	acq, err := server.AcquireExclusive(ctx, &pb.AcquireExclusiveRequest{
		VolumeId: sourceVolumeID,
		NodeId:   "node-1",
		MountId:  "/mnt/1",
	})
	if err != nil || acq.GetHold().GetGeneration() != 1 {
		t.Fatalf("source acquire failed: resp=%v err=%v", acq, err)
	}
	if _, err := server.CreateSnapshot(ctx, &pb.CreateSnapshotRequest{
		VolumeId: sourceVolumeID,
		Name:     "snap-src",
	}); err != nil {
		t.Fatalf("CreateSnapshot failed: %v", err)
	}

	if err := server.CreateVolumeFromSnapshot(ctx, clonedVolumeID, sourceVolumeID, "snap-src"); err != nil {
		t.Fatalf("CreateVolumeFromSnapshot failed: %v", err)
	}

	clonedHold, err := server.GetExclusiveHold(ctx, &pb.GetExclusiveHoldRequest{VolumeId: clonedVolumeID})
	if err != nil {
		t.Fatalf("GetExclusiveHold on clone failed: %v", err)
	}
	if clonedHold.GetHold() != nil {
		t.Fatalf("expected cloned volume to have no active hold, got %v", clonedHold.GetHold())
	}

	cloneAcq, err := server.AcquireExclusive(ctx, &pb.AcquireExclusiveRequest{
		VolumeId: clonedVolumeID,
		NodeId:   "node-2",
		MountId:  "/mnt/2",
	})
	if err != nil {
		t.Fatalf("AcquireExclusive on clone failed: %v", err)
	}
	if got := cloneAcq.GetHold().GetGeneration(); got != 1 {
		t.Fatalf("cloned volume initial generation = %d, want 1", got)
	}
}

func TestExclusiveHold_BarrierMetadataDurabilityWaitsForWAL(t *testing.T) {
	ctx := t.Context()
	stream := &recordingStream{}
	server := NewTestServer(t, NewMemoryBackend(),
		WithServerStreamFactory(func(volumeID string) (walclient.Stream, error) {
			return stream, nil
		}),
		WithServerMetadataDurability(pb.MetadataDurability_BARRIER),
		WithServerDurability(walclient.Witness),
		WithExclusiveLeaseTTL(10*time.Second),
	)
	defer func() { _ = server.Close() }()

	const volumeID = "test-hold-barrier-wal"

	// Acquire must wait on WAL Witness durability even under MetadataDurability_BARRIER.
	acq, err := server.AcquireExclusive(ctx, &pb.AcquireExclusiveRequest{
		VolumeId: volumeID,
		NodeId:   "node-1",
		MountId:  "/mnt/1",
	})
	if err != nil {
		t.Fatalf("AcquireExclusive failed: %v", err)
	}
	if got := acq.GetHold().GetGeneration(); got != 1 {
		t.Fatalf("AcquireExclusive generation = %d, want 1", got)
	}

	waitsAfterAcquire := stream.waitCount.Load()
	lastLevelAfterAcquire, _ := stream.lastWaitLevel.Load().(walclient.Level)
	if waitsAfterAcquire == 0 || lastLevelAfterAcquire != walclient.Witness {
		t.Fatalf("expected WAL Witness wait on AcquireExclusive, got count=%d level=%v", waitsAfterAcquire, lastLevelAfterAcquire)
	}

	// Renew by current holder must stay in memory (no additional WAL wait).
	if _, err := server.RenewExclusive(ctx, &pb.RenewExclusiveRequest{
		VolumeId: volumeID,
		NodeId:   "node-1",
		MountId:  "/mnt/1",
	}); err != nil {
		t.Fatalf("RenewExclusive failed: %v", err)
	}
	waitsAfterRenew := stream.waitCount.Load()
	if waitsAfterRenew != waitsAfterAcquire {
		t.Fatalf("expected no WAL wait on in-memory RenewExclusive, waits went from %d to %d", waitsAfterAcquire, waitsAfterRenew)
	}

	// Release must wait on WAL Witness durability too.
	if _, err := server.ReleaseExclusive(ctx, &pb.ReleaseExclusiveRequest{
		VolumeId: volumeID,
		NodeId:   "node-1",
		MountId:  "/mnt/1",
	}); err != nil {
		t.Fatalf("ReleaseExclusive failed: %v", err)
	}
	waitsAfterRelease := stream.waitCount.Load()
	lastLevelAfterRelease, _ := stream.lastWaitLevel.Load().(walclient.Level)
	if waitsAfterRelease <= waitsAfterRenew || lastLevelAfterRelease != walclient.Witness {
		t.Fatalf("expected WAL Witness wait on ReleaseExclusive, got before=%d after=%d level=%v", waitsAfterRenew, waitsAfterRelease, lastLevelAfterRelease)
	}
}
