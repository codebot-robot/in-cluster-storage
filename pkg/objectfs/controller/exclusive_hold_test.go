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

func mustAcquireExclusive(t *testing.T, server *Server, volumeID, nodeID, mountID string) *pb.ExclusiveHold {
	t.Helper()
	response, err := server.AcquireExclusive(t.Context(), &pb.AcquireExclusiveRequest{
		VolumeId: volumeID,
		NodeId:   nodeID,
		MountId:  mountID,
	})
	if err != nil {
		t.Fatalf("AcquireExclusive(%s, %s) failed: %v", volumeID, nodeID, err)
	}
	return response.GetHold()
}

func assertActiveHold(t *testing.T, hold *pb.ExclusiveHold, wantNodeID string, wantGeneration uint64) {
	t.Helper()
	if hold == nil || hold.GetNodeId() != wantNodeID || hold.GetGeneration() != wantGeneration {
		t.Fatalf("hold = %v, want node=%q generation=%d", hold, wantNodeID, wantGeneration)
	}
}

func shutdownTestController(t *testing.T, server *Server) {
	t.Helper()
	shutdownCtx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if err := server.Shutdown(shutdownCtx, 5*time.Second, 100*time.Millisecond); err != nil {
		t.Fatalf("controller Shutdown failed: %v", err)
	}
}

func TestExclusiveHold_PersistsAcrossRestartAndSnapshot(t *testing.T) {
	ctx := t.Context()
	const volumeID = "test-hold-restart"

	backend := NewMemoryBackend()
	bufferTest, _ := buffertest.Start(ctx, t, buffertest.WithBackend(backend))
	connection, err := grpc.NewClient(bufferTest.Target, bufferTest.DialOpts...)
	if err != nil {
		t.Fatalf("dial WAL buffer failed: %v", err)
	}
	defer func() { _ = connection.Close() }()
	walClient := walpb.NewWalBufferClient(connection)

	// Controller 1 acquires generation 1; in-memory renewal does not advance the stream.
	controller1 := startLeadershipTestController(t, backend, bufferTest, walClient, t.TempDir(), "controller-1",
		WithExclusiveLeaseTTL(10*time.Second),
	)
	assertActiveHold(t, mustAcquireExclusive(t, controller1, volumeID, "node-1", "/mnt/1"), "node-1", 1)

	volume1, err := controller1.getOrCreateVolume(ctx, volumeID)
	if err != nil {
		t.Fatalf("getOrCreateVolume failed: %v", err)
	}
	positionBeforeRenew := volume1.Position()
	renewResponse, err := controller1.RenewExclusive(ctx, &pb.RenewExclusiveRequest{
		VolumeId: volumeID,
		NodeId:   "node-1",
		MountId:  "/mnt/1",
	})
	if err != nil {
		t.Fatalf("RenewExclusive failed: %v", err)
	}
	assertActiveHold(t, renewResponse.GetHold(), "node-1", 1)
	if gotPosition := volume1.Position(); gotPosition != positionBeforeRenew {
		t.Fatalf("in-memory renewal advanced stream position from %d to %d", positionBeforeRenew, gotPosition)
	}
	shutdownTestController(t, controller1)

	// Controller 2 recovers active hold at generation 1 with a fresh lease window.
	controller2 := startLeadershipTestController(t, backend, bufferTest, walClient, t.TempDir(), "controller-2",
		WithExclusiveLeaseTTL(10*time.Second),
	)
	recovered, err := controller2.GetExclusiveHold(ctx, &pb.GetExclusiveHoldRequest{VolumeId: volumeID})
	if err != nil {
		t.Fatalf("controller2 GetExclusiveHold failed: %v", err)
	}
	assertActiveHold(t, recovered.GetHold(), "node-1", 1)

	if _, err := controller2.AcquireExclusive(ctx, &pb.AcquireExclusiveRequest{
		VolumeId: volumeID,
		NodeId:   "node-2",
		MountId:  "/mnt/2",
	}); status.Code(err) != codes.Aborted {
		t.Fatalf("conflicting AcquireExclusive after restart code = %v (err=%v), want Aborted", status.Code(err), err)
	}

	// Release and restart: hold clears, but generation counter stays monotonic (next acquire gets 2).
	if _, err := controller2.ReleaseExclusive(ctx, &pb.ReleaseExclusiveRequest{
		VolumeId: volumeID,
		NodeId:   "node-1",
		MountId:  "/mnt/1",
	}); err != nil {
		t.Fatalf("ReleaseExclusive failed: %v", err)
	}
	shutdownTestController(t, controller2)

	controller3 := startLeadershipTestController(t, backend, bufferTest, walClient, t.TempDir(), "controller-3",
		WithExclusiveLeaseTTL(10*time.Second),
	)
	afterRelease, err := controller3.GetExclusiveHold(ctx, &pb.GetExclusiveHoldRequest{VolumeId: volumeID})
	if err != nil {
		t.Fatalf("controller3 GetExclusiveHold failed: %v", err)
	}
	if afterRelease.GetHold() != nil {
		t.Fatalf("expected nil hold after release+restart, got %v", afterRelease.GetHold())
	}
	assertActiveHold(t, mustAcquireExclusive(t, controller3, volumeID, "node-2", "/mnt/2"), "node-2", 2)

	// Flush snapshot and recover into a server with a brand-new WAL buffer.
	if err := controller3.FlushAll(ctx); err != nil {
		t.Fatalf("FlushAll failed: %v", err)
	}
	shutdownTestController(t, controller3)

	snapshotServer := NewTestServer(t, backend, WithExclusiveLeaseTTL(10*time.Second))
	defer func() { _ = snapshotServer.Close() }()
	fromSnapshot, err := snapshotServer.GetExclusiveHold(ctx, &pb.GetExclusiveHoldRequest{VolumeId: volumeID})
	if err != nil {
		t.Fatalf("snapshotServer GetExclusiveHold failed: %v", err)
	}
	assertActiveHold(t, fromSnapshot.GetHold(), "node-2", 2)
}

func TestExclusiveHold_RestoreAndCloneSnapshot(t *testing.T) {
	ctx := t.Context()
	const sourceVolumeID = "test-hold-snap-source"
	const clonedVolumeID = "test-hold-snap-clone"

	server := NewTestServer(t, NewMemoryBackend(), WithExclusiveLeaseTTL(10*time.Second))
	defer func() { _ = server.Close() }()

	assertActiveHold(t, mustAcquireExclusive(t, server, sourceVolumeID, "node-1", "/mnt/1"), "node-1", 1)
	if _, err := server.CreateSnapshot(ctx, &pb.CreateSnapshotRequest{VolumeId: sourceVolumeID, Name: "snap-1"}); err != nil {
		t.Fatalf("CreateSnapshot failed: %v", err)
	}
	if _, err := server.ReleaseExclusive(ctx, &pb.ReleaseExclusiveRequest{VolumeId: sourceVolumeID, NodeId: "node-1", MountId: "/mnt/1"}); err != nil {
		t.Fatalf("ReleaseExclusive failed: %v", err)
	}
	assertActiveHold(t, mustAcquireExclusive(t, server, sourceVolumeID, "node-2", "/mnt/2"), "node-2", 2)

	// RestoreSnapshot must preserve the current holder and generation rather than rewinding to snap-1.
	if _, err := server.RestoreSnapshot(ctx, &pb.RestoreSnapshotRequest{VolumeId: sourceVolumeID, SnapshotName: "snap-1"}); err != nil {
		t.Fatalf("RestoreSnapshot failed: %v", err)
	}
	afterRestore, err := server.GetExclusiveHold(ctx, &pb.GetExclusiveHoldRequest{VolumeId: sourceVolumeID})
	if err != nil {
		t.Fatalf("GetExclusiveHold after restore failed: %v", err)
	}
	assertActiveHold(t, afterRestore.GetHold(), "node-2", 2)

	// CreateVolumeFromSnapshot must clear any hold row inherited from the source snapshot.
	if err := server.CreateVolumeFromSnapshot(ctx, clonedVolumeID, sourceVolumeID, "snap-1"); err != nil {
		t.Fatalf("CreateVolumeFromSnapshot failed: %v", err)
	}
	clonedHold, err := server.GetExclusiveHold(ctx, &pb.GetExclusiveHoldRequest{VolumeId: clonedVolumeID})
	if err != nil {
		t.Fatalf("GetExclusiveHold on clone failed: %v", err)
	}
	if clonedHold.GetHold() != nil {
		t.Fatalf("expected cloned volume to have no active hold, got %v", clonedHold.GetHold())
	}
	assertActiveHold(t, mustAcquireExclusive(t, server, clonedVolumeID, "node-3", "/mnt/3"), "node-3", 1)
}

func TestExclusiveHold_BarrierDurabilityAndNotLeaderMapping(t *testing.T) {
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
	mustAcquireExclusive(t, server, volumeID, "node-1", "/mnt/1")
	waitsAfterAcquire := stream.waitCount.Load()
	if level, _ := stream.lastWaitLevel.Load().(walclient.Level); waitsAfterAcquire == 0 || level != walclient.Witness {
		t.Fatalf("AcquireExclusive WAL wait = (count=%d, level=%v), want count>0 level=Witness", waitsAfterAcquire, level)
	}

	if _, err := server.RenewExclusive(ctx, &pb.RenewExclusiveRequest{VolumeId: volumeID, NodeId: "node-1", MountId: "/mnt/1"}); err != nil {
		t.Fatalf("RenewExclusive failed: %v", err)
	}
	if waitsAfterRenew := stream.waitCount.Load(); waitsAfterRenew != waitsAfterAcquire {
		t.Fatalf("in-memory RenewExclusive waited on WAL: count %d -> %d", waitsAfterAcquire, waitsAfterRenew)
	}

	if _, err := server.ReleaseExclusive(ctx, &pb.ReleaseExclusiveRequest{VolumeId: volumeID, NodeId: "node-1", MountId: "/mnt/1"}); err != nil {
		t.Fatalf("ReleaseExclusive failed: %v", err)
	}
	if waitsAfterRelease := stream.waitCount.Load(); waitsAfterRelease <= waitsAfterAcquire {
		t.Fatalf("ReleaseExclusive did not wait on WAL: count %d -> %d", waitsAfterAcquire, waitsAfterRelease)
	}

	// NotLeaderError wraps a WAL FailedPrecondition status; exclusiveHoldRPCError must map it
	// to retryable Unavailable so node daemons do not mistake leadership loss for a lost hold.
	notLeader := &walclient.NotLeaderError{
		Cause: status.Error(codes.FailedPrecondition, "writer is not the leader"),
	}
	if gotCode := status.Code(exclusiveHoldRPCError(notLeader)); gotCode != codes.Unavailable {
		t.Fatalf("exclusiveHoldRPCError(NotLeaderError) code = %v, want Unavailable", gotCode)
	}
}
