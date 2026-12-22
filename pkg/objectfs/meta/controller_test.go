// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package meta

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	pb "github.com/gke-labs/in-cluster-storage/pkg/api/objectfs/v1alpha1"
	walpb "github.com/gke-labs/in-cluster-storage/pkg/api/wal/v1alpha1"
	"github.com/gke-labs/in-cluster-storage/pkg/objectstore"
	"github.com/gke-labs/in-cluster-storage/pkg/objectstore/inmemorystorage"
	walclient "github.com/gke-labs/in-cluster-storage/pkg/wal/client"
	"github.com/gke-labs/in-cluster-storage/pkg/wal/streamserver/streamservertest"
	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

type fakeStarter struct {
	mu      sync.Mutex
	started []string
	queue   []VolumeControllerInfo
}

func (s *fakeStarter) StartController(ctx context.Context, volumeID string) (VolumeControllerInfo, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.started = append(s.started, volumeID)
	if len(s.queue) == 0 {
		return VolumeControllerInfo{}, fmt.Errorf("no controller queued for volume %q", volumeID)
	}
	info := s.queue[0]
	s.queue = s.queue[1:]
	return info, nil
}

func (s *fakeStarter) callCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.started)
}

type partitionableWalClient struct {
	walpb.StreamServerClient
	mu      sync.Mutex
	cut     bool
	cancels []context.CancelFunc
}

func (c *partitionableWalClient) Append(ctx context.Context, opts ...grpc.CallOption) (walpb.StreamServer_AppendClient, error) {
	c.mu.Lock()
	if c.cut {
		c.mu.Unlock()
		return nil, status.Error(codes.Unavailable, "network partitioned")
	}
	streamCtx, cancel := context.WithCancel(ctx)
	c.cancels = append(c.cancels, cancel)
	c.mu.Unlock()
	return c.StreamServerClient.Append(streamCtx, opts...)
}

func (c *partitionableWalClient) Cut() {
	c.mu.Lock()
	c.cut = true
	cancels := c.cancels
	c.cancels = nil
	c.mu.Unlock()
	for _, cancel := range cancels {
		cancel()
	}
}

func (c *partitionableWalClient) Restore() {
	c.mu.Lock()
	c.cut = false
	c.mu.Unlock()
}

func openMetaStream(ctx context.Context, t *testing.T, serverTest *streamservertest.BufferTest, grpcClient walpb.StreamServerClient) walclient.Stream {
	t.Helper()
	stream, err := walclient.Open(
		ctx, t.TempDir(), MetaStreamID, serverTest.Target,
		walclient.WithGRPCClient(grpcClient),
		walclient.WithDialOptions(serverTest.DialOpts...),
		walclient.WithoutFsync(),
		walclient.WithClientID(uuid.NewString()),
	)
	if err != nil {
		t.Fatalf("walclient.Open: %v", err)
	}
	return stream
}

func openMetaControllerWithClient(
	ctx context.Context,
	t *testing.T,
	serverTest *streamservertest.BufferTest,
	grpcClient walpb.StreamServerClient,
	clock Clock,
	starter ControllerStarter,
	leaseTTL time.Duration,
) (*Controller, func()) {
	t.Helper()
	stream := openMetaStream(ctx, t, serverTest, grpcClient)
	controller, err := New(ctx, Config{
		Stream:            stream,
		LeaseTTL:          leaseTTL,
		Clock:             clock,
		ControllerStarter: starter,
	})
	if err != nil {
		_ = stream.Close()
		t.Fatalf("meta.New: %v", err)
	}
	return controller, func() {
		if err := stream.Close(); err != nil {
			t.Errorf("stream.Close: %v", err)
		}
	}
}

func openMetaController(
	ctx context.Context,
	t *testing.T,
	serverTest *streamservertest.BufferTest,
	clock Clock,
	starter ControllerStarter,
	leaseTTL time.Duration,
) (*Controller, func()) {
	t.Helper()
	return openMetaControllerWithClient(ctx, t, serverTest, serverTest.Client, clock, starter, leaseTTL)
}

func assertStatusCode(t *testing.T, err error, expected codes.Code) {
	t.Helper()
	if err == nil {
		t.Fatalf("expected gRPC status %s, got nil", expected)
	}
	if actual := status.Code(err); actual != expected {
		t.Fatalf("expected gRPC status %s, got %s (%v)", expected, actual, err)
	}
}

func TestVolumeCataloguePersistsAcrossRestart(t *testing.T) {
	ctx := t.Context()
	serverTest, _ := streamservertest.Start(ctx, t)
	clock := streamservertest.NewFakeClock(time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC))

	controller, closeFirst := openMetaController(ctx, t, serverTest, clock, nil, 0)

	explicitStreamID := uuid.NewString()
	createdA, err := controller.CreateVolume(ctx, &pb.CreateVolumeRequest{
		VolumeId:           "vol-a",
		BlobDurability:     pb.BlobDurability_BLOB_DURABILITY_LOCAL,
		MetadataDurability: pb.MetadataDurability_OPERATION,
		WalDurability:      pb.WalDurability_WITNESS,
		ConsistencyMode:    pb.ConsistencyMode_CLOSE_TO_OPEN,
		SnapshotPolicy:     &pb.SnapshotPolicy{KeepLast: 7},
	})
	if err != nil {
		t.Fatalf("CreateVolume(vol-a): %v", err)
	}
	if _, err := uuid.Parse(createdA.GetVolume().GetStreamId()); err != nil {
		t.Fatalf("expected valid generated stream_id UUID, got %q: %v", createdA.GetVolume().GetStreamId(), err)
	}
	if createdA.GetVolume().GetDegraded() != nil {
		t.Fatalf("expected nil Degraded on created VolumeInfo, got %+v", createdA.GetVolume().GetDegraded())
	}

	_, err = controller.CreateVolume(ctx, &pb.CreateVolumeRequest{VolumeId: "vol-a"})
	assertStatusCode(t, err, codes.AlreadyExists)

	createdB, err := controller.CreateVolume(ctx, &pb.CreateVolumeRequest{
		VolumeId: "vol-b",
		StreamId: explicitStreamID,
	})
	if err != nil {
		t.Fatalf("CreateVolume(vol-b): %v", err)
	}
	if createdB.GetVolume().GetStreamId() != explicitStreamID {
		t.Fatalf("expected stream_id %q, got %q", explicitStreamID, createdB.GetVolume().GetStreamId())
	}

	clock.Advance(time.Minute)
	if _, err := controller.DeleteVolume(ctx, &pb.MetaDeleteVolumeRequest{VolumeId: "vol-b"}); err != nil {
		t.Fatalf("DeleteVolume(vol-b): %v", err)
	}

	_, err = controller.GetVolume(ctx, &pb.GetVolumeRequest{VolumeId: "vol-b"})
	assertStatusCode(t, err, codes.NotFound)

	deletedB, err := controller.GetVolume(ctx, &pb.GetVolumeRequest{VolumeId: "vol-b", IncludeDeleted: true})
	if err != nil || deletedB.GetVolume().GetDeletedAt() == nil {
		t.Fatalf("expected deleted vol-b with IncludeDeleted=true, got %v, err=%v", deletedB, err)
	}

	_, err = controller.CreateVolume(ctx, &pb.CreateVolumeRequest{VolumeId: "vol-b"})
	assertStatusCode(t, err, codes.FailedPrecondition)

	listed, err := controller.ListVolumes(ctx, &pb.MetaListVolumesRequest{})
	if err != nil {
		t.Fatalf("ListVolumes: %v", err)
	}
	if len(listed.GetVolumes()) != 1 || listed.GetVolumes()[0].GetVolumeId() != "vol-a" {
		t.Fatalf("expected only [vol-a], got %v", listed.GetVolumes())
	}

	// Restart meta controller with a fresh local directory.
	closeFirst()
	restarted, closeSecond := openMetaController(ctx, t, serverTest, clock, nil, 0)
	defer closeSecond()

	gotA, err := restarted.GetVolume(ctx, &pb.GetVolumeRequest{VolumeId: "vol-a"})
	if err != nil {
		t.Fatalf("restarted GetVolume(vol-a): %v", err)
	}
	if gotA.GetVolume().GetStreamId() != createdA.GetVolume().GetStreamId() ||
		gotA.GetVolume().GetBlobDurability() != pb.BlobDurability_BLOB_DURABILITY_LOCAL ||
		gotA.GetVolume().GetMetadataDurability() != pb.MetadataDurability_OPERATION ||
		gotA.GetVolume().GetWalDurability() != pb.WalDurability_WITNESS ||
		gotA.GetVolume().GetConsistencyMode() != pb.ConsistencyMode_CLOSE_TO_OPEN ||
		gotA.GetVolume().GetSnapshotPolicy().GetKeepLast() != 7 ||
		gotA.GetVolume().GetDegraded() != nil {
		t.Fatalf("restarted vol-a mismatch: %+v", gotA.GetVolume())
	}

	_, err = restarted.GetVolume(ctx, &pb.GetVolumeRequest{VolumeId: "vol-b"})
	assertStatusCode(t, err, codes.NotFound)

	listedAll, err := restarted.ListVolumes(ctx, &pb.MetaListVolumesRequest{IncludeDeleted: true})
	if err != nil {
		t.Fatalf("restarted ListVolumes(IncludeDeleted): %v", err)
	}
	if len(listedAll.GetVolumes()) != 2 {
		t.Fatalf("expected 2 total volumes after restart, got %d", len(listedAll.GetVolumes()))
	}

	if _, err := restarted.CreateVolume(ctx, &pb.CreateVolumeRequest{VolumeId: "vol-c"}); err != nil {
		t.Fatalf("CreateVolume(vol-c) after restart: %v", err)
	}
}

func TestPlacementAndBuddyPersistsAcrossRestart(t *testing.T) {
	ctx := t.Context()
	serverTest, _ := streamservertest.Start(ctx, t)
	clock := streamservertest.NewFakeClock(time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC))

	starter := &fakeStarter{
		queue: []VolumeControllerInfo{
			{ControllerID: "controller-a", Endpoint: "10.0.0.1:50051", NodeID: "node-a", MaxVolumes: 2},
			{ControllerID: "controller-c", Endpoint: "10.0.0.3:50051", NodeID: "node-c", MaxVolumes: 2},
		},
	}
	controller, closeFirst := openMetaController(ctx, t, serverTest, clock, starter, 0)

	for _, volumeID := range []string{"vol-1", "vol-2", "vol-3", "vol-4"} {
		if _, err := controller.CreateVolume(ctx, &pb.CreateVolumeRequest{VolumeId: volumeID}); err != nil {
			t.Fatalf("CreateVolume(%s): %v", volumeID, err)
		}
	}

	// Register one live controller on node-b with capacity 1.
	if _, err := controller.RegisterVolumeController(ctx, &pb.RegisterVolumeControllerRequest{
		ControllerId: "controller-b",
		Endpoint:     "10.0.0.2:50051",
		NodeId:       "node-b",
		MaxVolumes:   1,
	}); err != nil {
		t.Fatalf("RegisterVolumeController(controller-b): %v", err)
	}

	// vol-1 lands on registered controller-b (now at 1/1 capacity).
	resolved1, err := controller.ResolveVolume(ctx, &pb.ResolveVolumeRequest{VolumeId: "vol-1"})
	if err != nil {
		t.Fatalf("ResolveVolume(vol-1): %v", err)
	}
	if resolved1.GetAssignment().GetControllerId() != "controller-b" {
		t.Fatalf("expected vol-1 on controller-b, got %q", resolved1.GetAssignment().GetControllerId())
	}

	// vol-2 triggers ControllerStarter to start controller-a on node-a (capacity 2) and picks controller-b as buddy.
	resolved2, err := controller.ResolveVolume(ctx, &pb.ResolveVolumeRequest{VolumeId: "vol-2"})
	if err != nil {
		t.Fatalf("ResolveVolume(vol-2): %v", err)
	}
	if resolved2.GetAssignment().GetControllerId() != "controller-a" ||
		resolved2.GetAssignment().GetControllerEndpoint() != "10.0.0.1:50051" ||
		!slices.Equal(resolved2.GetAssignment().GetReplicationBuddies(), []string{"10.0.0.2:50051"}) {
		t.Fatalf("unexpected vol-2 assignment: %+v", resolved2.GetAssignment())
	}
	if starter.callCount() != 1 {
		t.Fatalf("expected 1 StartController call, got %d", starter.callCount())
	}

	// vol-3 shares controller-a (2/2 capacity) without starting another controller.
	resolved3, err := controller.ResolveVolume(ctx, &pb.ResolveVolumeRequest{VolumeId: "vol-3"})
	if err != nil {
		t.Fatalf("ResolveVolume(vol-3): %v", err)
	}
	if resolved3.GetAssignment().GetControllerId() != "controller-a" ||
		!slices.Equal(resolved3.GetAssignment().GetReplicationBuddies(), []string{"10.0.0.2:50051"}) {
		t.Fatalf("unexpected vol-3 assignment: %+v", resolved3.GetAssignment())
	}
	if starter.callCount() != 1 {
		t.Fatalf("expected StartController not to be called for vol-3, got %d calls", starter.callCount())
	}

	// Restart meta controller and re-register the two live controllers.
	closeFirst()
	restarted, closeSecond := openMetaController(ctx, t, serverTest, clock, starter, 0)

	for _, registration := range []*pb.RegisterVolumeControllerRequest{
		{ControllerId: "controller-a", Endpoint: "10.0.0.1:50051", NodeId: "node-a", MaxVolumes: 2},
		{ControllerId: "controller-b", Endpoint: "10.0.0.2:50051", NodeId: "node-b", MaxVolumes: 1},
	} {
		if _, err := restarted.RegisterVolumeController(ctx, registration); err != nil {
			t.Fatalf("RegisterVolumeController(%s): %v", registration.GetControllerId(), err)
		}
	}

	// Existing assignment and replication buddy survive restart.
	resolved2After, err := restarted.ResolveVolume(ctx, &pb.ResolveVolumeRequest{VolumeId: "vol-2"})
	if err != nil {
		t.Fatalf("restarted ResolveVolume(vol-2): %v", err)
	}
	if resolved2After.GetAssignment().GetControllerId() != "controller-a" ||
		!slices.Equal(resolved2After.GetAssignment().GetReplicationBuddies(), []string{"10.0.0.2:50051"}) {
		t.Fatalf("restarted vol-2 assignment mismatch: %+v", resolved2After.GetAssignment())
	}
	if starter.callCount() != 1 {
		t.Fatalf("expected no StartController call for existing assignment, got %d", starter.callCount())
	}

	// controller-a (2/2) and controller-b (1/1) are full from replayed assignments, so vol-4 starts controller-c.
	resolved4, err := restarted.ResolveVolume(ctx, &pb.ResolveVolumeRequest{VolumeId: "vol-4"})
	if err != nil {
		t.Fatalf("restarted ResolveVolume(vol-4): %v", err)
	}
	if resolved4.GetAssignment().GetControllerId() != "controller-c" || len(resolved4.GetAssignment().GetReplicationBuddies()) != 1 {
		t.Fatalf("unexpected vol-4 assignment: %+v", resolved4.GetAssignment())
	}
	if starter.callCount() != 2 {
		t.Fatalf("expected 2 StartController calls, got %d", starter.callCount())
	}

	// Restart again without re-registering controller-b: vol-1 must be reassigned to a live controller with capacity (controller-c).
	closeSecond()
	restartedThird, closeThird := openMetaController(ctx, t, serverTest, clock, starter, 0)
	defer closeThird()
	if _, err := restartedThird.RegisterVolumeController(ctx, &pb.RegisterVolumeControllerRequest{
		ControllerId: "controller-c",
		Endpoint:     "10.0.0.3:50051",
		NodeId:       "node-c",
		MaxVolumes:   2,
	}); err != nil {
		t.Fatalf("RegisterVolumeController(controller-c): %v", err)
	}
	reassigned1, err := restartedThird.ResolveVolume(ctx, &pb.ResolveVolumeRequest{VolumeId: "vol-1"})
	if err != nil {
		t.Fatalf("ResolveVolume(vol-1) after controller-b absent: %v", err)
	}
	if reassigned1.GetAssignment().GetControllerId() != "controller-c" {
		t.Fatalf("expected vol-1 reassigned to controller-c, got %q", reassigned1.GetAssignment().GetControllerId())
	}
}

func TestLeasesAcrossRestart(t *testing.T) {
	ctx := t.Context()
	serverTest, _ := streamservertest.Start(ctx, t)
	clock := streamservertest.NewFakeClock(time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC))
	leaseTTL := 30 * time.Second

	controller, closeFirst := openMetaController(ctx, t, serverTest, clock, nil, leaseTTL)

	// Initial acquire issues a fresh non-empty lease_id.
	acquired1, err := controller.AcquireLease(ctx, &pb.AcquireLeaseRequest{
		VolumeId:      "vol-1",
		Name:          "exclusive",
		HolderNodeId:  "node-1",
		HolderMountId: "mount-1",
	})
	if err != nil {
		t.Fatalf("AcquireLease(1): %v", err)
	}
	leaseID1 := acquired1.GetLease().GetLeaseId()
	if leaseID1 == "" {
		t.Fatalf("expected non-empty lease_id on initial acquire")
	}
	if !acquired1.GetLease().GetLeaseExpiry().AsTime().Equal(clock.Now().Add(leaseTTL)) {
		t.Fatalf("unexpected initial lease_expiry: %v", acquired1.GetLease().GetLeaseExpiry().AsTime())
	}

	// Idempotent re-acquire by same holder extends TTL while preserving lease_id.
	clock.Advance(10 * time.Second)
	reacquired, err := controller.AcquireLease(ctx, &pb.AcquireLeaseRequest{
		VolumeId:      "vol-1",
		Name:          "exclusive",
		HolderNodeId:  "node-1",
		HolderMountId: "mount-1",
	})
	if err != nil {
		t.Fatalf("idempotent AcquireLease: %v", err)
	}
	if reacquired.GetLease().GetLeaseId() != leaseID1 {
		t.Fatalf("expected lease_id %q on idempotent re-acquire, got %q", leaseID1, reacquired.GetLease().GetLeaseId())
	}
	if !reacquired.GetLease().GetLeaseExpiry().AsTime().Equal(clock.Now().Add(leaseTTL)) {
		t.Fatalf("expected extended lease_expiry %v, got %v", clock.Now().Add(leaseTTL), reacquired.GetLease().GetLeaseExpiry().AsTime())
	}

	// Competing holder is rejected while lease is active.
	_, err = controller.AcquireLease(ctx, &pb.AcquireLeaseRequest{
		VolumeId:      "vol-1",
		Name:          "exclusive",
		HolderNodeId:  "node-2",
		HolderMountId: "mount-2",
	})
	assertStatusCode(t, err, codes.Aborted)

	// Renew with matching holder and lease_id succeeds; empty lease_id, wrong holder, or wrong lease_id fails.
	clock.Advance(10 * time.Second)
	renewed, err := controller.RenewLease(ctx, &pb.RenewLeaseRequest{
		VolumeId:      "vol-1",
		Name:          "exclusive",
		HolderNodeId:  "node-1",
		HolderMountId: "mount-1",
		LeaseId:       leaseID1,
	})
	if err != nil || renewed.GetLease().GetLeaseId() != leaseID1 {
		t.Fatalf("RenewLease(leaseID1): %v, err=%v", renewed, err)
	}
	_, err = controller.RenewLease(ctx, &pb.RenewLeaseRequest{
		VolumeId:      "vol-1",
		Name:          "exclusive",
		HolderNodeId:  "node-1",
		HolderMountId: "mount-1",
	})
	assertStatusCode(t, err, codes.InvalidArgument)
	_, err = controller.RenewLease(ctx, &pb.RenewLeaseRequest{
		VolumeId:      "vol-1",
		Name:          "exclusive",
		HolderNodeId:  "node-2",
		HolderMountId: "mount-2",
		LeaseId:       leaseID1,
	})
	assertStatusCode(t, err, codes.FailedPrecondition)
	_, err = controller.RenewLease(ctx, &pb.RenewLeaseRequest{
		VolumeId:      "vol-1",
		Name:          "exclusive",
		HolderNodeId:  "node-1",
		HolderMountId: "mount-1",
		LeaseId:       "wrong-lease-id",
	})
	assertStatusCode(t, err, codes.FailedPrecondition)

	// Restart meta controller: active lease gets one fresh TTL window from startup,
	// and persisted row never stores lease_expiry.
	closeFirst()
	clock.Advance(5 * time.Second)
	restarted, closeSecond := openMetaController(ctx, t, serverTest, clock, nil, leaseTTL)

	storedLease := getRow[*pb.VolumeLease](restarted.store, volumeLeaseTableName, pb.VolumeLeaseKey("vol-1", "exclusive"))
	if storedLease == nil || storedLease.GetLeaseExpiry() != nil {
		t.Fatalf("expected persisted lease with nil lease_expiry, got %+v", storedLease)
	}
	gotLease, err := restarted.GetLease(ctx, &pb.GetLeaseRequest{VolumeId: "vol-1", Name: "exclusive"})
	if err != nil || gotLease.GetLease().GetLeaseId() != leaseID1 || !gotLease.GetLease().GetLeaseExpiry().AsTime().Equal(clock.Now().Add(leaseTTL)) {
		t.Fatalf("unexpected GetLease after restart: %+v, err=%v", gotLease, err)
	}

	// Competing holder is still blocked during the startup TTL window.
	clock.Advance(20 * time.Second)
	_, err = restarted.AcquireLease(ctx, &pb.AcquireLeaseRequest{
		VolumeId:      "vol-1",
		Name:          "exclusive",
		HolderNodeId:  "node-2",
		HolderMountId: "mount-2",
	})
	assertStatusCode(t, err, codes.Aborted)

	// Expire the lease: while nobody else has acquired or released it, the current holder can still
	// extend with the same lease_id. Once expired again without renewal, node-2 takes over with a fresh lease_id.
	clock.Advance(11 * time.Second)
	renewedAfterLapse, err := restarted.RenewLease(ctx, &pb.RenewLeaseRequest{
		VolumeId:      "vol-1",
		Name:          "exclusive",
		HolderNodeId:  "node-1",
		HolderMountId: "mount-1",
		LeaseId:       leaseID1,
	})
	if err != nil || renewedAfterLapse.GetLease().GetLeaseId() != leaseID1 {
		t.Fatalf("RenewLease after TTL lapse: %+v, err=%v", renewedAfterLapse, err)
	}

	clock.Advance(leaseTTL + time.Second)
	takeover, err := restarted.AcquireLease(ctx, &pb.AcquireLeaseRequest{
		VolumeId:      "vol-1",
		Name:          "exclusive",
		HolderNodeId:  "node-2",
		HolderMountId: "mount-2",
	})
	if err != nil {
		t.Fatalf("takeover AcquireLease: %v", err)
	}
	leaseID2 := takeover.GetLease().GetLeaseId()
	if leaseID2 == "" || leaseID2 == leaseID1 {
		t.Fatalf("expected fresh lease_id distinct from %q on takeover, got %q", leaseID1, leaseID2)
	}

	// Stale holder cannot renew or release after takeover.
	_, err = restarted.RenewLease(ctx, &pb.RenewLeaseRequest{
		VolumeId:      "vol-1",
		Name:          "exclusive",
		HolderNodeId:  "node-1",
		HolderMountId: "mount-1",
		LeaseId:       leaseID1,
	})
	assertStatusCode(t, err, codes.FailedPrecondition)
	_, err = restarted.ReleaseLease(ctx, &pb.ReleaseLeaseRequest{
		VolumeId:      "vol-1",
		Name:          "exclusive",
		HolderNodeId:  "node-1",
		HolderMountId: "mount-1",
		LeaseId:       leaseID1,
	})
	assertStatusCode(t, err, codes.FailedPrecondition)

	// Current holder releases durably by deleting the row; subsequent RenewLease and ReleaseLease fail.
	if _, err := restarted.ReleaseLease(ctx, &pb.ReleaseLeaseRequest{
		VolumeId:      "vol-1",
		Name:          "exclusive",
		HolderNodeId:  "node-2",
		HolderMountId: "mount-2",
		LeaseId:       leaseID2,
	}); err != nil {
		t.Fatalf("ReleaseLease(leaseID2): %v", err)
	}
	if deletedRow := getRow[*pb.VolumeLease](restarted.store, volumeLeaseTableName, pb.VolumeLeaseKey("vol-1", "exclusive")); deletedRow != nil {
		t.Fatalf("expected VolumeLease row to be deleted on release, got %+v", deletedRow)
	}
	_, err = restarted.RenewLease(ctx, &pb.RenewLeaseRequest{
		VolumeId:      "vol-1",
		Name:          "exclusive",
		HolderNodeId:  "node-2",
		HolderMountId: "mount-2",
		LeaseId:       leaseID2,
	})
	assertStatusCode(t, err, codes.FailedPrecondition)

	// Restart again: deleted lease stays absent and next acquire issues another fresh lease_id.
	closeSecond()
	restartedAgain, closeThird := openMetaController(ctx, t, serverTest, clock, nil, leaseTTL)
	defer closeThird()

	if deletedRow := getRow[*pb.VolumeLease](restartedAgain.store, volumeLeaseTableName, pb.VolumeLeaseKey("vol-1", "exclusive")); deletedRow != nil {
		t.Fatalf("expected VolumeLease row to remain deleted after restart, got %+v", deletedRow)
	}
	emptyLease, err := restartedAgain.GetLease(ctx, &pb.GetLeaseRequest{VolumeId: "vol-1", Name: "exclusive"})
	if err != nil || emptyLease.GetLease() != nil {
		t.Fatalf("expected no active lease after release+restart, got %+v, err=%v", emptyLease, err)
	}
	acquired3, err := restartedAgain.AcquireLease(ctx, &pb.AcquireLeaseRequest{
		VolumeId:      "vol-1",
		Name:          "exclusive",
		HolderNodeId:  "node-3",
		HolderMountId: "mount-3",
	})
	if err != nil {
		t.Fatalf("AcquireLease(3) after release+restart: %v", err)
	}
	leaseID3 := acquired3.GetLease().GetLeaseId()
	if leaseID3 == "" || leaseID3 == leaseID1 || leaseID3 == leaseID2 {
		t.Fatalf("expected fresh lease_id after release+restart, got %q (previous: %q, %q)", leaseID3, leaseID1, leaseID2)
	}
}

func TestLostLeadershipRejectsStaleCalls(t *testing.T) {
	ctx := t.Context()
	const writerLockGrace = 5 * time.Second
	clock := streamservertest.NewFakeClock(time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC))
	serverTest, _ := streamservertest.Start(ctx, t,
		streamservertest.WithWriterLockGrace(writerLockGrace),
		streamservertest.WithClock(clock),
	)

	clientA := &partitionableWalClient{StreamServerClient: serverTest.Client}
	controllerA, closeA := openMetaControllerWithClient(ctx, t, serverTest, clientA, clock, nil, 0)
	defer closeA()

	if controllerA.LostLeadership() {
		t.Fatalf("expected controllerA to hold leadership initially")
	}
	if _, err := controllerA.CreateVolume(ctx, &pb.CreateVolumeRequest{VolumeId: "vol-1"}); err != nil {
		t.Fatalf("controllerA CreateVolume(vol-1): %v", err)
	}
	if _, err := controllerA.RegisterVolumeController(ctx, &pb.RegisterVolumeControllerRequest{
		ControllerId: "controller-1",
		Endpoint:     "10.0.0.1:50051",
		NodeId:       "node-1",
		MaxVolumes:   2,
	}); err != nil {
		t.Fatalf("controllerA RegisterVolumeController: %v", err)
	}
	if _, err := controllerA.ResolveVolume(ctx, &pb.ResolveVolumeRequest{VolumeId: "vol-1"}); err != nil {
		t.Fatalf("controllerA ResolveVolume: %v", err)
	}
	if _, err := controllerA.AcquireLease(ctx, &pb.AcquireLeaseRequest{
		VolumeId:      "vol-1",
		Name:          "exclusive",
		HolderNodeId:  "node-1",
		HolderMountId: "mount-1",
	}); err != nil {
		t.Fatalf("controllerA AcquireLease: %v", err)
	}

	// Partition controllerA so a second meta controller takes over the meta stream after grace expiry.
	clientA.Cut()
	var streamB walclient.Stream
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); {
		clock.Advance(writerLockGrace)
		candidateStream, err := walclient.Open(
			ctx,
			t.TempDir(),
			MetaStreamID,
			serverTest.Target,
			walclient.WithGRPCClient(serverTest.Client),
			walclient.WithDialOptions(serverTest.DialOpts...),
			walclient.WithoutFsync(),
			walclient.WithClientID("meta-controller-b"),
		)
		if err == nil {
			streamB = candidateStream
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if streamB == nil {
		t.Fatalf("expected second meta controller to take over the meta stream")
	}
	defer func() {
		if err := streamB.Close(); err != nil {
			t.Errorf("streamB.Close: %v", err)
		}
	}()

	controllerB, err := New(ctx, Config{Stream: streamB, Clock: clock})
	if err != nil {
		t.Fatalf("meta.New(controllerB): %v", err)
	}
	if _, err := controllerB.CreateVolume(ctx, &pb.CreateVolumeRequest{VolumeId: "vol-2"}); err != nil {
		t.Fatalf("controllerB CreateVolume(vol-2): %v", err)
	}

	// Restore controllerA's connection so it learns it lost leadership.
	clientA.Restore()
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); {
		if controllerA.LostLeadership() {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !controllerA.LostLeadership() {
		t.Fatalf("expected controllerA.LostLeadership() to report true after controllerB takeover")
	}

	// Every read and mutation on superseded controllerA must fail with Unavailable.
	_, err = controllerA.GetVolume(ctx, &pb.GetVolumeRequest{VolumeId: "vol-1"})
	assertStatusCode(t, err, codes.Unavailable)
	_, err = controllerA.ListVolumes(ctx, &pb.MetaListVolumesRequest{})
	assertStatusCode(t, err, codes.Unavailable)
	_, err = controllerA.CreateVolume(ctx, &pb.CreateVolumeRequest{VolumeId: "vol-3"})
	assertStatusCode(t, err, codes.Unavailable)
	_, err = controllerA.UpdateVolume(ctx, "vol-1", func(*pb.VolumeInfo) (bool, error) { return false, nil })
	assertStatusCode(t, err, codes.Unavailable)
	_, err = controllerA.DeleteVolume(ctx, &pb.MetaDeleteVolumeRequest{VolumeId: "vol-1"})
	assertStatusCode(t, err, codes.Unavailable)
	_, err = controllerA.RegisterVolumeController(ctx, &pb.RegisterVolumeControllerRequest{
		ControllerId: "controller-2",
		Endpoint:     "10.0.0.2:50051",
	})
	assertStatusCode(t, err, codes.Unavailable)
	_, err = controllerA.ResolveVolume(ctx, &pb.ResolveVolumeRequest{VolumeId: "vol-1"})
	assertStatusCode(t, err, codes.Unavailable)
	_, err = controllerA.GetLease(ctx, &pb.GetLeaseRequest{VolumeId: "vol-1", Name: "exclusive"})
	assertStatusCode(t, err, codes.Unavailable)
	_, err = controllerA.AcquireLease(ctx, &pb.AcquireLeaseRequest{
		VolumeId:      "vol-1",
		Name:          "exclusive",
		HolderNodeId:  "node-1",
		HolderMountId: "mount-1",
	})
	assertStatusCode(t, err, codes.Unavailable)
	_, err = controllerA.RenewLease(ctx, &pb.RenewLeaseRequest{
		VolumeId:      "vol-1",
		Name:          "exclusive",
		HolderNodeId:  "node-1",
		HolderMountId: "mount-1",
		LeaseId:       "lease-1",
	})
	assertStatusCode(t, err, codes.Unavailable)
	_, err = controllerA.ReleaseLease(ctx, &pb.ReleaseLeaseRequest{
		VolumeId:      "vol-1",
		Name:          "exclusive",
		HolderNodeId:  "node-1",
		HolderMountId: "mount-1",
		LeaseId:       "lease-1",
	})
	assertStatusCode(t, err, codes.Unavailable)
	_, _, err = controllerA.Snapshot(ctx)
	assertStatusCode(t, err, codes.Unavailable)
}

func TestUpdateVolume(t *testing.T) {
	ctx := t.Context()
	serverTest, _ := streamservertest.Start(ctx, t)
	clock := streamservertest.NewFakeClock(time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC))

	controller, closeFirst := openMetaController(ctx, t, serverTest, clock, nil, 0)

	// Error from mutate on a non-existent volume must not persist a row.
	_, err := controller.UpdateVolume(ctx, "vol-aborted", func(*pb.VolumeInfo) (bool, error) {
		return true, status.Error(codes.FailedPrecondition, "rejected")
	})
	assertStatusCode(t, err, codes.FailedPrecondition)
	_, err = controller.GetVolume(ctx, &pb.GetVolumeRequest{VolumeId: "vol-aborted", IncludeDeleted: true})
	assertStatusCode(t, err, codes.NotFound)

	// First UpdateVolume initializes VolumeId, StreamId, CreatedAt and persists even when changed=false.
	created, err := controller.UpdateVolume(ctx, "vol-1", func(info *pb.VolumeInfo) (bool, error) {
		info.Degraded = &pb.Degraded{Code: pb.Degraded_WAL_STREAM_DEGRADED, Message: "transient"}
		return false, nil
	})
	if err != nil {
		t.Fatalf("UpdateVolume create: %v", err)
	}
	if created.GetVolumeId() != "vol-1" || created.GetCreatedAt() == nil || created.GetDegraded() != nil {
		t.Fatalf("unexpected created VolumeInfo: %+v", created)
	}
	if _, err := uuid.Parse(created.GetStreamId()); err != nil {
		t.Fatalf("expected valid stream_id UUID, got %q: %v", created.GetStreamId(), err)
	}

	// Mutating settings persists changes, preserves StreamId/CreatedAt, and strips Degraded.
	updated, err := controller.UpdateVolume(ctx, "vol-1", func(info *pb.VolumeInfo) (bool, error) {
		info.SnapshotPolicy = &pb.SnapshotPolicy{KeepLast: 14}
		info.ConsistencyMode = pb.ConsistencyMode_CLOSE_TO_OPEN
		info.Degraded = &pb.Degraded{Code: pb.Degraded_WAL_STREAM_DEGRADED, Message: "transient"}
		return true, nil
	})
	if err != nil {
		t.Fatalf("UpdateVolume mutate: %v", err)
	}
	if updated.GetStreamId() != created.GetStreamId() || updated.GetSnapshotPolicy().GetKeepLast() != 14 ||
		updated.GetConsistencyMode() != pb.ConsistencyMode_CLOSE_TO_OPEN || updated.GetDegraded() != nil {
		t.Fatalf("unexpected updated VolumeInfo: %+v", updated)
	}

	// Re-open on a fresh meta controller and verify durability.
	closeFirst()
	restarted, closeSecond := openMetaController(ctx, t, serverTest, clock, nil, 0)
	defer closeSecond()

	got, err := restarted.GetVolume(ctx, &pb.GetVolumeRequest{VolumeId: "vol-1"})
	if err != nil {
		t.Fatalf("restarted GetVolume: %v", err)
	}
	if got.GetVolume().GetStreamId() != created.GetStreamId() || got.GetVolume().GetSnapshotPolicy().GetKeepLast() != 14 ||
		got.GetVolume().GetConsistencyMode() != pb.ConsistencyMode_CLOSE_TO_OPEN || got.GetVolume().GetDegraded() != nil {
		t.Fatalf("restarted VolumeInfo mismatch: %+v", got.GetVolume())
	}
}

func assertLeaseLost(t *testing.T, err error, wantVolumeID, wantPresented, wantCurrent, wantHolderNodeID string) {
	t.Helper()
	assertStatusCode(t, err, codes.FailedPrecondition)
	statusValue := status.Convert(err)
	for _, detail := range statusValue.Details() {
		if lost, ok := detail.(*pb.LeaseLost); ok {
			if lost.GetVolumeId() != wantVolumeID ||
				lost.GetPresentedLeaseId() != wantPresented ||
				lost.GetCurrentLeaseId() != wantCurrent ||
				lost.GetHolderNodeId() != wantHolderNodeID {
				t.Fatalf("LeaseLost = %+v, want {volume=%q presented=%q current=%q holder=%q}",
					lost, wantVolumeID, wantPresented, wantCurrent, wantHolderNodeID)
			}
			return
		}
	}
	t.Fatalf("expected *pb.LeaseLost status detail, got status %v (details=%v)", statusValue, statusValue.Details())
}

func TestWithExclusiveLeaseCheckAndLeaseLostDetails(t *testing.T) {
	ctx := t.Context()
	serverTest, _ := streamservertest.Start(ctx, t)
	clock := streamservertest.NewFakeClock(time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC))
	leaseTTL := 30 * time.Second

	controller, closeController := openMetaController(ctx, t, serverTest, clock, nil, leaseTTL)
	defer closeController()

	noop := func() error { return nil }
	if err := controller.WithExclusiveLeaseCheck(ctx, "vol-1", "", noop); err != nil {
		t.Fatalf("unheld WithExclusiveLeaseCheck(\"\"): %v", err)
	}
	err := controller.WithExclusiveLeaseCheck(ctx, "vol-1", "stale-lease", func() error {
		t.Fatal("action must not run on lease_id mismatch")
		return nil
	})
	assertLeaseLost(t, err, "vol-1", "stale-lease", "", "")

	acquired1, err := controller.AcquireLease(ctx, &pb.AcquireLeaseRequest{
		VolumeId: "vol-1", Name: ExclusiveLeaseName, HolderNodeId: "node-1", HolderMountId: "mount-1",
	})
	leaseID1 := acquired1.GetLease().GetLeaseId()
	if err != nil || leaseID1 == "" {
		t.Fatalf("AcquireLease(1): %+v, err=%v", acquired1, err)
	}
	if err := controller.WithExclusiveLeaseCheck(ctx, "vol-1", leaseID1, noop); err != nil {
		t.Fatalf("held WithExclusiveLeaseCheck(leaseID1): %v", err)
	}
	assertLeaseLost(t, controller.WithExclusiveLeaseCheck(ctx, "vol-1", "", noop), "vol-1", "", leaseID1, "node-1")
	assertLeaseLost(t, controller.WithExclusiveLeaseCheck(ctx, "vol-1", "wrong-lease", noop), "vol-1", "wrong-lease", leaseID1, "node-1")

	_, err = controller.RenewLease(ctx, &pb.RenewLeaseRequest{VolumeId: "vol-1", Name: ExclusiveLeaseName, HolderNodeId: "node-1", HolderMountId: "mount-1", LeaseId: "wrong-lease"})
	assertLeaseLost(t, err, "vol-1", "wrong-lease", leaseID1, "node-1")
	_, err = controller.ReleaseLease(ctx, &pb.ReleaseLeaseRequest{VolumeId: "vol-1", Name: ExclusiveLeaseName, HolderNodeId: "node-1", HolderMountId: "mount-1", LeaseId: "wrong-lease"})
	assertLeaseLost(t, err, "vol-1", "wrong-lease", leaseID1, "node-1")

	clock.Advance(leaseTTL + time.Second)
	acquired2, err := controller.AcquireLease(ctx, &pb.AcquireLeaseRequest{
		VolumeId: "vol-1", Name: ExclusiveLeaseName, HolderNodeId: "node-2", HolderMountId: "mount-2",
	})
	leaseID2 := acquired2.GetLease().GetLeaseId()
	if err != nil || leaseID2 == "" || leaseID2 == leaseID1 {
		t.Fatalf("AcquireLease(2): %+v, err=%v", acquired2, err)
	}
	if _, err := controller.ReleaseLease(ctx, &pb.ReleaseLeaseRequest{
		VolumeId: "vol-1", Name: ExclusiveLeaseName, HolderNodeId: "node-2", HolderMountId: "mount-2", LeaseId: leaseID2,
	}); err != nil {
		t.Fatalf("ReleaseLease(leaseID2): %v", err)
	}
	if err := controller.WithExclusiveLeaseCheck(ctx, "vol-1", "", noop); err != nil {
		t.Fatalf("released WithExclusiveLeaseCheck(\"\"): %v", err)
	}
	assertLeaseLost(t, controller.WithExclusiveLeaseCheck(ctx, "vol-1", leaseID1, noop), "vol-1", leaseID1, "", "")
	_, err = controller.RenewLease(ctx, &pb.RenewLeaseRequest{VolumeId: "vol-1", Name: ExclusiveLeaseName, HolderNodeId: "node-1", HolderMountId: "mount-1", LeaseId: leaseID1})
	assertLeaseLost(t, err, "vol-1", leaseID1, "", "")
	_, err = controller.ReleaseLease(ctx, &pb.ReleaseLeaseRequest{VolumeId: "vol-1", Name: ExclusiveLeaseName, HolderNodeId: "node-1", HolderMountId: "mount-1", LeaseId: leaseID1})
	assertLeaseLost(t, err, "vol-1", leaseID1, "", "")
}

func TestWithExclusiveLeaseCheck_SerializesTakeoverAgainstInFlightMutation(t *testing.T) {
	ctx := t.Context()
	serverTest, _ := streamservertest.Start(ctx, t)
	clock := streamservertest.NewFakeClock(time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC))
	leaseTTL := 30 * time.Second

	controller, closeController := openMetaController(ctx, t, serverTest, clock, nil, leaseTTL)
	defer closeController()

	acquired1, err := controller.AcquireLease(ctx, &pb.AcquireLeaseRequest{
		VolumeId: "vol-1", Name: ExclusiveLeaseName, HolderNodeId: "node-1", HolderMountId: "mount-1",
	})
	if err != nil {
		t.Fatalf("AcquireLease(1): %v", err)
	}
	leaseID1 := acquired1.GetLease().GetLeaseId()

	// In-flight mutation holds RLock; takeover AcquireLease must wait until it completes before returning a fresh lease_id.
	clock.Advance(leaseTTL + time.Second)
	inFlightEntered := make(chan struct{})
	releaseInFlight := make(chan struct{})
	inFlightDone := make(chan error, 1)
	go func() {
		inFlightDone <- controller.WithExclusiveLeaseCheck(ctx, "vol-1", leaseID1, func() error {
			close(inFlightEntered)
			<-releaseInFlight
			return nil
		})
	}()
	<-inFlightEntered

	takeoverDone := make(chan string, 1)
	go func() {
		response, acquireErr := controller.AcquireLease(ctx, &pb.AcquireLeaseRequest{
			VolumeId: "vol-1", Name: ExclusiveLeaseName, HolderNodeId: "node-2", HolderMountId: "mount-2",
		})
		if acquireErr != nil {
			t.Errorf("takeover AcquireLease: %v", acquireErr)
			takeoverDone <- ""
			return
		}
		takeoverDone <- response.GetLease().GetLeaseId()
	}()

	// Unrelated volume must not be blocked by vol-1's exclusive lock.
	if err := controller.WithExclusiveLeaseCheck(ctx, "vol-2", "", func() error { return nil }); err != nil {
		t.Fatalf("unrelated volume blocked: %v", err)
	}
	select {
	case leaseID := <-takeoverDone:
		t.Fatalf("AcquireLease completed (lease=%q) while in-flight mutation was still running", leaseID)
	case <-time.After(30 * time.Millisecond):
	}

	close(releaseInFlight)
	if err := <-inFlightDone; err != nil {
		t.Fatalf("in-flight mutation failed: %v", err)
	}
	if leaseID2 := <-takeoverDone; leaseID2 == "" || leaseID2 == leaseID1 {
		t.Fatalf("expected fresh takeover lease_id distinct from %q, got %q", leaseID1, leaseID2)
	}
}

type tailTrackingStream struct {
	walclient.Stream
	tailCalls         int
	tailFromSequence  uint64
	replayedSequences []uint64
}

func (s *tailTrackingStream) Tail(ctx context.Context, fromSequence uint64) (iter.Seq2[uint64, []byte], error) {
	s.tailCalls++
	s.tailFromSequence = fromSequence
	upstream, err := s.Stream.Tail(ctx, fromSequence)
	if err != nil {
		return nil, err
	}
	return func(yield func(uint64, []byte) bool) {
		for sequence, payload := range upstream {
			s.replayedSequences = append(s.replayedSequences, sequence)
			if !yield(sequence, payload) {
				return
			}
		}
	}, nil
}

func TestSnapshotAndRestoreReplaysOnlyPostSnapshotRecords(t *testing.T) {
	ctx := t.Context()
	backend := inmemorystorage.New()
	serverTest, _ := streamservertest.Start(ctx, t, streamservertest.WithBackend(backend))
	clock := streamservertest.NewFakeClock(time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC))

	assertNoOp := func(label string, controller *Controller) {
		t.Helper()
		if location, position, err := controller.Snapshot(ctx); err != nil || location != "" || position != 0 {
			t.Fatalf("%s Snapshot = (%q, %d, %v), want (\"\", 0, nil)", label, location, position, err)
		}
	}
	must := func(label string, err error) {
		t.Helper()
		if err != nil {
			t.Fatalf("%s: %v", label, err)
		}
	}
	registration := &pb.RegisterVolumeControllerRequest{
		ControllerId: "controller-1", Endpoint: "10.0.0.1:50051", NodeId: "node-1", MaxVolumes: 4,
	}

	nilBackendController, closeNil := openMetaController(ctx, t, serverTest, clock, nil, 0)
	assertNoOp("nil-backend", nilBackendController)
	closeNil()

	stream1 := openMetaStream(ctx, t, serverTest, serverTest.Client)
	controller1, err := New(ctx, Config{Stream: stream1, Backend: backend, Clock: clock})
	if err != nil {
		if closeErr := stream1.Close(); closeErr != nil {
			t.Errorf("stream1.Close: %v", closeErr)
		}
		t.Fatalf("meta.New(1): %v", err)
	}
	assertNoOp("empty", controller1)

	_, err = controller1.CreateVolume(ctx, &pb.CreateVolumeRequest{VolumeId: "vol-1"})
	must("CreateVolume vol-1", err)
	_, err = controller1.CreateVolume(ctx, &pb.CreateVolumeRequest{VolumeId: "vol-2"})
	must("CreateVolume vol-2", err)
	_, err = controller1.RegisterVolumeController(ctx, registration)
	must("RegisterVolumeController", err)
	_, err = controller1.ResolveVolume(ctx, &pb.ResolveVolumeRequest{VolumeId: "vol-1"})
	must("ResolveVolume vol-1", err)
	lease1, err := controller1.AcquireLease(ctx, &pb.AcquireLeaseRequest{
		VolumeId: "vol-1", Name: ExclusiveLeaseName, HolderNodeId: "node-1", HolderMountId: "mount-1",
	})
	must("AcquireLease vol-1", err)

	location1, snapshotPosition1, err := controller1.Snapshot(ctx)
	if err != nil || location1 == "" || snapshotPosition1 == 0 {
		t.Fatalf("Snapshot(1) = (%q, %d, %v), want non-empty location and position > 0", location1, snapshotPosition1, err)
	}
	assertNoOp("unchanged", controller1)

	_, err = controller1.CreateVolume(ctx, &pb.CreateVolumeRequest{VolumeId: "vol-3"})
	must("CreateVolume vol-3", err)
	_, err = controller1.DeleteVolume(ctx, &pb.MetaDeleteVolumeRequest{VolumeId: "vol-2"})
	must("DeleteVolume vol-2", err)
	_, err = controller1.ResolveVolume(ctx, &pb.ResolveVolumeRequest{VolumeId: "vol-3"})
	must("ResolveVolume vol-3", err)
	lease3, err := controller1.AcquireLease(ctx, &pb.AcquireLeaseRequest{
		VolumeId: "vol-3", Name: ExclusiveLeaseName, HolderNodeId: "node-3", HolderMountId: "mount-3",
	})
	must("AcquireLease vol-3", err)
	must("stream1.Close", stream1.Close())

	trackedStream := &tailTrackingStream{Stream: openMetaStream(ctx, t, serverTest, serverTest.Client)}
	t.Cleanup(func() { must("trackedStream.Close", trackedStream.Close()) })
	controller2, err := New(ctx, Config{Stream: trackedStream, Backend: backend, Clock: clock})
	must("meta.New(2)", err)
	if trackedStream.tailCalls != 1 || trackedStream.tailFromSequence != snapshotPosition1 ||
		len(trackedStream.replayedSequences) == 0 || trackedStream.replayedSequences[0] != snapshotPosition1+1 {
		t.Fatalf("Tail = calls:%d from:%d seqs:%v, want 1 call from %d starting at %d",
			trackedStream.tailCalls, trackedStream.tailFromSequence, trackedStream.replayedSequences, snapshotPosition1, snapshotPosition1+1)
	}

	_, err = controller2.RegisterVolumeController(ctx, registration)
	must("restarted RegisterVolumeController", err)
	_, err = controller2.GetVolume(ctx, &pb.GetVolumeRequest{VolumeId: "vol-2"})
	assertStatusCode(t, err, codes.NotFound)
	for volumeID, wantLease := range map[string]*pb.VolumeLease{"vol-1": lease1.GetLease(), "vol-3": lease3.GetLease()} {
		_, err = controller2.GetVolume(ctx, &pb.GetVolumeRequest{VolumeId: volumeID})
		must("GetVolume "+volumeID, err)
		resolved, resolveErr := controller2.ResolveVolume(ctx, &pb.ResolveVolumeRequest{VolumeId: volumeID})
		if resolveErr != nil || resolved.GetAssignment().GetControllerId() != "controller-1" {
			t.Fatalf("ResolveVolume(%s) = %+v, err=%v", volumeID, resolved, resolveErr)
		}
		gotLease, leaseErr := controller2.GetLease(ctx, &pb.GetLeaseRequest{VolumeId: volumeID, Name: ExclusiveLeaseName})
		if leaseErr != nil || gotLease.GetLease().GetLeaseId() != wantLease.GetLeaseId() || gotLease.GetLease().GetHolderNodeId() != wantLease.GetHolderNodeId() {
			t.Fatalf("GetLease(%s) = %+v, err=%v, want %+v", volumeID, gotLease, leaseErr, wantLease)
		}
	}

	if location2, snapshotPosition2, err := controller2.Snapshot(ctx); err != nil || location2 == "" || snapshotPosition2 <= snapshotPosition1 {
		t.Fatalf("Snapshot(2) = (%q, %d, %v), want position > %d", location2, snapshotPosition2, err, snapshotPosition1)
	}
	assertNoOp("second Snapshot(2)", controller2)
}

type failingTrimStream struct {
	walclient.Stream
	trimCalls int
	trimErr   error
}

func (s *failingTrimStream) TrimHistory(ctx context.Context, trimSeq, snapshotSeq uint64) error {
	s.trimCalls++
	return s.trimErr
}

func listSealedStreamKeys(t *testing.T, ctx context.Context, backend objectstore.Backend, streamID uuid.UUID) []string {
	t.Helper()
	prefix := fmt.Sprintf("streams/%s/", streamID.String())
	var keys []string
	for entry, err := range backend.ListObjects(ctx, "", prefix) {
		if err != nil {
			t.Fatalf("ListObjects(%s) failed: %v", prefix, err)
		}
		if strings.HasSuffix(entry.Key, ".wal") {
			keys = append(keys, entry.Key)
		}
	}
	return keys
}

func TestSnapshotTrimsCoveredWALHistory(t *testing.T) {
	ctx := t.Context()
	backend := inmemorystorage.New()
	serverTest1, _ := streamservertest.Start(ctx, t, streamservertest.WithBackend(backend))

	// Default behavior: Snapshot trims older covered sealed per-stream files while
	// retaining the newest uploaded sealed file as the durable watermark anchor.
	stream1 := openMetaStream(ctx, t, serverTest1, serverTest1.Client)
	controller1, err := New(ctx, Config{Stream: stream1, Backend: backend})
	if err != nil {
		t.Fatalf("meta.New(1) failed: %v", err)
	}
	if _, err := controller1.CreateVolume(ctx, &pb.CreateVolumeRequest{VolumeId: "vol-a"}); err != nil {
		t.Fatalf("CreateVolume(vol-a) failed: %v", err)
	}
	if err := serverTest1.Server.SealStream(ctx, MetaStreamID); err != nil {
		t.Fatalf("SealStream(1) failed: %v", err)
	}
	if _, err := controller1.CreateVolume(ctx, &pb.CreateVolumeRequest{VolumeId: "vol-b"}); err != nil {
		t.Fatalf("CreateVolume(vol-b) failed: %v", err)
	}
	if err := serverTest1.Server.SealStream(ctx, MetaStreamID); err != nil {
		t.Fatalf("SealStream(2) failed: %v", err)
	}
	sealedBefore := listSealedStreamKeys(t, ctx, backend, MetaStreamID)
	slices.Sort(sealedBefore)
	if len(sealedBefore) != 2 {
		t.Fatalf("sealed stream files before snapshot = %v, want 2", sealedBefore)
	}

	if location, position, err := controller1.Snapshot(ctx); err != nil || location == "" || position == 0 {
		t.Fatalf("Snapshot(1) = (%q, %d, %v), want non-empty location and position > 0", location, position, err)
	}
	sealedAfter := listSealedStreamKeys(t, ctx, backend, MetaStreamID)
	if len(sealedAfter) != 1 || sealedAfter[0] != sealedBefore[1] {
		t.Fatalf("sealed stream files after snapshot = %v, want newest anchor [%s]", sealedAfter, sealedBefore[1])
	}
	if err := stream1.Close(); err != nil {
		t.Fatalf("stream1.Close failed: %v", err)
	}

	// Start a fresh wal-buffer on an empty local disk immediately after trimming
	// (with only the retained newest sealed file in object storage) and verify
	// witnessHead stays non-zero so meta.New restores the published snapshot.
	serverTest2, _ := streamservertest.Start(ctx, t, streamservertest.WithBackend(backend))

	// DisableWALHistoryTrim preserves older sealed files after Snapshot.
	stream2 := openMetaStream(ctx, t, serverTest2, serverTest2.Client)
	controller2, err := New(ctx, Config{Stream: stream2, Backend: backend, DisableWALHistoryTrim: true})
	if err != nil {
		t.Fatalf("meta.New(2) failed: %v", err)
	}
	for _, volumeID := range []string{"vol-a", "vol-b"} {
		if _, err := controller2.GetVolume(ctx, &pb.GetVolumeRequest{VolumeId: volumeID}); err != nil {
			t.Fatalf("GetVolume(%s) after trim+wal-buffer restart failed: %v", volumeID, err)
		}
	}
	if _, err := controller2.CreateVolume(ctx, &pb.CreateVolumeRequest{VolumeId: "vol-d"}); err != nil {
		t.Fatalf("CreateVolume(vol-d) failed: %v", err)
	}
	if err := serverTest2.Server.SealStream(ctx, MetaStreamID); err != nil {
		t.Fatalf("SealStream(4) failed: %v", err)
	}
	sealedBeforeDisabled := listSealedStreamKeys(t, ctx, backend, MetaStreamID)
	if len(sealedBeforeDisabled) < 2 {
		t.Fatalf("expected >=2 sealed files before disabled trim, got %v", sealedBeforeDisabled)
	}
	if location, _, err := controller2.Snapshot(ctx); err != nil || location == "" {
		t.Fatalf("Snapshot(2) with trim disabled failed: location=%q err=%v", location, err)
	}
	if sealed := listSealedStreamKeys(t, ctx, backend, MetaStreamID); len(sealed) != len(sealedBeforeDisabled) {
		t.Fatalf("expected all %d sealed stream files to remain when DisableWALHistoryTrim is true, got %v", len(sealedBeforeDisabled), sealed)
	}
	if err := stream2.Close(); err != nil {
		t.Fatalf("stream2.Close failed: %v", err)
	}

	// Best-effort trim: a TrimHistory error does not fail Snapshot.
	failingStream := &failingTrimStream{
		Stream:  openMetaStream(ctx, t, serverTest2, serverTest2.Client),
		trimErr: errors.New("injected trim failure"),
	}
	t.Cleanup(func() {
		if closeErr := failingStream.Close(); closeErr != nil {
			t.Logf("failingStream.Close error: %v", closeErr)
		}
	})
	controller3, err := New(ctx, Config{Stream: failingStream, Backend: backend})
	if err != nil {
		t.Fatalf("meta.New(3) failed: %v", err)
	}
	if _, err := controller3.CreateVolume(ctx, &pb.CreateVolumeRequest{VolumeId: "vol-e"}); err != nil {
		t.Fatalf("CreateVolume(vol-e) failed: %v", err)
	}
	if location, position, err := controller3.Snapshot(ctx); err != nil || location == "" || position == 0 {
		t.Fatalf("Snapshot(3) should succeed despite trim error, got (%q, %d, %v)", location, position, err)
	}
	if failingStream.trimCalls != 1 {
		t.Fatalf("expected 1 TrimHistory call, got %d", failingStream.trimCalls)
	}
}

func TestAttachDetachPersistenceAcrossRestart(t *testing.T) {
	ctx := t.Context()
	serverTest, _ := streamservertest.Start(ctx, t)
	clock := streamservertest.NewFakeClock(time.Date(2026, time.December, 21, 12, 0, 0, 0, time.UTC))

	controller1, close1 := openMetaController(ctx, t, serverTest, clock, nil, 30*time.Second)
	if err := controller1.AttachVolume(ctx, "vol-attach", "node-1"); err != nil {
		t.Fatalf("AttachVolume(node-1): %v", err)
	}
	clock.Advance(5 * time.Minute)
	assertStatusCode(t, controller1.AttachVolume(ctx, "vol-attach", "node-2"), codes.FailedPrecondition)
	close1()

	// After restart, live attachment still blocks node-2, and detach >30s after attach durably deletes it.
	controller2, close2 := openMetaController(ctx, t, serverTest, clock, nil, 30*time.Second)
	assertStatusCode(t, controller2.AttachVolume(ctx, "vol-attach", "node-2"), codes.FailedPrecondition)
	if err := controller2.DetachVolume(ctx, "vol-attach", "node-1"); err != nil {
		t.Fatalf("DetachVolume(node-1): %v", err)
	}
	close2()

	// Detached attachment must not resurrect after another restart.
	controller3, close3 := openMetaController(ctx, t, serverTest, clock, nil, 30*time.Second)
	defer close3()
	if err := controller3.AttachVolume(ctx, "vol-attach", "node-2"); err != nil {
		t.Fatalf("AttachVolume(node-2) after restart: %v", err)
	}
}

func TestSnapshotPolicyValidation(t *testing.T) {
	ctx := t.Context()
	serverTest, _ := streamservertest.Start(ctx, t)
	clock := streamservertest.NewFakeClock(time.Date(2026, time.December, 22, 12, 0, 0, 0, time.UTC))
	controller, closeController := openMetaController(ctx, t, serverTest, clock, nil, 0)
	defer closeController()

	invalidPolicies := []*pb.SnapshotPolicy{
		{Interval: durationpb.New(-time.Minute)},
		{Tiers: []*pb.SnapshotRetentionTier{{}}},
		{Tiers: []*pb.SnapshotRetentionTier{{Period: pb.SnapshotRetentionPeriod(99)}}},
		{Tiers: []*pb.SnapshotRetentionTier{{Period: pb.SnapshotRetentionPeriod_DAILY, Multiple: -1}}},
		{Tiers: []*pb.SnapshotRetentionTier{{Period: pb.SnapshotRetentionPeriod_DAILY, KeepCount: proto.Int32(0)}}},
		{Tiers: []*pb.SnapshotRetentionTier{{Period: pb.SnapshotRetentionPeriod_WEEKLY, KeepCount: proto.Int32(-2)}}},
	}
	for index, policy := range invalidPolicies {
		_, err := controller.CreateVolume(ctx, &pb.CreateVolumeRequest{
			VolumeId:       fmt.Sprintf("vol-invalid-%d", index),
			SnapshotPolicy: policy,
		})
		assertStatusCode(t, err, codes.InvalidArgument)
	}

	if _, err := controller.CreateVolume(ctx, &pb.CreateVolumeRequest{
		VolumeId: "vol-valid",
		SnapshotPolicy: &pb.SnapshotPolicy{
			KeepLast: 3,
			Tiers: []*pb.SnapshotRetentionTier{
				{Period: pb.SnapshotRetentionPeriod_DAILY, KeepCount: proto.Int32(7)},
				{Period: pb.SnapshotRetentionPeriod_WEEKLY, Multiple: 2},
			},
		},
	}); err != nil {
		t.Fatalf("CreateVolume(vol-valid): %v", err)
	}
	_, err := controller.UpdateVolume(ctx, "vol-valid", func(info *pb.VolumeInfo) (bool, error) {
		info.SnapshotPolicy = &pb.SnapshotPolicy{
			Tiers: []*pb.SnapshotRetentionTier{{Period: pb.SnapshotRetentionPeriod_MONTHLY, KeepCount: proto.Int32(0)}},
		}
		return true, nil
	})
	assertStatusCode(t, err, codes.InvalidArgument)
}
