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

package controller

import (
	"context"
	"testing"
	"time"

	pb "github.com/gke-labs/in-cluster-storage/pkg/api/objectfs/v1alpha1"
	walclient "github.com/gke-labs/in-cluster-storage/pkg/wal/client"
	"github.com/gke-labs/in-cluster-storage/pkg/wal/streamserver/streamservertest"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func assertLeaseLostError(t *testing.T, err error, wantVolumeID, wantPresented, wantCurrent, wantHolderNodeID string) {
	t.Helper()
	if err == nil {
		t.Fatalf("expected LeaseLost error for volume %q, got nil", wantVolumeID)
	}
	statusValue := status.Convert(err)
	if statusValue.Code() != codes.FailedPrecondition {
		t.Fatalf("expected codes.FailedPrecondition, got %v: %v", statusValue.Code(), err)
	}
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
	t.Fatalf("expected *pb.LeaseLost status detail, got details=%v (err=%v)", statusValue.Details(), err)
}

func checkMutationErrno[Response interface{ GetError() int32 }](t *testing.T, name string, response Response, err error) error {
	t.Helper()
	if err != nil {
		return err
	}
	if response.GetError() != 0 {
		t.Errorf("%s errno=%d", name, response.GetError())
	}
	return nil
}

func seedLeaseEnforcementVolume(ctx context.Context, t *testing.T, server *Server, volumeID string) (uint64, uint64) {
	t.Helper()
	baseFile, err := server.CreateFile(ctx, &pb.CreateFileRequest{
		VolumeId: volumeID, ParentInode: 1, Name: "base.txt", Mode: 0644,
		InitialContent: []byte("0123456789abcdef"), NoHandle: true,
	})
	if err != nil || baseFile.GetError() != 0 {
		t.Fatalf("seed base.txt: resp=%+v err=%v", baseFile, err)
	}
	baseInode := baseFile.GetAttr().GetInode().GetIno()
	for _, name := range []string{"to-unlink.txt", "to-rename.txt"} {
		if resp, err := server.CreateFile(ctx, &pb.CreateFileRequest{
			VolumeId: volumeID, ParentInode: 1, Name: name, Mode: 0644, NoHandle: true,
		}); err != nil || resp.GetError() != 0 {
			t.Fatalf("seed %s: resp=%+v err=%v", name, resp, err)
		}
	}
	if resp, err := server.Mkdir(ctx, &pb.MkdirRequest{
		VolumeId: volumeID, ParentInode: 1, Name: "to-rmdir", Mode: 0755,
	}); err != nil || resp.GetError() != 0 {
		t.Fatalf("seed to-rmdir: resp=%+v err=%v", resp, err)
	}
	symlinkResponse, err := server.Symlink(ctx, &pb.SymlinkRequest{
		VolumeId: volumeID, ParentInode: 1, Name: "seed-link", Target: "base.txt",
	})
	if err != nil || symlinkResponse.GetError() != 0 {
		t.Fatalf("seed symlink: resp=%+v err=%v", symlinkResponse, err)
	}
	if resp, err := server.SetXAttr(ctx, &pb.SetXAttrRequest{
		VolumeId: volumeID, Inode: baseInode, Name: "user.seed", Value: []byte("value"),
	}); err != nil || resp.GetError() != 0 {
		t.Fatalf("seed xattr: resp=%+v err=%v", resp, err)
	}
	return baseInode, symlinkResponse.GetAttr().GetInode().GetIno()
}

type mutatingRPCCase struct {
	name string
	call func(leaseID string) error
}

func mutatingRPCCases(ctx context.Context, t *testing.T, server *Server, volumeID string, baseInode uint64) []mutatingRPCCase {
	return []mutatingRPCCase{
		{"SetAttr", func(leaseID string) error {
			resp, err := server.SetAttr(ctx, &pb.SetAttrRequest{VolumeId: volumeID, Inode: baseInode, Mode: proto.Uint32(0600), LeaseId: leaseID})
			return checkMutationErrno(t, "SetAttr", resp, err)
		}},
		{"Mkdir", func(leaseID string) error {
			resp, err := server.Mkdir(ctx, &pb.MkdirRequest{VolumeId: volumeID, ParentInode: 1, Name: "dir-held", Mode: 0755, LeaseId: leaseID})
			return checkMutationErrno(t, "Mkdir", resp, err)
		}},
		{"CreateFile", func(leaseID string) error {
			resp, err := server.CreateFile(ctx, &pb.CreateFileRequest{VolumeId: volumeID, ParentInode: 1, Name: "created-held.txt", Mode: 0644, NoHandle: true, LeaseId: leaseID})
			return checkMutationErrno(t, "CreateFile", resp, err)
		}},
		{"WriteFile", func(leaseID string) error {
			resp, err := server.WriteFile(ctx, &pb.WriteFileRequest{VolumeId: volumeID, Inode: baseInode, Offset: 0, Data: []byte("abcd"), LeaseId: leaseID})
			return checkMutationErrno(t, "WriteFile", resp, err)
		}},
		{"TruncateFile", func(leaseID string) error {
			resp, err := server.TruncateFile(ctx, &pb.TruncateFileRequest{VolumeId: volumeID, Inode: baseInode, Size: 12, LeaseId: leaseID})
			return checkMutationErrno(t, "TruncateFile", resp, err)
		}},
		{"PunchHole", func(leaseID string) error {
			resp, err := server.PunchHole(ctx, &pb.PunchHoleRequest{VolumeId: volumeID, Inode: baseInode, Offset: 2, Length: 4, KeepSize: true, LeaseId: leaseID})
			return checkMutationErrno(t, "PunchHole", resp, err)
		}},
		{"Unlink", func(leaseID string) error {
			resp, err := server.Unlink(ctx, &pb.UnlinkRequest{VolumeId: volumeID, ParentInode: 1, Name: "to-unlink.txt", LeaseId: leaseID})
			return checkMutationErrno(t, "Unlink", resp, err)
		}},
		{"Rmdir", func(leaseID string) error {
			resp, err := server.Rmdir(ctx, &pb.RmdirRequest{VolumeId: volumeID, ParentInode: 1, Name: "to-rmdir", LeaseId: leaseID})
			return checkMutationErrno(t, "Rmdir", resp, err)
		}},
		{"Rename", func(leaseID string) error {
			resp, err := server.Rename(ctx, &pb.RenameRequest{VolumeId: volumeID, OldParentInode: 1, OldName: "to-rename.txt", NewParentInode: 1, NewName: "renamed.txt", LeaseId: leaseID})
			return checkMutationErrno(t, "Rename", resp, err)
		}},
		{"Fsync", func(leaseID string) error {
			resp, err := server.Fsync(ctx, &pb.FsyncRequest{VolumeId: volumeID, Inode: baseInode, LeaseId: leaseID})
			return checkMutationErrno(t, "Fsync", resp, err)
		}},
		{"Symlink", func(leaseID string) error {
			resp, err := server.Symlink(ctx, &pb.SymlinkRequest{VolumeId: volumeID, ParentInode: 1, Name: "held-link", Target: "base.txt", LeaseId: leaseID})
			return checkMutationErrno(t, "Symlink", resp, err)
		}},
		{"Link", func(leaseID string) error {
			resp, err := server.Link(ctx, &pb.LinkRequest{VolumeId: volumeID, OldInode: baseInode, NewParentInode: 1, NewName: "hardlink.txt", LeaseId: leaseID})
			return checkMutationErrno(t, "Link", resp, err)
		}},
		{"SetXAttr", func(leaseID string) error {
			resp, err := server.SetXAttr(ctx, &pb.SetXAttrRequest{VolumeId: volumeID, Inode: baseInode, Name: "user.held", Value: []byte("ok"), LeaseId: leaseID})
			return checkMutationErrno(t, "SetXAttr", resp, err)
		}},
		{"RemoveXAttr", func(leaseID string) error {
			resp, err := server.RemoveXAttr(ctx, &pb.RemoveXAttrRequest{VolumeId: volumeID, Inode: baseInode, Name: "user.seed", LeaseId: leaseID})
			return checkMutationErrno(t, "RemoveXAttr", resp, err)
		}},
	}
}

func assertReadsAllowedWhileHeld(ctx context.Context, t *testing.T, server *Server, volumeID string, baseInode, symlinkInode uint64) {
	t.Helper()
	if _, err := server.GetAttr(ctx, &pb.GetAttrRequest{VolumeId: volumeID, Inode: baseInode}); err != nil {
		t.Fatalf("GetAttr while held: %v", err)
	}
	if _, err := server.Lookup(ctx, &pb.LookupRequest{VolumeId: volumeID, ParentInode: 1, Name: "base.txt"}); err != nil {
		t.Fatalf("Lookup while held: %v", err)
	}
	if _, err := server.ReadDir(ctx, &pb.ReadDirRequest{VolumeId: volumeID, Inode: 1}); err != nil {
		t.Fatalf("ReadDir while held: %v", err)
	}
	if _, err := server.ReadFile(ctx, &pb.ReadFileRequest{VolumeId: volumeID, Inode: baseInode, Offset: 0, Size: 16}); err != nil {
		t.Fatalf("ReadFile while held: %v", err)
	}
	if _, err := server.Readlink(ctx, &pb.ReadlinkRequest{VolumeId: volumeID, Inode: symlinkInode}); err != nil {
		t.Fatalf("Readlink while held: %v", err)
	}
	if _, err := server.GetXAttr(ctx, &pb.GetXAttrRequest{VolumeId: volumeID, Inode: baseInode, Name: "user.held"}); err != nil {
		t.Fatalf("GetXAttr while held: %v", err)
	}
	if _, err := server.ListXAttr(ctx, &pb.ListXAttrRequest{VolumeId: volumeID, Inode: baseInode}); err != nil {
		t.Fatalf("ListXAttr while held: %v", err)
	}
	opened, err := server.Open(ctx, &pb.OpenRequest{VolumeId: volumeID, Inode: baseInode})
	if err != nil || opened.GetError() != 0 {
		t.Fatalf("Open while held: resp=%+v err=%v", opened, err)
	}
	if _, err := server.Release(ctx, &pb.ReleaseRequest{VolumeId: volumeID, Inode: baseInode, Fh: opened.GetFh()}); err != nil {
		t.Fatalf("Release while held: %v", err)
	}
}

func TestLeaseIDEnforcement_All14MutatingRPCsAndReads(t *testing.T) {
	ctx := t.Context()
	server := NewTestServer(t, NewMemoryBackend(), WithExclusiveLeaseTTL(30*time.Second))
	defer func() {
		if err := server.Close(); err != nil {
			t.Errorf("server.Close: %v", err)
		}
	}()

	const volumeID = "vol-enforce-all-14"
	baseInode, symlinkInode := seedLeaseEnforcementVolume(ctx, t, server, volumeID)

	acquired, err := server.AcquireExclusive(ctx, &pb.AcquireExclusiveRequest{
		VolumeId: volumeID, NodeId: "node-1", MountId: "/mnt/node-1",
	})
	leaseID := acquired.GetHold().GetLeaseId()
	if err != nil || leaseID == "" {
		t.Fatalf("AcquireExclusive: resp=%+v err=%v", acquired, err)
	}

	for _, entry := range mutatingRPCCases(ctx, t, server, volumeID, baseInode) {
		t.Run(entry.name, func(t *testing.T) {
			assertLeaseLostError(t, entry.call(""), volumeID, "", leaseID, "node-1")
			assertLeaseLostError(t, entry.call("stale-lease"), volumeID, "stale-lease", leaseID, "node-1")
			if err := entry.call(leaseID); err != nil {
				t.Fatalf("%s with matching lease_id %q failed: %v", entry.name, leaseID, err)
			}
		})
	}
	assertReadsAllowedWhileHeld(ctx, t, server, volumeID, baseInode, symlinkInode)

	// Empty lease_id is rejected as InvalidArgument; wrong lease_id returns typed LeaseLost.
	if _, err := server.RenewExclusive(ctx, &pb.RenewExclusiveRequest{VolumeId: volumeID, NodeId: "node-1", MountId: "/mnt/node-1"}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("RenewExclusive(empty) = %v, want InvalidArgument", err)
	}
	if _, err := server.ReleaseExclusive(ctx, &pb.ReleaseExclusiveRequest{VolumeId: volumeID, NodeId: "node-1", MountId: "/mnt/node-1"}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("ReleaseExclusive(empty) = %v, want InvalidArgument", err)
	}
	_, err = server.RenewExclusive(ctx, &pb.RenewExclusiveRequest{VolumeId: volumeID, NodeId: "node-1", MountId: "/mnt/node-1", LeaseId: "stale-lease"})
	assertLeaseLostError(t, err, volumeID, "stale-lease", leaseID, "node-1")
	_, err = server.ReleaseExclusive(ctx, &pb.ReleaseExclusiveRequest{VolumeId: volumeID, NodeId: "node-1", MountId: "/mnt/node-1", LeaseId: "stale-lease"})
	assertLeaseLostError(t, err, volumeID, "stale-lease", leaseID, "node-1")

	if _, err := server.ReleaseExclusive(ctx, &pb.ReleaseExclusiveRequest{VolumeId: volumeID, NodeId: "node-1", MountId: "/mnt/node-1", LeaseId: leaseID}); err != nil {
		t.Fatalf("ReleaseExclusive: %v", err)
	}
	if resp, err := server.CreateFile(ctx, &pb.CreateFileRequest{VolumeId: volumeID, ParentInode: 1, Name: "after-release.txt", Mode: 0644, NoHandle: true}); err != nil || resp.GetError() != 0 {
		t.Fatalf("CreateFile with empty lease_id after release: resp=%+v err=%v", resp, err)
	}
	_, err = server.CreateFile(ctx, &pb.CreateFileRequest{VolumeId: volumeID, ParentInode: 1, Name: "stale-after-release.txt", Mode: 0644, NoHandle: true, LeaseId: leaseID})
	assertLeaseLostError(t, err, volumeID, leaseID, "", "")
}

func TestLeaseIDEnforcement_PartitionTakeoverAndRelease(t *testing.T) {
	ctx := t.Context()
	clock := &testClock{now: time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)}
	server := NewTestServer(t, NewMemoryBackend(),
		WithExclusiveLeaseTTL(10*time.Second),
		WithServerClock(clock),
	)
	defer func() {
		if err := server.Close(); err != nil {
			t.Errorf("server.Close: %v", err)
		}
	}()

	const volumeID = "vol-partition-case1"

	acquiredA, err := server.AcquireExclusive(ctx, &pb.AcquireExclusiveRequest{
		VolumeId: volumeID, NodeId: "node-a", MountId: "/mnt/a",
	})
	leaseA := acquiredA.GetHold().GetLeaseId()
	if err != nil || leaseA == "" {
		t.Fatalf("AcquireExclusive(node-a): resp=%+v err=%v", acquiredA, err)
	}

	// Lease expires; Node B takes over with a fresh lease_id, writes, and releases.
	clock.Advance(11 * time.Second)
	acquiredB, err := server.AcquireExclusive(ctx, &pb.AcquireExclusiveRequest{
		VolumeId: volumeID, NodeId: "node-b", MountId: "/mnt/b",
	})
	leaseB := acquiredB.GetHold().GetLeaseId()
	if err != nil || leaseB == "" || leaseB == leaseA {
		t.Fatalf("AcquireExclusive(node-b): resp=%+v err=%v", acquiredB, err)
	}
	if resp, err := server.CreateFile(ctx, &pb.CreateFileRequest{
		VolumeId: volumeID, ParentInode: 1, Name: "from-b.txt", Mode: 0644,
		InitialContent: []byte("node-b"), NoHandle: true, LeaseId: leaseB,
	}); err != nil || resp.GetError() != 0 {
		t.Fatalf("CreateFile(node-b, leaseB): resp=%+v err=%v", resp, err)
	}
	if _, err := server.ReleaseExclusive(ctx, &pb.ReleaseExclusiveRequest{
		VolumeId: volumeID, NodeId: "node-b", MountId: "/mnt/b", LeaseId: leaseB,
	}); err != nil {
		t.Fatalf("ReleaseExclusive(node-b, leaseB): %v", err)
	}

	// Node A reconnects with stale leaseA -> RenewExclusive, ReleaseExclusive, and mutating RPC all get LeaseLost(leaseA, "", "").
	_, err = server.RenewExclusive(ctx, &pb.RenewExclusiveRequest{
		VolumeId: volumeID, NodeId: "node-a", MountId: "/mnt/a", LeaseId: leaseA,
	})
	assertLeaseLostError(t, err, volumeID, leaseA, "", "")
	_, err = server.ReleaseExclusive(ctx, &pb.ReleaseExclusiveRequest{
		VolumeId: volumeID, NodeId: "node-a", MountId: "/mnt/a", LeaseId: leaseA,
	})
	assertLeaseLostError(t, err, volumeID, leaseA, "", "")
	_, err = server.CreateFile(ctx, &pb.CreateFileRequest{
		VolumeId: volumeID, ParentInode: 1, Name: "stale-from-a.txt", Mode: 0644,
		InitialContent: []byte("stale"), NoHandle: true, LeaseId: leaseA,
	})
	assertLeaseLostError(t, err, volumeID, leaseA, "", "")

	lookupResponse, err := server.Lookup(ctx, &pb.LookupRequest{VolumeId: volumeID, ParentInode: 1, Name: "stale-from-a.txt"})
	if err != nil || lookupResponse.GetError() == 0 {
		t.Fatalf("expected stale-from-a.txt absent, got resp=%+v err=%v", lookupResponse, err)
	}
}

func TestLeaseIDEnforcement_ControllerRestartDurability(t *testing.T) {
	ctx := t.Context()
	backend := NewMemoryBackend()
	bufferTest, _ := streamservertest.Start(ctx, t, streamservertest.WithBackend(backend))
	clock := &testClock{now: time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)}

	newServer := func() *Server {
		return NewTestServer(t, backend,
			WithServerWAL(t.TempDir(), bufferTest.Target, walclient.Witness),
			WithServerWALClient(bufferTest.Client),
			WithServerWALDialOptions(bufferTest.DialOpts...),
			WithExclusiveLeaseTTL(10*time.Second),
			WithServerClock(clock),
		)
	}

	const volumeID = "vol-restart-enforce"
	server1 := newServer()
	acquiredA, err := server1.AcquireExclusive(ctx, &pb.AcquireExclusiveRequest{
		VolumeId: volumeID, NodeId: "node-a", MountId: "/mnt/a",
	})
	if err != nil {
		t.Fatalf("server1 AcquireExclusive(node-a): %v", err)
	}
	leaseA := acquiredA.GetHold().GetLeaseId()
	if err := server1.Close(); err != nil {
		t.Fatalf("server1.Close: %v", err)
	}

	// Restart controller: before any AcquireExclusive arrives, an empty-lease mutation still loads "meta" and gets LeaseLost.
	server2 := newServer()
	defer func() {
		if err := server2.Close(); err != nil {
			t.Errorf("server2.Close: %v", err)
		}
	}()

	_, err = server2.CreateFile(ctx, &pb.CreateFileRequest{
		VolumeId: volumeID, ParentInode: 1, Name: "unheld.txt", Mode: 0644, NoHandle: true,
	})
	assertLeaseLostError(t, err, volumeID, "", leaseA, "node-a")
	if resp, err := server2.CreateFile(ctx, &pb.CreateFileRequest{
		VolumeId: volumeID, ParentInode: 1, Name: "from-a.txt", Mode: 0644, NoHandle: true, LeaseId: leaseA,
	}); err != nil || resp.GetError() != 0 {
		t.Fatalf("server2 CreateFile(node-a, leaseA): resp=%+v err=%v", resp, err)
	}

	clock.Advance(11 * time.Second)
	acquiredB, err := server2.AcquireExclusive(ctx, &pb.AcquireExclusiveRequest{
		VolumeId: volumeID, NodeId: "node-b", MountId: "/mnt/b",
	})
	leaseB := acquiredB.GetHold().GetLeaseId()
	if err != nil || leaseB == "" || leaseB == leaseA {
		t.Fatalf("server2 AcquireExclusive(node-b): resp=%+v err=%v", acquiredB, err)
	}

	_, err = server2.CreateFile(ctx, &pb.CreateFileRequest{
		VolumeId: volumeID, ParentInode: 1, Name: "stale-a.txt", Mode: 0644, NoHandle: true, LeaseId: leaseA,
	})
	assertLeaseLostError(t, err, volumeID, leaseA, leaseB, "node-b")

	canceledCtx, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := server2.CreateFile(canceledCtx, &pb.CreateFileRequest{
		VolumeId: volumeID, ParentInode: 1, Name: "canceled.txt", Mode: 0644, NoHandle: true, LeaseId: leaseB,
	}); status.Code(err) != codes.Canceled {
		t.Fatalf("expected codes.Canceled on canceled context, got: %v", err)
	}
}
