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

package fuse

import (
	"context"
	"net"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	pb "github.com/gke-labs/in-cluster-storage/pkg/api/objectfs/v1alpha1"
	"github.com/gke-labs/in-cluster-storage/pkg/objectfs/controller"
	"github.com/gke-labs/in-cluster-storage/pkg/objectfs/controller/controllertest"
	walclient "github.com/gke-labs/in-cluster-storage/pkg/wal/client"
	"github.com/gke-labs/in-cluster-storage/pkg/wal/streamserver/streamservertest"
	"github.com/hanwen/go-fuse/v2/fuse"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

type countingHandleClient struct {
	pb.ObjectFSControllerClient
	openCalls           atomic.Int64
	releaseCalls        atomic.Int64
	failReleaseAttempts atomic.Int64
}

func (c *countingHandleClient) Open(ctx context.Context, request *pb.OpenRequest, opts ...grpc.CallOption) (*pb.OpenResponse, error) {
	c.openCalls.Add(1)
	return c.ObjectFSControllerClient.Open(ctx, request, opts...)
}

func (c *countingHandleClient) Release(ctx context.Context, request *pb.ReleaseRequest, opts ...grpc.CallOption) (*pb.ReleaseResponse, error) {
	c.releaseCalls.Add(1)
	if c.failReleaseAttempts.Add(-1) >= 0 {
		return nil, status.Error(codes.Unavailable, "transient release failure")
	}
	return c.ObjectFSControllerClient.Release(ctx, request, opts...)
}

func TestLocalOpenHandleTracking(t *testing.T) {
	baseClient, cleanup := createTestClient(t)
	defer cleanup()

	t.Run("StandardOpenAndReleaseSkipControllerRPCs", func(t *testing.T) {
		client := &countingHandleClient{ObjectFSControllerClient: baseClient}
		rawFS := NewObjectFS(client, "vol-local-handles-standard", NewNodeCache(1024*1024))
		rawFS.SetConsistencyMode(pb.ConsistencyMode_STANDARD)

		var created fuse.CreateOut
		if status := rawFS.Create(nil, &fuse.CreateIn{
			InHeader: fuse.InHeader{NodeId: fuse.FUSE_ROOT_ID},
			Mode:     0644,
		}, "plain.txt", &created); status != fuse.OK {
			t.Fatalf("Create failed: %v", status)
		}
		if created.OpenOut.Fh == 0 {
			t.Fatal("expected non-zero local handle from Create")
		}
		rawFS.Release(nil, &fuse.ReleaseIn{InHeader: fuse.InHeader{NodeId: created.NodeId}, Fh: created.OpenOut.Fh})

		var opened fuse.OpenOut
		if status := rawFS.Open(nil, &fuse.OpenIn{InHeader: fuse.InHeader{NodeId: created.NodeId}}, &opened); status != fuse.OK {
			t.Fatalf("Open failed: %v", status)
		}
		if opened.Fh == 0 || opened.OpenFlags&fuse.FOPEN_KEEP_CACHE == 0 {
			t.Fatalf("expected non-zero handle and FOPEN_KEEP_CACHE, got fh=%d flags=%x", opened.Fh, opened.OpenFlags)
		}
		rawFS.Release(nil, &fuse.ReleaseIn{InHeader: fuse.InHeader{NodeId: created.NodeId}, Fh: opened.Fh})

		if client.openCalls.Load() != 0 || client.releaseCalls.Load() != 0 {
			t.Fatalf("expected zero Open/Release RPCs on standard volume, got open=%d release=%d",
				client.openCalls.Load(), client.releaseCalls.Load())
		}
	})

	t.Run("UnlinkedOpenFileSurvivesUntilLastCloseAndRetriesRelease", func(t *testing.T) {
		client := &countingHandleClient{ObjectFSControllerClient: baseClient}
		const volumeID = "vol-local-handles-orphan"
		rawFS := NewObjectFS(client, volumeID, NewNodeCache(1024*1024))
		rawFS.SetConsistencyMode(pb.ConsistencyMode_STANDARD)

		var created fuse.CreateOut
		if status := rawFS.Create(nil, &fuse.CreateIn{
			InHeader: fuse.InHeader{NodeId: fuse.FUSE_ROOT_ID},
			Mode:     0644,
		}, "orphan.txt", &created); status != fuse.OK {
			t.Fatalf("Create failed: %v", status)
		}
		inode := created.NodeId
		firstHandle := created.OpenOut.Fh

		var secondOpen fuse.OpenOut
		if status := rawFS.Open(nil, &fuse.OpenIn{InHeader: fuse.InHeader{NodeId: inode}}, &secondOpen); status != fuse.OK {
			t.Fatalf("Open failed: %v", status)
		}
		secondHandle := secondOpen.Fh

		payload := []byte("still readable while open")
		if _, status := rawFS.Write(nil, &fuse.WriteIn{InHeader: fuse.InHeader{NodeId: inode}, Fh: firstHandle}, payload); status != fuse.OK {
			t.Fatalf("Write failed: %v", status)
		}
		if status := rawFS.Flush(nil, &fuse.FlushIn{InHeader: fuse.InHeader{NodeId: inode}, Fh: firstHandle}); status != fuse.OK {
			t.Fatalf("Flush failed: %v", status)
		}
		if status := rawFS.Unlink(nil, &fuse.InHeader{NodeId: fuse.FUSE_ROOT_ID}, "orphan.txt"); status != fuse.OK {
			t.Fatalf("Unlink failed: %v", status)
		}

		// Closing the first of two handles must not call Release or delete the orphan.
		rawFS.Release(nil, &fuse.ReleaseIn{InHeader: fuse.InHeader{NodeId: inode}, Fh: firstHandle})
		if client.releaseCalls.Load() != 0 {
			t.Fatalf("expected 0 Release RPCs while handle remains open, got %d", client.releaseCalls.Load())
		}

		// Force a controller read to prove the orphan and its data still exist server-side.
		rawFS.cache.Clear()
		buffer := make([]byte, len(payload))
		readResult, status := rawFS.Read(nil, &fuse.ReadIn{
			InHeader: fuse.InHeader{NodeId: inode},
			Fh:       secondHandle,
			Size:     uint32(len(buffer)),
		}, buffer)
		if status != fuse.OK {
			t.Fatalf("Read on open orphan failed: %v", status)
		}
		data, _ := readResult.Bytes(buffer)
		if string(data) != string(payload) {
			t.Fatalf("Read on open orphan = %q, want %q", data, payload)
		}

		// Inject 2 transient Unavailable errors on the final Release; retries must free the orphan.
		client.failReleaseAttempts.Store(2)
		rawFS.Release(nil, &fuse.ReleaseIn{InHeader: fuse.InHeader{NodeId: inode}, Fh: secondHandle})
		if client.openCalls.Load() != 0 || client.releaseCalls.Load() != 3 {
			t.Fatalf("expected open=0 release=3 (2 retries + 1 success), got open=%d release=%d",
				client.openCalls.Load(), client.releaseCalls.Load())
		}

		attrResponse, err := baseClient.GetAttr(t.Context(), &pb.GetAttrRequest{VolumeId: volumeID, Inode: inode})
		if err != nil || attrResponse.GetError() != int32(syscall.ENOENT) {
			t.Fatalf("expected orphan inode %d deleted after Release, got err=%v errno=%d", inode, err, attrResponse.GetError())
		}
	})

	t.Run("CloseToOpenStillCallsControllerOpenAndRelease", func(t *testing.T) {
		client := &countingHandleClient{ObjectFSControllerClient: baseClient}
		rawFS := NewObjectFS(client, "vol-local-handles-cto", NewNodeCache(1024*1024))
		rawFS.SetConsistencyMode(pb.ConsistencyMode_CLOSE_TO_OPEN)

		var created fuse.CreateOut
		if status := rawFS.Create(nil, &fuse.CreateIn{
			InHeader: fuse.InHeader{NodeId: fuse.FUSE_ROOT_ID},
			Mode:     0644,
		}, "cto.txt", &created); status != fuse.OK {
			t.Fatalf("Create failed: %v", status)
		}
		var opened fuse.OpenOut
		if status := rawFS.Open(nil, &fuse.OpenIn{InHeader: fuse.InHeader{NodeId: created.NodeId}}, &opened); status != fuse.OK {
			t.Fatalf("Open failed: %v", status)
		}
		rawFS.Release(nil, &fuse.ReleaseIn{InHeader: fuse.InHeader{NodeId: created.NodeId}, Fh: created.OpenOut.Fh})
		rawFS.Release(nil, &fuse.ReleaseIn{InHeader: fuse.InHeader{NodeId: created.NodeId}, Fh: opened.Fh})

		if client.openCalls.Load() != 1 || client.releaseCalls.Load() != 2 {
			t.Fatalf("expected open=1 release=2 on CLOSE_TO_OPEN volume, got open=%d release=%d",
				client.openCalls.Load(), client.releaseCalls.Load())
		}
	})
}

func TestOrphanSurvivesControllerRestartOnWatchReconnect(t *testing.T) {
	ctx := t.Context()
	backend := controller.NewMemoryBackend()
	const volumeID = "vol-orphan-restart"

	bt, cleanupBuf := streamservertest.Start(ctx, t, streamservertest.WithDataDir(t.TempDir()), streamservertest.WithBackend(backend))
	defer cleanupBuf()

	startController := func(gracePeriod time.Duration) (*controller.Server, *grpc.Server, *bufconn.Listener) {
		lis := bufconn.Listen(1024 * 1024)
		grpcSrv := grpc.NewServer()
		ctrl := controllertest.NewTestServer(backend,
			controller.WithServerWAL(t.TempDir(), bt.Target, walclient.Witness),
			controller.WithServerWALDialOptions(bt.DialOpts...),
			controller.WithServerOrphanCleanupGracePeriod(gracePeriod),
		)
		pb.RegisterObjectFSControllerServer(grpcSrv, ctrl)
		go func() { _ = grpcSrv.Serve(lis) }()
		return ctrl, grpcSrv, lis
	}

	ctrl1, grpcServer1, lis1 := startController(controller.DefaultOrphanCleanupGracePeriod)
	var lisMu sync.RWMutex
	currentLis := lis1
	var dialedLis2 atomic.Bool

	conn, err := grpc.NewClient("passthrough://bufnet-orphan-restart",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) {
			lisMu.RLock()
			lis := currentLis
			lisMu.RUnlock()
			if lis != lis1 {
				dialedLis2.Store(true)
			}
			return lis.Dial()
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("grpc.NewClient failed: %v", err)
	}
	defer func() { _ = conn.Close() }()

	client := pb.NewObjectFSControllerClient(conn)
	cache := NewNodeCache(1024 * 1024)
	rawFS := NewObjectFS(client, volumeID, cache)
	rawFS.SetConsistencyMode(pb.ConsistencyMode_STANDARD)

	watchCtx, cancelWatch := context.WithCancel(ctx)
	defer cancelWatch()
	StartWatcher(watchCtx, client, volumeID, "node-1", pb.ConsistencyMode_STANDARD, cache, rawFS)

	waitForCondition(t, 5*time.Second, "initial WatchVolume connect", rawFS.IsWatcherConnected)

	// Create, write, flush, fsync, and unlink a locally-open file on rawFS.
	var created fuse.CreateOut
	if status := rawFS.Create(nil, &fuse.CreateIn{
		InHeader: fuse.InHeader{NodeId: fuse.FUSE_ROOT_ID},
		Mode:     0644,
	}, "open-orphan.txt", &created); status != fuse.OK {
		t.Fatalf("Create open-orphan.txt failed: %v", status)
	}
	keptIno := created.NodeId
	keptHandle := created.OpenOut.Fh
	payload := []byte("open orphan survives controller restart")
	if _, status := rawFS.Write(nil, &fuse.WriteIn{InHeader: fuse.InHeader{NodeId: keptIno}, Fh: keptHandle}, payload); status != fuse.OK {
		t.Fatalf("Write failed: %v", status)
	}
	if status := rawFS.Flush(nil, &fuse.FlushIn{InHeader: fuse.InHeader{NodeId: keptIno}, Fh: keptHandle}); status != fuse.OK {
		t.Fatalf("Flush failed: %v", status)
	}
	if status := rawFS.Fsync(nil, &fuse.FsyncIn{InHeader: fuse.InHeader{NodeId: keptIno}, Fh: keptHandle}); status != fuse.OK {
		t.Fatalf("Fsync failed: %v", status)
	}
	if status := rawFS.Unlink(nil, &fuse.InHeader{NodeId: fuse.FUSE_ROOT_ID}, "open-orphan.txt"); status != fuse.OK {
		t.Fatalf("Unlink open-orphan.txt failed: %v", status)
	}

	// Create a second orphan directly on the controller that no FUSE client holds open.
	abandonedCreate, err := ctrl1.CreateFile(ctx, &pb.CreateFileRequest{
		VolumeId: volumeID, ParentInode: 1, Name: "abandoned.txt", Mode: 0644, InitialContent: []byte("gone"), NoHandle: true,
	})
	if err != nil || abandonedCreate.GetError() != 0 {
		t.Fatalf("CreateFile abandoned.txt failed: %v (code %d)", err, abandonedCreate.GetError())
	}
	abandonedIno := abandonedCreate.GetAttr().GetInode().GetIno()
	if resp, err := ctrl1.Unlink(ctx, &pb.UnlinkRequest{
		VolumeId: volumeID, ParentInode: 1, Name: "abandoned.txt", KeepOrphan: true,
	}); err != nil || resp.GetError() != 0 {
		t.Fatalf("Unlink abandoned.txt failed: %v (code %d)", err, resp.GetError())
	}

	// Restart the controller with a short startup orphan grace period.
	if err := ctrl1.FlushAll(ctx); err != nil {
		t.Fatalf("ctrl1.FlushAll failed: %v", err)
	}
	ctrl2, grpcServer2, lis2 := startController(150 * time.Millisecond)
	defer func() {
		cancelWatch()
		grpcServer2.Stop()
		_ = ctrl2.Close()
		_ = lis2.Close()
	}()

	lisMu.Lock()
	currentLis = lis2
	lisMu.Unlock()

	grpcServer1.Stop()
	_ = ctrl1.Close()
	_ = lis1.Close()

	// Wait for StartWatcher to reconnect to ctrl2 and re-register open orphans.
	waitForCondition(t, 5*time.Second, "WatchVolume reconnect to ctrl2", func() bool {
		return dialedLis2.Load() && rawFS.IsWatcherConnected()
	})

	// Wait until the restarted controller sweeps the abandoned orphan after the grace period.
	waitForCondition(t, 5*time.Second, "abandoned orphan swept after grace period", func() bool {
		resp, getErr := ctrl2.GetAttr(ctx, &pb.GetAttrRequest{VolumeId: volumeID, Inode: abandonedIno})
		return getErr == nil && resp.GetError() == int32(syscall.ENOENT)
	})

	// Force a fresh controller read on the still-open orphan; it must survive and be readable.
	cache.Clear()
	buffer := make([]byte, len(payload))
	readResult, status := rawFS.Read(nil, &fuse.ReadIn{
		InHeader: fuse.InHeader{NodeId: keptIno},
		Fh:       keptHandle,
		Size:     uint32(len(buffer)),
	}, buffer)
	if status != fuse.OK {
		t.Fatalf("Read on surviving orphan after restart failed: %v", status)
	}
	data, _ := readResult.Bytes(buffer)
	if string(data) != string(payload) {
		t.Fatalf("Read on surviving orphan = %q, want %q", data, payload)
	}

	// Closing the last local handle must now delete the orphan on ctrl2.
	rawFS.Release(nil, &fuse.ReleaseIn{InHeader: fuse.InHeader{NodeId: keptIno}, Fh: keptHandle})
	attrResp, err := ctrl2.GetAttr(ctx, &pb.GetAttrRequest{VolumeId: volumeID, Inode: keptIno})
	if err != nil || attrResp.GetError() != int32(syscall.ENOENT) {
		t.Fatalf("expected surviving orphan %d deleted after Release, got err=%v errno=%d", keptIno, err, attrResp.GetError())
	}
}

func waitForCondition(t *testing.T, timeout time.Duration, description string, check func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		if check() {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", description)
		}
		time.Sleep(10 * time.Millisecond)
	}
}
