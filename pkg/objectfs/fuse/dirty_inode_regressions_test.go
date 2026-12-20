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

package fuse

import (
	"bytes"
	"context"
	"sync"
	"syscall"
	"testing"
	"time"

	pb "github.com/gke-labs/in-cluster-storage/pkg/api/objectfs/v1alpha1"
	"github.com/hanwen/go-fuse/v2/fuse"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func createDirtyTestFile(t *testing.T, rawFS *ObjectFS, name string, data []byte) (uint64, uint64) {
	t.Helper()
	var created fuse.CreateOut
	if status := rawFS.Create(nil, &fuse.CreateIn{
		InHeader: fuse.InHeader{NodeId: fuse.FUSE_ROOT_ID},
		Mode:     0644,
		Flags:    syscall.O_CREAT | syscall.O_RDWR,
	}, name, &created); status != fuse.OK {
		t.Fatalf("Create(%s) failed: %v", name, status)
	}
	inode := created.EntryOut.NodeId
	fileHandle := created.OpenOut.Fh
	written, status := rawFS.Write(nil, &fuse.WriteIn{
		InHeader: fuse.InHeader{NodeId: inode},
		Fh:       fileHandle,
		Size:     uint32(len(data)),
	}, data)
	if status != fuse.OK || written != uint32(len(data)) {
		t.Fatalf("Write(%s) = (%d, %v), want (%d, OK)", name, written, status, len(data))
	}
	return inode, fileHandle
}

func readControllerFile(t *testing.T, client pb.ObjectFSControllerClient, volumeID string, inode uint64, size int64) []byte {
	t.Helper()
	response, err := client.ReadFile(t.Context(), &pb.ReadFileRequest{
		VolumeId: volumeID,
		Inode:    inode,
		Size:     size,
	})
	if err != nil || response.GetError() != 0 {
		t.Fatalf("ReadFile(inode=%d): err=%v errno=%d", inode, err, response.GetError())
	}
	return response.GetData()
}

func TestCreateOTrunc_ExistingDirtyFile(t *testing.T) {
	client, cleanup := createTestClient(t)
	defer cleanup()

	const volumeID = "vol-create-otrunc-dirty"
	cache := NewNodeCache(16 * 1024 * 1024)
	rawFS := NewObjectFS(client, volumeID, pb.WriteMode_FSYNC, cache)
	rawFS.SetSyncOnClose(false)

	stale := []byte("stale-dirty-payload")
	inode, fileHandle := createDirtyTestFile(t, rawFS, "target.txt", stale)
	rawFS.Release(nil, &fuse.ReleaseIn{InHeader: fuse.InHeader{NodeId: inode}, Fh: fileHandle})

	var truncated fuse.CreateOut
	if status := rawFS.Create(nil, &fuse.CreateIn{
		InHeader: fuse.InHeader{NodeId: fuse.FUSE_ROOT_ID},
		Mode:     0644,
		Flags:    syscall.O_CREAT | syscall.O_WRONLY | syscall.O_TRUNC,
	}, "target.txt", &truncated); status != fuse.OK {
		t.Fatalf("Create(O_TRUNC) failed: %v", status)
	}
	if truncated.EntryOut.NodeId != inode || truncated.EntryOut.Size != 0 || cache.IsInodeDirty(inode) {
		t.Fatalf("after Create(O_TRUNC): inode=%d size=%d dirty=%v, want inode=%d size=0 dirty=false",
			truncated.EntryOut.NodeId, truncated.EntryOut.Size, cache.IsInodeDirty(inode), inode)
	}

	buffer := make([]byte, len(stale))
	result, status := rawFS.Read(nil, &fuse.ReadIn{InHeader: fuse.InHeader{NodeId: inode}, Size: uint32(len(buffer))}, buffer)
	if status != fuse.OK {
		t.Fatalf("Read after Create(O_TRUNC) failed: %v", status)
	}
	if data, _ := result.Bytes(buffer); len(data) != 0 {
		t.Fatalf("Read after Create(O_TRUNC) = %q, want empty", data)
	}

	if status := rawFS.Fsync(nil, &fuse.FsyncIn{InHeader: fuse.InHeader{NodeId: inode}}); status != fuse.OK {
		t.Fatalf("Fsync failed: %v", status)
	}
	if got := readControllerFile(t, client, volumeID, inode, int64(len(stale))); len(got) != 0 {
		t.Fatalf("controller ReadFile after Fsync = %q, want empty", got)
	}
}

func TestDeletedDirtyInodes_DiscardAndSync(t *testing.T) {
	client, cleanup := createTestClient(t)
	defer cleanup()

	const volumeID = "vol-deleted-dirty"
	cache := NewNodeCache(16 * 1024 * 1024)
	rawFS := NewObjectFS(client, volumeID, pb.WriteMode_FSYNC, cache)
	rawFS.SetSyncOnClose(false)

	// 1. Unlink on closed dirty file discards local dirty cache.
	unlinkedInode, unlinkedHandle := createDirtyTestFile(t, rawFS, "unlinked.txt", []byte("gone"))
	rawFS.Release(nil, &fuse.ReleaseIn{InHeader: fuse.InHeader{NodeId: unlinkedInode}, Fh: unlinkedHandle})
	if status := rawFS.Unlink(nil, &fuse.InHeader{NodeId: fuse.FUSE_ROOT_ID}, "unlinked.txt"); status != fuse.OK {
		t.Fatalf("Unlink failed: %v", status)
	}
	if cache.IsInodeDirty(unlinkedInode) {
		t.Fatalf("expected closed unlinked inode %d to be discarded", unlinkedInode)
	}

	// 2. Overwriting Rename discards overwritten closed dirty target.
	targetInode, targetHandle := createDirtyTestFile(t, rawFS, "dst.txt", []byte("old-dst"))
	sourcePayload := []byte("new-src")
	sourceInode, sourceHandle := createDirtyTestFile(t, rawFS, "src.txt", sourcePayload)
	rawFS.Release(nil, &fuse.ReleaseIn{InHeader: fuse.InHeader{NodeId: targetInode}, Fh: targetHandle})
	rawFS.Release(nil, &fuse.ReleaseIn{InHeader: fuse.InHeader{NodeId: sourceInode}, Fh: sourceHandle})
	if status := rawFS.Rename(nil, &fuse.RenameIn{
		InHeader: fuse.InHeader{NodeId: fuse.FUSE_ROOT_ID},
		Newdir:   fuse.FUSE_ROOT_ID,
	}, "src.txt", "dst.txt"); status != fuse.OK {
		t.Fatalf("Rename failed: %v", status)
	}
	if cache.IsInodeDirty(targetInode) {
		t.Fatalf("expected overwritten target inode %d to be discarded", targetInode)
	}

	// 3. Open-unlinked dirty file stays dirty while open and is discarded on Release.
	orphanInode, orphanHandle := createDirtyTestFile(t, rawFS, "orphan.txt", []byte("orphan"))
	if status := rawFS.Unlink(nil, &fuse.InHeader{NodeId: fuse.FUSE_ROOT_ID}, "orphan.txt"); status != fuse.OK {
		t.Fatalf("Unlink(orphan.txt) failed: %v", status)
	}
	if !cache.IsInodeDirty(orphanInode) {
		t.Fatalf("expected open orphan inode %d to stay dirty while open", orphanInode)
	}
	rawFS.Release(nil, &fuse.ReleaseIn{InHeader: fuse.InHeader{NodeId: orphanInode}, Fh: orphanHandle})
	if cache.IsInodeDirty(orphanInode) {
		t.Fatalf("expected orphan inode %d to be discarded on Release", orphanInode)
	}

	// 4. Remotely deleted dirty inode (still dirty locally) must be skipped on ENOENT
	// across syncClosedInodes, syncVolumeNonBlocking, and syncVolumeBlocking without wedging survivors.
	rawFS.SetSyncOnClose(true)
	remoteVictimInode, remoteVictimHandle := createDirtyTestFile(t, rawFS, "remote.txt", []byte("remote-gone"))
	survivorPayload := []byte("survivor-ok")
	survivorInode, survivorHandle := createDirtyTestFile(t, rawFS, "survivor.txt", survivorPayload)
	rawFS.Release(nil, &fuse.ReleaseIn{InHeader: fuse.InHeader{NodeId: remoteVictimInode}, Fh: remoteVictimHandle})
	rawFS.Release(nil, &fuse.ReleaseIn{InHeader: fuse.InHeader{NodeId: survivorInode}, Fh: survivorHandle})

	unlinkResponse, err := client.Unlink(t.Context(), &pb.UnlinkRequest{
		VolumeId:    volumeID,
		ParentInode: 1,
		Name:        "remote.txt",
	})
	if err != nil || unlinkResponse.GetError() != 0 {
		t.Fatalf("controller Unlink failed: err=%v errno=%d", err, unlinkResponse.GetError())
	}

	if err := rawFS.syncClosedInodes(t.Context()); err != nil {
		t.Fatalf("syncClosedInodes failed: %v", err)
	}
	if err := rawFS.syncVolumeNonBlocking(t.Context(), pb.FsyncRequest_SYNC_TRIGGER_PERIODIC); err != nil {
		t.Fatalf("syncVolumeNonBlocking failed: %v", err)
	}
	if err := rawFS.syncVolumeBlocking(t.Context(), pb.FsyncRequest_SYNC_TRIGGER_CLIENT_REQUEST); err != nil {
		t.Fatalf("syncVolumeBlocking failed: %v", err)
	}
	if cache.GetDirtyBytes() != 0 {
		t.Fatalf("GetDirtyBytes after syncs = %d, want 0", cache.GetDirtyBytes())
	}
	if got := readControllerFile(t, client, volumeID, sourceInode, int64(len(sourcePayload))); !bytes.Equal(got, sourcePayload) {
		t.Fatalf("controller ReadFile(dst) = %q, want %q", got, sourcePayload)
	}
	if got := readControllerFile(t, client, volumeID, survivorInode, int64(len(survivorPayload))); !bytes.Equal(got, survivorPayload) {
		t.Fatalf("controller ReadFile(survivor) = %q, want %q", got, survivorPayload)
	}
}

func TestFillAttrOut_PreservesNewerControllerCtime(t *testing.T) {
	cache := NewNodeCache(1024 * 1024)
	rawFS := &ObjectFS{cache: cache, inodeAttrs: make(map[uint64]*pb.Inode)}

	const inode uint64 = 42
	dirtyTime := time.Unix(1700000100, 500000000)
	if _, ok := cache.WriteAt(inode, 0, []byte("dirty"), 0, ChunkBase{}, dirtyTime); !ok {
		t.Fatal("WriteAt failed")
	}

	// Controller Ctime newer than dirty ModTime must be preserved.
	newerCtime := time.Unix(1700000200, 750000000)
	var out fuse.Attr
	rawFS.fillAttrOut(&pb.EntryAttr{
		Inode: &pb.Inode{
			Ino:   proto.Uint64(inode),
			Mode:  syscall.S_IFREG | 0644,
			Mtime: timestamppb.New(time.Unix(1700000050, 0)),
			Ctime: timestamppb.New(newerCtime),
		},
	}, &out)
	if out.Ctime != uint64(newerCtime.Unix()) || out.Ctimensec != uint32(newerCtime.Nanosecond()) {
		t.Fatalf("Ctime regressed to %d.%d, want %d.%d", out.Ctime, out.Ctimensec, newerCtime.Unix(), newerCtime.Nanosecond())
	}

	// Controller Ctime older than dirty ModTime must advance to dirty ModTime.
	rawFS.fillAttrOut(&pb.EntryAttr{
		Inode: &pb.Inode{
			Ino:   proto.Uint64(inode),
			Mode:  syscall.S_IFREG | 0644,
			Mtime: timestamppb.New(time.Unix(1700000050, 0)),
			Ctime: timestamppb.New(time.Unix(1700000050, 0)),
		},
	}, &out)
	if out.Ctime != uint64(dirtyTime.Unix()) || out.Ctimensec != uint32(dirtyTime.Nanosecond()) {
		t.Fatalf("Ctime = %d.%d, want dirty ModTime %d.%d", out.Ctime, out.Ctimensec, dirtyTime.Unix(), dirtyTime.Nanosecond())
	}
}

type reconnectWatchClient struct {
	pb.ObjectFSControllerClient
	mu      sync.Mutex
	streams []*fakeStartWatcherStream
}

func (c *reconnectWatchClient) WatchVolume(ctx context.Context, in *pb.WatchVolumeRequest, opts ...grpc.CallOption) (grpc.ServerStreamingClient[pb.WatchVolumeResponse], error) {
	c.mu.Lock()
	var stream *fakeStartWatcherStream
	if len(c.streams) > 0 {
		stream = c.streams[0]
		c.streams = c.streams[1:]
	}
	c.mu.Unlock()
	if stream == nil {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return stream, nil
}

func TestStartWatcher_ReconnectClearsInodeAttrs(t *testing.T) {
	cache := NewNodeCache(1024 * 1024)
	rawFS := &ObjectFS{
		manifests:  make(map[uint64]*fileManifest),
		inodeAttrs: make(map[uint64]*pb.Inode),
	}
	rawFS.recordInodeAttr(&pb.Inode{Ino: proto.Uint64(42), XattrCount: proto.Uint32(0)})
	if !rawFS.isXattrCountZero(42) {
		t.Fatal("expected cached XattrCount == 0 before reconnect")
	}

	stream1 := &fakeStartWatcherStream{
		recvCh:          make(chan *pb.WatchVolumeResponse, 1),
		firstRecvCalled: make(chan struct{}),
	}
	stream2 := &fakeStartWatcherStream{
		recvCh:          make(chan *pb.WatchVolumeResponse, 1),
		firstRecvCalled: make(chan struct{}),
	}
	defer close(stream2.recvCh)
	watchCtx, cancelWatch := context.WithCancel(t.Context())
	defer cancelWatch()
	StartWatcher(watchCtx, &reconnectWatchClient{streams: []*fakeStartWatcherStream{stream1, stream2}},
		"vol-reconnect", "node-1", pb.ConsistencyMode_STANDARD, cache, rawFS)

	stream1.recvCh <- &pb.WatchVolumeResponse{EventType: pb.WatchEventType_EVENT_BOOKMARK}
	<-stream1.firstRecvCalled
	close(stream1.recvCh)

	<-stream2.firstRecvCalled
	stream2.recvCh <- &pb.WatchVolumeResponse{EventType: pb.WatchEventType_EVENT_BOOKMARK}

	deadline := time.Now().Add(5 * time.Second)
	for rawFS.isXattrCountZero(42) && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if rawFS.isXattrCountZero(42) {
		t.Fatal("expected StartWatcher reconnect to clear fs.inodeAttrs")
	}
}

type epochShiftClient struct {
	pb.ObjectFSControllerClient
	mu           sync.Mutex
	injectedDrop bool
}

func (c *epochShiftClient) WriteFile(ctx context.Context, in *pb.WriteFileRequest, opts ...grpc.CallOption) (*pb.WriteFileResponse, error) {
	c.mu.Lock()
	if !c.injectedDrop {
		// Drop the first inode's staged write and report epoch 1, simulating a
		// controller restart to epoch 2 before the second inode is pushed.
		c.injectedDrop = true
		c.mu.Unlock()
		return &pb.WriteFileResponse{
			BytesWritten: int64(len(in.GetData())),
			NewSize:      in.GetOffset() + int64(len(in.GetData())),
			StagingEpoch: 1,
		}, nil
	}
	c.mu.Unlock()

	response, err := c.ObjectFSControllerClient.WriteFile(ctx, in, opts...)
	if err != nil || response.GetError() != 0 {
		return response, err
	}
	response.StagingEpoch = 2
	return response, nil
}

func (c *epochShiftClient) Fsync(ctx context.Context, in *pb.FsyncRequest, opts ...grpc.CallOption) (*pb.FsyncResponse, error) {
	if in.GetStagingEpoch() != 0 && in.GetStagingEpoch() != 2 {
		return &pb.FsyncResponse{Error: int32(syscall.ESTALE), StagingEpoch: 2}, nil
	}
	forwarded := proto.CloneOf(in)
	forwarded.StagingEpoch = 0
	response, err := c.ObjectFSControllerClient.Fsync(ctx, forwarded, opts...)
	if err != nil || response.GetError() != 0 {
		return response, err
	}
	response.StagingEpoch = 2
	return response, nil
}

func TestSyncVolume_StagingEpochChangeMidPassRetries(t *testing.T) {
	for _, blocking := range []bool{true, false} {
		name := "nonblocking"
		if blocking {
			name = "blocking"
		}
		t.Run(name, func(t *testing.T) {
			baseClient, cleanup := createTestClient(t)
			defer cleanup()

			volumeID := "vol-epoch-shift-" + name
			cache := NewNodeCache(16 * 1024 * 1024)
			rawFS := NewObjectFS(&epochShiftClient{ObjectFSControllerClient: baseClient}, volumeID, pb.WriteMode_FSYNC, cache)
			rawFS.SetSyncOnClose(false)

			payloadA := []byte("inode-A-must-not-be-lost")
			payloadB := []byte("inode-B-new-epoch")
			inodeA, handleA := createDirtyTestFile(t, rawFS, "a.txt", payloadA)
			inodeB, handleB := createDirtyTestFile(t, rawFS, "b.txt", payloadB)
			rawFS.Release(nil, &fuse.ReleaseIn{InHeader: fuse.InHeader{NodeId: inodeA}, Fh: handleA})
			rawFS.Release(nil, &fuse.ReleaseIn{InHeader: fuse.InHeader{NodeId: inodeB}, Fh: handleB})

			var err error
			if blocking {
				err = rawFS.syncVolumeBlocking(t.Context(), pb.FsyncRequest_SYNC_TRIGGER_CLIENT_REQUEST)
			} else {
				err = rawFS.syncVolumeNonBlocking(t.Context(), pb.FsyncRequest_SYNC_TRIGGER_PERIODIC)
			}
			if err != nil {
				t.Fatalf("syncVolume(%s) failed: %v", name, err)
			}
			if !blocking {
				if synced, syncErr := baseClient.Fsync(t.Context(), &pb.FsyncRequest{VolumeId: volumeID, Inode: 1, Blocking: true}); syncErr != nil || synced.GetError() != 0 {
					t.Fatalf("controller Fsync failed: err=%v errno=%d", syncErr, synced.GetError())
				}
			}

			if got := readControllerFile(t, baseClient, volumeID, inodeA, int64(len(payloadA))); !bytes.Equal(got, payloadA) {
				t.Fatalf("ReadFile(a.txt) = %q, want %q", got, payloadA)
			}
			if got := readControllerFile(t, baseClient, volumeID, inodeB, int64(len(payloadB))); !bytes.Equal(got, payloadB) {
				t.Fatalf("ReadFile(b.txt) = %q, want %q", got, payloadB)
			}
		})
	}
}
