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
	"net"
	"sync"
	"syscall"
	"testing"
	"time"

	pb "github.com/gke-labs/in-cluster-storage/pkg/api/objectfs/v1alpha1"
	"github.com/gke-labs/in-cluster-storage/pkg/objectfs/controller"
	"github.com/gke-labs/in-cluster-storage/pkg/objectfs/controller/controllertest"
	"github.com/hanwen/go-fuse/v2/fuse"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
)

type rpcTraceClient struct {
	pb.ObjectFSControllerClient
	mu          sync.Mutex
	calls       []string
	writeCount  int
	fsyncReqs   []*pb.FsyncRequest
	onWriteDone func(inode uint64)
}

func (c *rpcTraceClient) reset() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.calls = nil
	c.writeCount = 0
	c.fsyncReqs = nil
}

func (c *rpcTraceClient) snapshot() (calls []string, writeCount int, fsyncReqs []*pb.FsyncRequest) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]string(nil), c.calls...), c.writeCount, append([]*pb.FsyncRequest(nil), c.fsyncReqs...)
}

func (c *rpcTraceClient) WriteFile(ctx context.Context, in *pb.WriteFileRequest, opts ...grpc.CallOption) (*pb.WriteFileResponse, error) {
	c.mu.Lock()
	c.calls = append(c.calls, "WriteFile")
	c.writeCount++
	hook := c.onWriteDone
	c.mu.Unlock()

	resp, err := c.ObjectFSControllerClient.WriteFile(ctx, in, opts...)
	if hook != nil {
		hook(in.GetInode())
	}
	return resp, err
}

func (c *rpcTraceClient) Fsync(ctx context.Context, in *pb.FsyncRequest, opts ...grpc.CallOption) (*pb.FsyncResponse, error) {
	c.mu.Lock()
	c.calls = append(c.calls, "Fsync")
	c.fsyncReqs = append(c.fsyncReqs, in)
	c.mu.Unlock()
	return c.ObjectFSControllerClient.Fsync(ctx, in, opts...)
}

func (c *rpcTraceClient) TruncateFile(ctx context.Context, in *pb.TruncateFileRequest, opts ...grpc.CallOption) (*pb.TruncateFileResponse, error) {
	c.mu.Lock()
	c.calls = append(c.calls, "TruncateFile")
	c.mu.Unlock()
	return c.ObjectFSControllerClient.TruncateFile(ctx, in, opts...)
}

func (c *rpcTraceClient) SetAttr(ctx context.Context, in *pb.SetAttrRequest, opts ...grpc.CallOption) (*pb.SetAttrResponse, error) {
	c.mu.Lock()
	c.calls = append(c.calls, "SetAttr")
	c.mu.Unlock()
	return c.ObjectFSControllerClient.SetAttr(ctx, in, opts...)
}

func (c *rpcTraceClient) PunchHole(ctx context.Context, in *pb.PunchHoleRequest, opts ...grpc.CallOption) (*pb.PunchHoleResponse, error) {
	c.mu.Lock()
	c.calls = append(c.calls, "PunchHole")
	c.mu.Unlock()
	return c.ObjectFSControllerClient.PunchHole(ctx, in, opts...)
}

func (c *rpcTraceClient) Rename(ctx context.Context, in *pb.RenameRequest, opts ...grpc.CallOption) (*pb.RenameResponse, error) {
	c.mu.Lock()
	c.calls = append(c.calls, "Rename")
	c.mu.Unlock()
	return c.ObjectFSControllerClient.Rename(ctx, in, opts...)
}

func (c *rpcTraceClient) Link(ctx context.Context, in *pb.LinkRequest, opts ...grpc.CallOption) (*pb.LinkResponse, error) {
	c.mu.Lock()
	c.calls = append(c.calls, "Link")
	c.mu.Unlock()
	return c.ObjectFSControllerClient.Link(ctx, in, opts...)
}

func (c *rpcTraceClient) SetXAttr(ctx context.Context, in *pb.SetXAttrRequest, opts ...grpc.CallOption) (*pb.SetXAttrResponse, error) {
	c.mu.Lock()
	c.calls = append(c.calls, "SetXAttr")
	c.mu.Unlock()
	return c.ObjectFSControllerClient.SetXAttr(ctx, in, opts...)
}

func (c *rpcTraceClient) RemoveXAttr(ctx context.Context, in *pb.RemoveXAttrRequest, opts ...grpc.CallOption) (*pb.RemoveXAttrResponse, error) {
	c.mu.Lock()
	c.calls = append(c.calls, "RemoveXAttr")
	c.mu.Unlock()
	return c.ObjectFSControllerClient.RemoveXAttr(ctx, in, opts...)
}

func createClientWithBlobDurability(t *testing.T, durability pb.BlobDurability) (pb.ObjectFSControllerClient, func()) {
	t.Helper()
	lis := bufconn.Listen(1024 * 1024)
	grpcServer := grpc.NewServer()
	ctrl := controllertest.NewTestServer(controller.NewMemoryBackend(), controller.WithServerBlobDurability(durability))
	pb.RegisterObjectFSControllerServer(grpcServer, ctrl)
	go func() { _ = grpcServer.Serve(lis) }()

	conn, err := grpc.NewClient("passthrough://bufnet-durability",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) {
			return lis.Dial()
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		grpcServer.Stop()
		_ = ctrl.Close()
		_ = lis.Close()
		t.Fatalf("failed to dial bufnet: %v", err)
	}
	cleanup := func() {
		_ = conn.Close()
		grpcServer.Stop()
		_ = ctrl.Close()
		_ = lis.Close()
	}
	return pb.NewObjectFSControllerClient(conn), cleanup
}

func TestFlushMarksCleanAndPreventsDoubleUploadOnRelease(t *testing.T) {
	modes := []struct {
		name       string
		durability pb.BlobDurability
	}{
		{name: "object_store", durability: pb.BlobDurability_BLOB_DURABILITY_OBJECT_STORE},
		{name: "local", durability: pb.BlobDurability_BLOB_DURABILITY_LOCAL},
		{name: "none", durability: pb.BlobDurability_BLOB_DURABILITY_NONE},
	}

	for _, mode := range modes {
		t.Run(mode.name, func(t *testing.T) {
			baseClient, cleanup := createClientWithBlobDurability(t, mode.durability)
			defer cleanup()

			trace := &rpcTraceClient{ObjectFSControllerClient: baseClient}
			volumeID := "vol-flush-clean-" + mode.name
			cache := NewNodeCache(8 * 1024 * 1024)
			rawFS := NewObjectFS(trace, volumeID, pb.WriteMode_FSYNC, cache)
			rawFS.SetSyncOnClose(true)

			var createOut fuse.CreateOut
			if st := rawFS.Create(nil, &fuse.CreateIn{
				InHeader: fuse.InHeader{NodeId: fuse.FUSE_ROOT_ID},
				Mode:     0644,
			}, "closed.bin", &createOut); st != fuse.OK {
				t.Fatalf("Create failed: %v", st)
			}
			fileID := createOut.EntryOut.NodeId
			fh := createOut.OpenOut.Fh

			payload := bytes.Repeat([]byte("flush-once-"), 1024)
			if written, st := rawFS.Write(nil, &fuse.WriteIn{
				InHeader: fuse.InHeader{NodeId: fileID},
				Fh:       fh,
				Offset:   0,
			}, payload); st != fuse.OK || int(written) != len(payload) {
				t.Fatalf("Write failed: written=%d status=%v", written, st)
			}
			if !cache.IsInodeDirty(fileID) {
				t.Fatalf("expected inode %d to be dirty after Write", fileID)
			}

			trace.reset()

			// Flush (close(2)) pushes once and marks clean without calling Fsync.
			if st := rawFS.Flush(nil, &fuse.FlushIn{
				InHeader: fuse.InHeader{NodeId: fileID},
				Fh:       fh,
			}); st != fuse.OK {
				t.Fatalf("Flush failed: %v", st)
			}
			if cache.IsInodeDirty(fileID) {
				t.Fatalf("expected inode %d to be clean immediately after Flush", fileID)
			}

			// Release followed by syncClosedInodes must not re-upload or call Fsync.
			rawFS.Release(nil, &fuse.ReleaseIn{
				InHeader: fuse.InHeader{NodeId: fileID},
				Fh:       fh,
			})
			if err := rawFS.syncClosedInodes(t.Context()); err != nil {
				t.Fatalf("syncClosedInodes failed: %v", err)
			}

			_, writeCount, fsyncReqs := trace.snapshot()
			if writeCount != 1 {
				t.Fatalf("expected exactly 1 WriteFile RPC across Flush+Release, got %d", writeCount)
			}
			if len(fsyncReqs) != 0 {
				t.Fatalf("expected 0 Fsync RPCs across Flush+Release, got %d", len(fsyncReqs))
			}

			// A second client reading from the controller sees the flushed content immediately.
			got := readControllerFile(t, baseClient, volumeID, fileID, int64(len(payload)))
			if !bytes.Equal(got, payload) {
				t.Fatalf("controller ReadFile mismatch: got %d bytes, want %d bytes", len(got), len(payload))
			}
		})
	}
}

func TestSetAttrAndFallocateNeverFsyncAndSkipFlushOnCleanInode(t *testing.T) {
	baseClient, cleanup := createTestClient(t)
	defer cleanup()

	trace := &rpcTraceClient{ObjectFSControllerClient: baseClient}
	volumeID := "vol-setattr-fallocate-no-fsync"
	cache := NewNodeCache(8 * 1024 * 1024)
	rawFS := NewObjectFS(trace, volumeID, pb.WriteMode_FSYNC, cache)

	var createOut fuse.CreateOut
	if st := rawFS.Create(nil, &fuse.CreateIn{
		InHeader: fuse.InHeader{NodeId: fuse.FUSE_ROOT_ID},
		Mode:     0644,
	}, "file.bin", &createOut); st != fuse.OK {
		t.Fatalf("Create failed: %v", st)
	}
	fileID := createOut.EntryOut.NodeId

	// Clean inode: SetAttr(size), SetAttr(attrs), Fallocate(mode 0, ZERO_RANGE, PUNCH_HOLE)
	// must send zero WriteFile and zero Fsync RPCs.
	trace.reset()
	var attrOut fuse.AttrOut
	if st := rawFS.SetAttr(nil, &fuse.SetAttrIn{
		SetAttrInCommon: fuse.SetAttrInCommon{
			InHeader: fuse.InHeader{NodeId: fileID},
			Valid:    fuse.FATTR_SIZE,
			Size:     16384,
		},
	}, &attrOut); st != fuse.OK {
		t.Fatalf("SetAttr(size) on clean inode failed: %v", st)
	}
	if st := rawFS.SetAttr(nil, &fuse.SetAttrIn{
		SetAttrInCommon: fuse.SetAttrInCommon{
			InHeader: fuse.InHeader{NodeId: fileID},
			Valid:    fuse.FATTR_MODE,
			Mode:     0600,
		},
	}, &attrOut); st != fuse.OK {
		t.Fatalf("SetAttr(mode) on clean inode failed: %v", st)
	}
	if st := rawFS.Fallocate(nil, &fuse.FallocateIn{
		InHeader: fuse.InHeader{NodeId: fileID},
		Offset:   0,
		Length:   32768,
		Mode:     0,
	}); st != fuse.OK {
		t.Fatalf("Fallocate(mode 0) on clean inode failed: %v", st)
	}
	if st := rawFS.Fallocate(nil, &fuse.FallocateIn{
		InHeader: fuse.InHeader{NodeId: fileID},
		Offset:   0,
		Length:   4096,
		Mode:     fallocZeroRange,
	}); st != fuse.OK {
		t.Fatalf("Fallocate(ZERO_RANGE) on clean inode failed: %v", st)
	}
	if st := rawFS.Fallocate(nil, &fuse.FallocateIn{
		InHeader: fuse.InHeader{NodeId: fileID},
		Offset:   4096,
		Length:   4096,
		Mode:     fallocPunchHole | fallocKeepSize,
	}); st != fuse.OK {
		t.Fatalf("Fallocate(PUNCH_HOLE) on clean inode failed: %v", st)
	}

	_, writeCount, fsyncReqs := trace.snapshot()
	if writeCount != 0 {
		t.Fatalf("expected 0 WriteFile RPCs on clean inode operations, got %d", writeCount)
	}
	if len(fsyncReqs) != 0 {
		t.Fatalf("expected 0 Fsync RPCs on clean inode operations, got %d", len(fsyncReqs))
	}

	// Dirty inode: each mutation must flush via WriteFile before mutating, with 0 Fsync RPCs.
	dirtyOps := []struct {
		name         string
		expectedLast string
		run          func() fuse.Status
	}{
		{
			name:         "SetAttr_Size",
			expectedLast: "TruncateFile",
			run: func() fuse.Status {
				var out fuse.AttrOut
				return rawFS.SetAttr(nil, &fuse.SetAttrIn{
					SetAttrInCommon: fuse.SetAttrInCommon{
						InHeader: fuse.InHeader{NodeId: fileID},
						Valid:    fuse.FATTR_SIZE,
						Size:     8192,
					},
				}, &out)
			},
		},
		{
			name:         "SetAttr_Mtime",
			expectedLast: "SetAttr",
			run: func() fuse.Status {
				var out fuse.AttrOut
				return rawFS.SetAttr(nil, &fuse.SetAttrIn{
					SetAttrInCommon: fuse.SetAttrInCommon{
						InHeader: fuse.InHeader{NodeId: fileID},
						Valid:    fuse.FATTR_MTIME,
						Mtime:    1700000000,
					},
				}, &out)
			},
		},
		{
			name:         "Fallocate_PunchHole",
			expectedLast: "PunchHole",
			run: func() fuse.Status {
				return rawFS.Fallocate(nil, &fuse.FallocateIn{
					InHeader: fuse.InHeader{NodeId: fileID},
					Offset:   0,
					Length:   1024,
					Mode:     fallocPunchHole | fallocKeepSize,
				})
			},
		},
		{
			name:         "Fallocate_ZeroRange",
			expectedLast: "PunchHole",
			run: func() fuse.Status {
				return rawFS.Fallocate(nil, &fuse.FallocateIn{
					InHeader: fuse.InHeader{NodeId: fileID},
					Offset:   1024,
					Length:   1024,
					Mode:     fallocZeroRange,
				})
			},
		},
		{
			name:         "Fallocate_Grow",
			expectedLast: "TruncateFile",
			run: func() fuse.Status {
				return rawFS.Fallocate(nil, &fuse.FallocateIn{
					InHeader: fuse.InHeader{NodeId: fileID},
					Offset:   0,
					Length:   16384,
					Mode:     0,
				})
			},
		},
	}

	for _, op := range dirtyOps {
		t.Run(op.name, func(t *testing.T) {
			if _, st := rawFS.Write(nil, &fuse.WriteIn{
				InHeader: fuse.InHeader{NodeId: fileID},
				Offset:   0,
			}, []byte("dirty-before-"+op.name)); st != fuse.OK {
				t.Fatalf("Write failed: %v", st)
			}
			trace.reset()
			if st := op.run(); st != fuse.OK {
				t.Fatalf("%s failed: %v", op.name, st)
			}
			calls, writes, fsyncs := trace.snapshot()
			if writes != 1 {
				t.Fatalf("%s: expected 1 WriteFile flush, got %d (calls=%v)", op.name, writes, calls)
			}
			if len(fsyncs) != 0 {
				t.Fatalf("%s: expected 0 Fsync RPCs, got %d", op.name, len(fsyncs))
			}
			if len(calls) != 2 || calls[0] != "WriteFile" || calls[1] != op.expectedLast {
				t.Fatalf("%s: call order = %v, want [WriteFile %s]", op.name, calls, op.expectedLast)
			}
			if cache.IsInodeDirty(fileID) {
				t.Fatalf("%s: expected inode to be clean after flush+mutation", op.name)
			}
		})
	}
}

func TestRenameLinkXAttrFlushDirtyInodeWithoutFsync(t *testing.T) {
	baseClient, cleanup := createTestClient(t)
	defer cleanup()

	trace := &rpcTraceClient{ObjectFSControllerClient: baseClient}
	volumeID := "vol-meta-ops-flush"
	cache := NewNodeCache(8 * 1024 * 1024)
	rawFS := NewObjectFS(trace, volumeID, pb.WriteMode_FSYNC, cache)

	// 1. Rename flushes dirty source inode before Rename RPC.
	var createOut fuse.CreateOut
	if st := rawFS.Create(nil, &fuse.CreateIn{
		InHeader: fuse.InHeader{NodeId: fuse.FUSE_ROOT_ID},
		Mode:     0644,
	}, "src.txt", &createOut); st != fuse.OK {
		t.Fatalf("Create src.txt failed: %v", st)
	}
	fileID := createOut.EntryOut.NodeId
	payload1 := []byte("dirty-before-rename")
	if _, st := rawFS.Write(nil, &fuse.WriteIn{
		InHeader: fuse.InHeader{NodeId: fileID},
		Offset:   0,
	}, payload1); st != fuse.OK {
		t.Fatalf("Write failed: %v", st)
	}

	trace.reset()
	if st := rawFS.Rename(nil, &fuse.RenameIn{
		InHeader: fuse.InHeader{NodeId: fuse.FUSE_ROOT_ID},
		Newdir:   fuse.FUSE_ROOT_ID,
	}, "src.txt", "dst.txt"); st != fuse.OK {
		t.Fatalf("Rename failed: %v", st)
	}
	calls, writes, fsyncs := trace.snapshot()
	if len(calls) != 2 || calls[0] != "WriteFile" || calls[1] != "Rename" || writes != 1 || len(fsyncs) != 0 {
		t.Fatalf("Rename on dirty inode: calls=%v writes=%d fsyncs=%d, want [WriteFile Rename]", calls, writes, len(fsyncs))
	}
	if cache.IsInodeDirty(fileID) {
		t.Fatalf("expected inode %d to be clean after Rename", fileID)
	}
	if got := readControllerFile(t, baseClient, volumeID, fileID, int64(len(payload1))); !bytes.Equal(got, payload1) {
		t.Fatalf("controller ReadFile after Rename = %q, want %q", got, payload1)
	}

	// Clean Rename must not send WriteFile or Fsync.
	trace.reset()
	if st := rawFS.Rename(nil, &fuse.RenameIn{
		InHeader: fuse.InHeader{NodeId: fuse.FUSE_ROOT_ID},
		Newdir:   fuse.FUSE_ROOT_ID,
	}, "dst.txt", "dst2.txt"); st != fuse.OK {
		t.Fatalf("clean Rename failed: %v", st)
	}
	calls, writes, fsyncs = trace.snapshot()
	if writes != 0 || len(fsyncs) != 0 {
		t.Fatalf("clean Rename: calls=%v writes=%d fsyncs=%d, want 0 writes and 0 fsyncs", calls, writes, len(fsyncs))
	}

	// 2. Link flushes dirty target inode before Link RPC.
	payload2 := []byte("dirty-before-link-payload")
	if _, st := rawFS.Write(nil, &fuse.WriteIn{
		InHeader: fuse.InHeader{NodeId: fileID},
		Offset:   0,
	}, payload2); st != fuse.OK {
		t.Fatalf("Write before Link failed: %v", st)
	}
	trace.reset()
	var linkOut fuse.EntryOut
	if st := rawFS.Link(nil, &fuse.LinkIn{
		InHeader:  fuse.InHeader{NodeId: fuse.FUSE_ROOT_ID},
		Oldnodeid: fileID,
	}, "hardlink.txt", &linkOut); st != fuse.OK {
		t.Fatalf("Link failed: %v", st)
	}
	calls, writes, fsyncs = trace.snapshot()
	if len(calls) != 2 || calls[0] != "WriteFile" || calls[1] != "Link" || writes != 1 || len(fsyncs) != 0 {
		t.Fatalf("Link on dirty inode: calls=%v writes=%d fsyncs=%d, want [WriteFile Link]", calls, writes, len(fsyncs))
	}
	if linkOut.Size != uint64(len(payload2)) {
		t.Fatalf("Link EntryOut.Size = %d, want %d", linkOut.Size, len(payload2))
	}
	if cache.IsInodeDirty(fileID) {
		t.Fatalf("expected inode %d to be clean after Link", fileID)
	}

	// 3. SetXAttr flushes dirty target inode before SetXAttr RPC.
	payload3 := []byte("dirty-before-setxattr-payload")
	if _, st := rawFS.Write(nil, &fuse.WriteIn{
		InHeader: fuse.InHeader{NodeId: fileID},
		Offset:   0,
	}, payload3); st != fuse.OK {
		t.Fatalf("Write before SetXAttr failed: %v", st)
	}
	trace.reset()
	if st := rawFS.SetXAttr(nil, &fuse.SetXAttrIn{
		InHeader: fuse.InHeader{NodeId: fileID},
	}, "user.tag", []byte("v1")); st != fuse.OK {
		t.Fatalf("SetXAttr failed: %v", st)
	}
	calls, writes, fsyncs = trace.snapshot()
	if len(calls) != 2 || calls[0] != "WriteFile" || calls[1] != "SetXAttr" || writes != 1 || len(fsyncs) != 0 {
		t.Fatalf("SetXAttr on dirty inode: calls=%v writes=%d fsyncs=%d, want [WriteFile SetXAttr]", calls, writes, len(fsyncs))
	}
	if cache.IsInodeDirty(fileID) {
		t.Fatalf("expected inode %d to be clean after SetXAttr", fileID)
	}
	if got := readControllerFile(t, baseClient, volumeID, fileID, int64(len(payload3))); !bytes.Equal(got, payload3) {
		t.Fatalf("controller ReadFile after SetXAttr = %q, want %q", got, payload3)
	}

	// 4. RemoveXAttr flushes dirty target inode before RemoveXAttr RPC.
	payload4 := []byte("dirty-before-removexattr-payload")
	if _, st := rawFS.Write(nil, &fuse.WriteIn{
		InHeader: fuse.InHeader{NodeId: fileID},
		Offset:   0,
	}, payload4); st != fuse.OK {
		t.Fatalf("Write before RemoveXAttr failed: %v", st)
	}
	trace.reset()
	if st := rawFS.RemoveXAttr(nil, &fuse.InHeader{NodeId: fileID}, "user.tag"); st != fuse.OK {
		t.Fatalf("RemoveXAttr failed: %v", st)
	}
	calls, writes, fsyncs = trace.snapshot()
	if len(calls) != 2 || calls[0] != "WriteFile" || calls[1] != "RemoveXAttr" || writes != 1 || len(fsyncs) != 0 {
		t.Fatalf("RemoveXAttr on dirty inode: calls=%v writes=%d fsyncs=%d, want [WriteFile RemoveXAttr]", calls, writes, len(fsyncs))
	}
	if cache.IsInodeDirty(fileID) {
		t.Fatalf("expected inode %d to be clean after RemoveXAttr", fileID)
	}
	if got := readControllerFile(t, baseClient, volumeID, fileID, int64(len(payload4))); !bytes.Equal(got, payload4) {
		t.Fatalf("controller ReadFile after RemoveXAttr = %q, want %q", got, payload4)
	}
}

func TestWriteDirtyOverflowFlushesWithoutFsync(t *testing.T) {
	baseClient, cleanup := createTestClient(t)
	defer cleanup()

	trace := &rpcTraceClient{ObjectFSControllerClient: baseClient}
	volumeID := "vol-write-overflow-no-fsync"
	// Small 128 KiB cache so 4 x 64 KiB writes trigger WouldDirtyOverflow.
	cache := NewNodeCache(128 * 1024)
	rawFS := NewObjectFS(trace, volumeID, pb.WriteMode_FSYNC, cache)

	var createOut fuse.CreateOut
	if st := rawFS.Create(nil, &fuse.CreateIn{
		InHeader: fuse.InHeader{NodeId: fuse.FUSE_ROOT_ID},
		Mode:     0644,
	}, "big.bin", &createOut); st != fuse.OK {
		t.Fatalf("Create failed: %v", st)
	}
	fileID := createOut.EntryOut.NodeId

	chunkSize := 64 * 1024
	total := make([]byte, 4*chunkSize)
	for i := range total {
		total[i] = byte((i*31 + 7) & 0xff)
	}

	trace.reset()
	for i := 0; i < 4; i++ {
		off := uint64(i * chunkSize)
		chunk := total[i*chunkSize : (i+1)*chunkSize]
		if written, st := rawFS.Write(nil, &fuse.WriteIn{
			InHeader: fuse.InHeader{NodeId: fileID},
			Offset:   off,
		}, chunk); st != fuse.OK || int(written) != len(chunk) {
			t.Fatalf("Write chunk %d failed: written=%d status=%v", i, written, st)
		}
	}

	_, writeCount, fsyncReqs := trace.snapshot()
	if writeCount == 0 {
		t.Fatalf("expected WouldDirtyOverflow to flush via WriteFile")
	}
	if len(fsyncReqs) != 0 {
		t.Fatalf("expected 0 Fsync RPCs on Write dirty overflow, got %d", len(fsyncReqs))
	}

	if st := rawFS.Flush(nil, &fuse.FlushIn{InHeader: fuse.InHeader{NodeId: fileID}}); st != fuse.OK {
		t.Fatalf("final Flush failed: %v", st)
	}
	got := readControllerFile(t, baseClient, volumeID, fileID, int64(len(total)))
	if !bytes.Equal(got, total) {
		t.Fatalf("controller ReadFile mismatch after dirty-overflow writes")
	}
}

func TestFlushInvalidatesManifestBeforeMarkingClean(t *testing.T) {
	ctx := t.Context()
	baseClient, cleanup := createTestClient(t)
	defer cleanup()

	diskCache, err := NewDiskBlobCache(ctx, t.TempDir(), 16*1024*1024)
	if err != nil {
		t.Fatalf("NewDiskBlobCache failed: %v", err)
	}
	defer diskCache.Close()

	volumeID := "vol-manifest-inval-order"
	cache := NewNodeCache(8 * 1024 * 1024)
	rawFS := NewObjectFS(baseClient, volumeID, pb.WriteMode_FSYNC, cache)
	rawFS.SetDiskBlobCache(diskCache)

	var createOut fuse.CreateOut
	if st := rawFS.Create(nil, &fuse.CreateIn{
		InHeader: fuse.InHeader{NodeId: fuse.FUSE_ROOT_ID},
		Mode:     0644,
	}, "overwrite.bin", &createOut); st != fuse.OK {
		t.Fatalf("Create failed: %v", st)
	}
	fileID := createOut.EntryOut.NodeId

	// Write initial 128 KiB payload and flush so chunks are in DiskBlobCache and manifest is loadable.
	v1 := bytes.Repeat([]byte("A"), 128*1024)
	if _, st := rawFS.Write(nil, &fuse.WriteIn{
		InHeader: fuse.InHeader{NodeId: fileID},
		Offset:   0,
	}, v1); st != fuse.OK {
		t.Fatalf("Write v1 failed: %v", st)
	}
	if st := rawFS.Flush(nil, &fuse.FlushIn{InHeader: fuse.InHeader{NodeId: fileID}}); st != fuse.OK {
		t.Fatalf("Flush v1 failed: %v", st)
	}

	// Read v1 so the v1 manifest is populated in rawFS.manifests.
	buf := make([]byte, len(v1))
	res, st := rawFS.Read(nil, &fuse.ReadIn{
		InHeader: fuse.InHeader{NodeId: fileID},
		Offset:   0,
		Size:     uint32(len(v1)),
	}, buf)
	if st != fuse.OK {
		t.Fatalf("Read v1 failed: %v", st)
	}
	gotV1, _ := res.Bytes(buf)
	if !bytes.Equal(gotV1, v1) {
		t.Fatalf("Read v1 mismatch")
	}

	rawFS.manifestMu.RLock()
	_, hadManifest := rawFS.manifests[fileID]
	rawFS.manifestMu.RUnlock()
	if !hadManifest {
		t.Fatalf("expected v1 manifest to be cached after Read")
	}

	// Overwrite with v2 and flush.
	v2 := bytes.Repeat([]byte("B"), 128*1024)
	if _, st := rawFS.Write(nil, &fuse.WriteIn{
		InHeader: fuse.InHeader{NodeId: fileID},
		Offset:   0,
	}, v2); st != fuse.OK {
		t.Fatalf("Write v2 failed: %v", st)
	}
	if st := rawFS.Flush(nil, &fuse.FlushIn{InHeader: fuse.InHeader{NodeId: fileID}}); st != fuse.OK {
		t.Fatalf("Flush v2 failed: %v", st)
	}

	// Manifest must be invalidated and clean RAM entry evicted.
	rawFS.manifestMu.RLock()
	_, stillHasManifest := rawFS.manifests[fileID]
	rawFS.manifestMu.RUnlock()
	if stillHasManifest {
		t.Fatalf("expected cached v1 manifest to be invalidated by Flush")
	}
	if _, ok := cache.Get(fileID); ok {
		t.Fatalf("expected clean RAM entry to be evicted after Flush with DiskBlobCache")
	}

	// Subsequent Read must serve v2 (never stale v1 from manifest/diskCache).
	res2, st := rawFS.Read(nil, &fuse.ReadIn{
		InHeader: fuse.InHeader{NodeId: fileID},
		Offset:   0,
		Size:     uint32(len(v2)),
	}, buf)
	if st != fuse.OK {
		t.Fatalf("Read v2 failed: %v", st)
	}
	gotV2, _ := res2.Bytes(buf)
	if !bytes.Equal(gotV2, v2) {
		t.Fatalf("Read after Flush returned stale data: first byte %q, want 'B'", gotV2[0])
	}
}

func TestFsyncAndFsyncDirIssueBlockingClientRequestFsync(t *testing.T) {
	baseClient, cleanup := createTestClient(t)
	defer cleanup()

	trace := &rpcTraceClient{ObjectFSControllerClient: baseClient}
	volumeID := "vol-fsync-durability"
	cache := NewNodeCache(8 * 1024 * 1024)
	rawFS := NewObjectFS(trace, volumeID, pb.WriteMode_FSYNC, cache)

	var createOut fuse.CreateOut
	if st := rawFS.Create(nil, &fuse.CreateIn{
		InHeader: fuse.InHeader{NodeId: fuse.FUSE_ROOT_ID},
		Mode:     0644,
	}, "durable.txt", &createOut); st != fuse.OK {
		t.Fatalf("Create failed: %v", st)
	}
	fileID := createOut.EntryOut.NodeId

	payload := []byte("durable-payload")
	if _, st := rawFS.Write(nil, &fuse.WriteIn{
		InHeader: fuse.InHeader{NodeId: fileID},
		Offset:   0,
	}, payload); st != fuse.OK {
		t.Fatalf("Write failed: %v", st)
	}

	trace.reset()
	if st := rawFS.Fsync(nil, &fuse.FsyncIn{
		InHeader: fuse.InHeader{NodeId: fileID},
	}); st != fuse.OK {
		t.Fatalf("Fsync failed: %v", st)
	}
	calls, writes, fsyncs := trace.snapshot()
	if len(calls) != 2 || calls[0] != "WriteFile" || calls[1] != "Fsync" || writes != 1 || len(fsyncs) != 1 {
		t.Fatalf("Fsync on dirty file: calls=%v writes=%d fsyncs=%d, want [WriteFile Fsync]", calls, writes, len(fsyncs))
	}
	if !fsyncs[0].GetBlocking() || fsyncs[0].GetTrigger() != pb.FsyncRequest_SYNC_TRIGGER_CLIENT_REQUEST || fsyncs[0].GetInode() != fileID {
		t.Fatalf("unexpected FsyncRequest: %+v", fsyncs[0])
	}
	if cache.IsInodeDirty(fileID) {
		t.Fatalf("expected inode %d to be clean after Fsync", fileID)
	}

	// Fsync on already-clean file sends only Fsync (0 WriteFile).
	trace.reset()
	if st := rawFS.Fsync(nil, &fuse.FsyncIn{
		InHeader: fuse.InHeader{NodeId: fileID},
	}); st != fuse.OK {
		t.Fatalf("Fsync on clean file failed: %v", st)
	}
	calls, writes, fsyncs = trace.snapshot()
	if len(calls) != 1 || calls[0] != "Fsync" || writes != 0 || len(fsyncs) != 1 {
		t.Fatalf("Fsync on clean file: calls=%v writes=%d fsyncs=%d, want [Fsync]", calls, writes, len(fsyncs))
	}

	// FsyncDir sends blocking client-request Fsync for the directory inode.
	trace.reset()
	if st := rawFS.FsyncDir(nil, &fuse.FsyncIn{
		InHeader: fuse.InHeader{NodeId: fuse.FUSE_ROOT_ID},
	}); st != fuse.OK {
		t.Fatalf("FsyncDir failed: %v", st)
	}
	calls, writes, fsyncs = trace.snapshot()
	if len(calls) != 1 || calls[0] != "Fsync" || writes != 0 || len(fsyncs) != 1 {
		t.Fatalf("FsyncDir: calls=%v writes=%d fsyncs=%d, want [Fsync]", calls, writes, len(fsyncs))
	}
	if !fsyncs[0].GetBlocking() || fsyncs[0].GetTrigger() != pb.FsyncRequest_SYNC_TRIGGER_CLIENT_REQUEST || fsyncs[0].GetInode() != fuse.FUSE_ROOT_ID {
		t.Fatalf("unexpected FsyncDir request: %+v", fsyncs[0])
	}
}

func TestFlushDeletedInodeReturnsENOENTAndDiscardsCache(t *testing.T) {
	baseClient, cleanup := createTestClient(t)
	defer cleanup()

	volumeID := "vol-flush-enoent"
	cache := NewNodeCache(8 * 1024 * 1024)
	rawFS := NewObjectFS(baseClient, volumeID, pb.WriteMode_FSYNC, cache)

	var createOut fuse.CreateOut
	if st := rawFS.Create(nil, &fuse.CreateIn{
		InHeader: fuse.InHeader{NodeId: fuse.FUSE_ROOT_ID},
		Mode:     0644,
	}, "gone.txt", &createOut); st != fuse.OK {
		t.Fatalf("Create failed: %v", st)
	}
	fileID := createOut.EntryOut.NodeId
	rawFS.Release(nil, &fuse.ReleaseIn{InHeader: fuse.InHeader{NodeId: fileID}, Fh: createOut.OpenOut.Fh})

	// Delete remotely on controller.
	unlinkResp, err := baseClient.Unlink(t.Context(), &pb.UnlinkRequest{
		VolumeId:    volumeID,
		ParentInode: fuse.FUSE_ROOT_ID,
		Name:        "gone.txt",
	})
	if err != nil || unlinkResp.GetError() != 0 {
		t.Fatalf("controller Unlink failed: err=%v errno=%d", err, unlinkResp.GetError())
	}

	// Dirty local cache directly and call Flush.
	cache.WriteAt(fileID, 0, []byte("orphan"), 0, ChunkBase{}, time.Now())
	if st := rawFS.Flush(nil, &fuse.FlushIn{InHeader: fuse.InHeader{NodeId: fileID}}); st != fuse.Status(syscall.ENOENT) {
		t.Fatalf("Flush on deleted inode = %v, want ENOENT", st)
	}
	if cache.IsInodeDirty(fileID) {
		t.Fatalf("expected deleted inode %d to be discarded from cache", fileID)
	}
}
