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
	"testing"
	"time"

	pb "github.com/gke-labs/in-cluster-storage/pkg/api/objectfs/v1alpha1"
	"github.com/hanwen/go-fuse/v2/fuse"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type fakeUnstableController struct {
	pb.ObjectFSControllerClient

	mu                 sync.Mutex
	verifier           uint64
	nextToken          uint64
	durableToken       uint64
	returnUnstable     bool
	restartAfterWriteN int
	writeCalls         int
	fsyncCalls         int
	lastWriteModTime   *timestamppb.Timestamp
	unstableData       map[uint64][]byte
	durableData        map[uint64][]byte
	watchStreams       []*fakeStartWatcherStream
}

func newFakeUnstableController(verifier uint64, returnUnstable bool) *fakeUnstableController {
	return &fakeUnstableController{
		verifier:       verifier,
		returnUnstable: returnUnstable,
		unstableData:   make(map[uint64][]byte),
		durableData:    make(map[uint64][]byte),
	}
}

func (c *fakeUnstableController) restartLocked() {
	c.verifier++
	c.nextToken = 0
	c.durableToken = 0
	// Simulate controller crash losing un-uploaded local pack contents.
	c.unstableData = make(map[uint64][]byte)
}

func (c *fakeUnstableController) restart() uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.restartLocked()
	return c.verifier
}

func applyBytes(store map[uint64][]byte, inode uint64, offset int64, data []byte) int64 {
	end := int(offset) + len(data)
	buf := store[inode]
	if len(buf) < end {
		grown := make([]byte, end)
		copy(grown, buf)
		buf = grown
	}
	copy(buf[offset:], data)
	store[inode] = buf
	return int64(len(buf))
}

func (c *fakeUnstableController) GetAttr(_ context.Context, in *pb.GetAttrRequest, _ ...grpc.CallOption) (*pb.GetAttrResponse, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	size := int64(max(len(c.durableData[in.GetInode()]), len(c.unstableData[in.GetInode()])))
	ino := in.GetInode()
	return &pb.GetAttrResponse{
		Attr: &pb.EntryAttr{
			Inode: &pb.Inode{Ino: &ino, Size: size, Mode: 0100644},
		},
	}, nil
}

func (c *fakeUnstableController) WriteFile(_ context.Context, in *pb.WriteFileRequest, _ ...grpc.CallOption) (*pb.WriteFileResponse, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.writeCalls++
	var newSize int64
	var token uint64
	verifier := c.verifier
	durableToken := c.durableToken
	if c.returnUnstable {
		newSize = applyBytes(c.unstableData, in.GetInode(), in.GetOffset(), in.GetData())
		c.nextToken++
		token = c.nextToken
	} else {
		newSize = applyBytes(c.durableData, in.GetInode(), in.GetOffset(), in.GetData())
	}
	if c.restartAfterWriteN > 0 && c.writeCalls == c.restartAfterWriteN {
		c.restartAfterWriteN = 0
		c.restartLocked()
	}
	modTime := timestamppb.New(time.Now())
	c.lastWriteModTime = modTime
	return &pb.WriteFileResponse{
		NewSize:           newSize,
		ModTime:           modTime,
		WriteVerifier:     verifier,
		WriteToken:        token,
		DurableWriteToken: durableToken,
	}, nil
}

func (c *fakeUnstableController) Fsync(_ context.Context, _ *pb.FsyncRequest, _ ...grpc.CallOption) (*pb.FsyncResponse, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.fsyncCalls++
	for ino, data := range c.unstableData {
		applyBytes(c.durableData, ino, 0, data)
	}
	c.unstableData = make(map[uint64][]byte)
	c.durableToken = c.nextToken
	return &pb.FsyncResponse{
		Success:           true,
		WriteVerifier:     c.verifier,
		DurableWriteToken: c.durableToken,
	}, nil
}

func (c *fakeUnstableController) WatchVolume(ctx context.Context, _ *pb.WatchVolumeRequest, _ ...grpc.CallOption) (grpc.ServerStreamingClient[pb.WatchVolumeResponse], error) {
	c.mu.Lock()
	var stream *fakeStartWatcherStream
	if len(c.watchStreams) > 0 {
		stream = c.watchStreams[0]
		c.watchStreams = c.watchStreams[1:]
	}
	c.mu.Unlock()
	if stream == nil {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return stream, nil
}

func TestUnstableChunksPinnedUntilDurableAndCleanedOnMutations(t *testing.T) {
	const (
		inode    uint64 = 10
		verifier uint64 = 42
	)
	payload := bytes.Repeat([]byte("U"), 2*int(DefaultChunkSize))
	ctrl := newFakeUnstableController(verifier, true)
	cache := NewNodeCache(4 * int64(DefaultChunkSize))
	rawFS := NewObjectFS(ctrl, "vol-unstable-pin", cache)

	if written, st := rawFS.Write(t.Context(), &fuse.WriteIn{InHeader: fuse.InHeader{NodeId: inode}}, payload); st != fuse.OK || int(written) != len(payload) {
		t.Fatalf("Write = (%d, %v), want (%d, OK)", written, st, len(payload))
	}
	if st := rawFS.Flush(t.Context(), &fuse.FlushIn{InHeader: fuse.InHeader{NodeId: inode}}); st != fuse.OK {
		t.Fatalf("Flush failed: %v", st)
	}

	if cache.IsInodeDirty(inode) {
		t.Fatalf("expected inode %d not dirty after Flush", inode)
	}
	if !cache.HasUnstableChunks(inode) || cache.GetUnstableBytes() != int64(len(payload)) {
		t.Fatalf("expected unstable=%v bytes=%d, want true and %d", cache.HasUnstableChunks(inode), cache.GetUnstableBytes(), len(payload))
	}

	// Unstable entry must survive EvictIfClean, InvalidateAllClean, and LRU pressure.
	cache.EvictIfClean(inode)
	cache.InvalidateAllClean()
	cache.Put(99, bytes.Repeat([]byte("C"), 3*int(DefaultChunkSize)), time.Now(), "")
	if !cache.HasUnstableChunks(inode) {
		t.Fatalf("unstable inode %d was evicted prematurely", inode)
	}

	// Watch EVENT_BOOKMARK confirming durable_write_token marks chunks Clean and evictable.
	handleWatchEvent(t.Context(), &pb.WatchVolumeResponse{
		EventType:         pb.WatchEventType_EVENT_BOOKMARK,
		WriteVerifier:     verifier,
		DurableWriteToken: 1,
	}, cache, []*ObjectFS{rawFS})

	if cache.HasUnstableChunks(inode) || cache.GetUnstableBytes() != 0 {
		t.Fatalf("expected clean after durable bookmark, got unstable=%v bytes=%d", cache.HasUnstableChunks(inode), cache.GetUnstableBytes())
	}
	cache.InvalidateAllClean()
	if _, ok := cache.Get(inode); ok {
		t.Fatalf("expected confirmed clean inode %d to be evicted by InvalidateAllClean", inode)
	}

	// Overwrite via WriteAt, Truncate, and remote InvalidateIfNotDirty must update/drop unstable bytes cleanly.
	if _, st := rawFS.Write(t.Context(), &fuse.WriteIn{InHeader: fuse.InHeader{NodeId: inode}}, payload); st != fuse.OK {
		t.Fatalf("second Write failed: %v", st)
	}
	if st := rawFS.Flush(t.Context(), &fuse.FlushIn{InHeader: fuse.InHeader{NodeId: inode}}); st != fuse.OK {
		t.Fatalf("second Flush failed: %v", st)
	}
	// Truncate drops chunk 1 and shrinks unstableBytes to 1 chunk.
	cache.Truncate(inode, int64(DefaultChunkSize), time.Now())
	if got := cache.GetUnstableBytes(); got != int64(DefaultChunkSize) {
		t.Fatalf("GetUnstableBytes after Truncate = %d, want %d", got, DefaultChunkSize)
	}
	// Overwriting chunk 0 transitions it from Unstable -> Dirty with unstableBytes == 0.
	if _, ok := cache.WriteAt(inode, 0, []byte("overwrite"), int64(DefaultChunkSize), ChunkBase{}, time.Now()); !ok {
		t.Fatalf("WriteAt failed")
	}
	if cache.GetUnstableBytes() != 0 || !cache.IsInodeDirty(inode) {
		t.Fatalf("after WriteAt overwrite: unstableBytes=%d dirty=%v, want 0 and true", cache.GetUnstableBytes(), cache.IsInodeDirty(inode))
	}
	// Flush again: self-originated EVENT_MODIFIED (stream_position=0, matching mtime) preserves unstable entry,
	// while a superseding remote EVENT_MODIFIED drops it cleanly.
	if st := rawFS.Flush(t.Context(), &fuse.FlushIn{InHeader: fuse.InHeader{NodeId: inode}}); st != fuse.OK {
		t.Fatalf("third Flush failed: %v", st)
	}
	ctrl.mu.Lock()
	selfMtime := ctrl.lastWriteModTime
	ctrl.mu.Unlock()
	ino := inode
	handleWatchEvent(t.Context(), &pb.WatchVolumeResponse{
		EventType: pb.WatchEventType_EVENT_MODIFIED,
		Inode:     inode,
		Attr:      &pb.EntryAttr{Inode: &pb.Inode{Ino: &ino, Mtime: selfMtime}},
	}, cache, []*ObjectFS{rawFS})
	if !cache.HasUnstableChunks(inode) || cache.GetUnstableBytes() != int64(DefaultChunkSize) {
		t.Fatalf("self-originated EVENT_MODIFIED dropped unstable chunks: unstable=%v bytes=%d", cache.HasUnstableChunks(inode), cache.GetUnstableBytes())
	}
	handleWatchEvent(t.Context(), &pb.WatchVolumeResponse{
		EventType:      pb.WatchEventType_EVENT_MODIFIED,
		Inode:          inode,
		StreamPosition: 100,
	}, cache, []*ObjectFS{rawFS})
	if cache.HasUnstableChunks(inode) || cache.GetUnstableBytes() != 0 {
		t.Fatalf("expected remote EVENT_MODIFIED to drop unstable entry, got unstable=%v bytes=%d", cache.HasUnstableChunks(inode), cache.GetUnstableBytes())
	}

	// Unlink / Invalidate drops unstable chunks cleanly.
	if _, st := rawFS.Write(t.Context(), &fuse.WriteIn{InHeader: fuse.InHeader{NodeId: inode}}, payload[:DefaultChunkSize]); st != fuse.OK {
		t.Fatalf("fourth Write failed: %v", st)
	}
	if st := rawFS.Flush(t.Context(), &fuse.FlushIn{InHeader: fuse.InHeader{NodeId: inode}}); st != fuse.OK {
		t.Fatalf("fourth Flush failed: %v", st)
	}
	cache.Invalidate(inode)
	if cache.HasUnstableChunks(inode) || cache.GetUnstableBytes() != 0 {
		t.Fatalf("expected Invalidate to drop unstable entry, got unstable=%v bytes=%d", cache.HasUnstableChunks(inode), cache.GetUnstableBytes())
	}
}

func TestUnstableWriteReplayOnControllerRestart(t *testing.T) {
	t.Run("FsyncResponseDetectsRestartAndReplays", func(t *testing.T) {
		const inode uint64 = 20
		payload := bytes.Repeat([]byte("R"), 2*int(DefaultChunkSize))
		ctrl := newFakeUnstableController(1, true)
		cache := NewNodeCache(4 * 1024 * 1024)
		rawFS := NewObjectFS(ctrl, "vol-restart-fsync", cache)

		if _, st := rawFS.Write(t.Context(), &fuse.WriteIn{InHeader: fuse.InHeader{NodeId: inode}}, payload); st != fuse.OK {
			t.Fatalf("Write failed: %v", st)
		}
		if st := rawFS.Flush(t.Context(), &fuse.FlushIn{InHeader: fuse.InHeader{NodeId: inode}}); st != fuse.OK {
			t.Fatalf("Flush failed: %v", st)
		}
		if !cache.HasUnstableChunks(inode) {
			t.Fatalf("expected unstable chunks after Flush")
		}

		// Simulate controller restart losing unstable buffer before Fsync.
		ctrl.restart()

		if st := rawFS.Fsync(t.Context(), &fuse.FsyncIn{InHeader: fuse.InHeader{NodeId: inode}}); st != fuse.OK {
			t.Fatalf("Fsync failed: %v", st)
		}
		if cache.IsInodeDirty(inode) || cache.HasUnstableChunks(inode) || cache.GetUnstableBytes() != 0 {
			t.Fatalf("expected clean inode after Fsync replay, got dirty=%v unstable=%v bytes=%d",
				cache.IsInodeDirty(inode), cache.HasUnstableChunks(inode), cache.GetUnstableBytes())
		}
		ctrl.mu.Lock()
		got := append([]byte(nil), ctrl.durableData[inode]...)
		ctrl.mu.Unlock()
		if !bytes.Equal(got, payload) {
			t.Fatalf("durable payload after restart replay mismatch: got %d bytes, want %d", len(got), len(payload))
		}
	})

	t.Run("WatchBookmarkReconnectPromotesAndReplays", func(t *testing.T) {
		const inode uint64 = 21
		payload := bytes.Repeat([]byte("W"), int(DefaultChunkSize))
		ctrl := newFakeUnstableController(1, true)
		stream1 := &fakeStartWatcherStream{
			recvCh:          make(chan *pb.WatchVolumeResponse, 2),
			firstRecvCalled: make(chan struct{}),
		}
		stream2 := &fakeStartWatcherStream{
			recvCh:          make(chan *pb.WatchVolumeResponse, 2),
			firstRecvCalled: make(chan struct{}),
		}
		defer close(stream2.recvCh)
		ctrl.watchStreams = []*fakeStartWatcherStream{stream1, stream2}

		cache := NewNodeCache(4 * 1024 * 1024)
		rawFS := NewObjectFS(ctrl, "vol-restart-watch", cache)

		watchCtx, cancelWatch := context.WithCancel(t.Context())
		defer cancelWatch()
		StartWatcher(watchCtx, ctrl, "vol-restart-watch", "node-1", pb.ConsistencyMode_STANDARD, cache, rawFS)

		stream1.recvCh <- &pb.WatchVolumeResponse{
			EventType:     pb.WatchEventType_EVENT_BOOKMARK,
			WriteVerifier: 1,
		}
		<-stream1.firstRecvCalled

		if _, st := rawFS.Write(t.Context(), &fuse.WriteIn{InHeader: fuse.InHeader{NodeId: inode}}, payload); st != fuse.OK {
			t.Fatalf("Write failed: %v", st)
		}
		if st := rawFS.Flush(t.Context(), &fuse.FlushIn{InHeader: fuse.InHeader{NodeId: inode}}); st != fuse.OK {
			t.Fatalf("Flush failed: %v", st)
		}

		// Simulate controller restart + watch stream reconnect with new write_verifier.
		newVerifier := ctrl.restart()
		close(stream1.recvCh)
		<-stream2.firstRecvCalled
		stream2.recvCh <- &pb.WatchVolumeResponse{
			EventType:     pb.WatchEventType_EVENT_BOOKMARK,
			WriteVerifier: newVerifier,
		}

		// Wait for proactive background replay to push the payload to the new controller.
		deadline := time.Now().Add(5 * time.Second)
		for {
			ctrl.mu.Lock()
			replayed := bytes.Equal(ctrl.unstableData[inode], payload)
			ctrl.mu.Unlock()
			if replayed {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("timed out waiting for WatchVolume bookmark reconnect replay")
			}
			time.Sleep(5 * time.Millisecond)
		}

		if st := rawFS.Fsync(t.Context(), &fuse.FsyncIn{InHeader: fuse.InHeader{NodeId: inode}}); st != fuse.OK {
			t.Fatalf("Fsync after watch replay failed: %v", st)
		}
		ctrl.mu.Lock()
		got := append([]byte(nil), ctrl.durableData[inode]...)
		ctrl.mu.Unlock()
		if !bytes.Equal(got, payload) {
			t.Fatalf("durable payload mismatch after watch replay: got %d bytes, want %d", len(got), len(payload))
		}
	})

	t.Run("CacheOverflowFlushTriggersFsyncAndReplaysOnRestart", func(t *testing.T) {
		const (
			inodeA uint64 = 30
			inodeB uint64 = 31
		)
		dataA := bytes.Repeat([]byte("A"), 96*1024)
		dataB := bytes.Repeat([]byte("B"), 96*1024)

		ctrl := newFakeUnstableController(1, true)
		// Restart controller right after the first (overflow) WriteFile returns UNSTABLE.
		ctrl.restartAfterWriteN = 1

		// 128 KiB cache: writing two 96 KiB files overflows dirty+unstable budget.
		cache := NewNodeCache(128 * 1024)
		rawFS := NewObjectFS(ctrl, "vol-overflow-restart", cache)

		if _, st := rawFS.Write(t.Context(), &fuse.WriteIn{InHeader: fuse.InHeader{NodeId: inodeA}}, dataA); st != fuse.OK {
			t.Fatalf("Write(A) failed: %v", st)
		}
		if _, st := rawFS.Write(t.Context(), &fuse.WriteIn{InHeader: fuse.InHeader{NodeId: inodeB}}, dataB); st != fuse.OK {
			t.Fatalf("Write(B) failed: %v", st)
		}
		if st := rawFS.Fsync(t.Context(), &fuse.FsyncIn{InHeader: fuse.InHeader{NodeId: inodeB}}); st != fuse.OK {
			t.Fatalf("Fsync(B) failed: %v", st)
		}

		ctrl.mu.Lock()
		gotA := append([]byte(nil), ctrl.durableData[inodeA]...)
		gotB := append([]byte(nil), ctrl.durableData[inodeB]...)
		fsyncs := ctrl.fsyncCalls
		ctrl.mu.Unlock()

		if fsyncs < 2 {
			t.Fatalf("expected overflow Fsync + replay Fsync, got %d Fsync calls", fsyncs)
		}
		if !bytes.Equal(gotA, dataA) {
			t.Fatalf("durable payload for overflowed inode A lost/corrupted: got %d bytes, want %d", len(gotA), len(dataA))
		}
		if !bytes.Equal(gotB, dataB) {
			t.Fatalf("durable payload for inode B mismatch: got %d bytes, want %d", len(gotB), len(dataB))
		}
	})
}

func TestLegacyAndObjectStoreWriteMarksCleanImmediately(t *testing.T) {
	for _, tc := range []struct {
		name     string
		verifier uint64
	}{
		{name: "LegacyZeroVerifier", verifier: 0},
		{name: "ObjectStoreZeroToken", verifier: 7},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const inode uint64 = 40
			payload := bytes.Repeat([]byte("L"), int(DefaultChunkSize))
			ctrl := newFakeUnstableController(tc.verifier, false)
			cache := NewNodeCache(1024 * 1024)
			rawFS := NewObjectFS(ctrl, "vol-legacy-"+tc.name, cache)

			if _, st := rawFS.Write(t.Context(), &fuse.WriteIn{InHeader: fuse.InHeader{NodeId: inode}}, payload); st != fuse.OK {
				t.Fatalf("Write failed: %v", st)
			}
			if st := rawFS.Flush(t.Context(), &fuse.FlushIn{InHeader: fuse.InHeader{NodeId: inode}}); st != fuse.OK {
				t.Fatalf("Flush failed: %v", st)
			}
			if cache.IsInodeDirty(inode) || cache.HasUnstableChunks(inode) || cache.GetUnstableBytes() != 0 {
				t.Fatalf("expected immediate clean state, got dirty=%v unstable=%v bytes=%d",
					cache.IsInodeDirty(inode), cache.HasUnstableChunks(inode), cache.GetUnstableBytes())
			}
			cache.EvictIfClean(inode)
			if _, ok := cache.Get(inode); ok {
				t.Fatalf("expected clean entry to be evicted by EvictIfClean")
			}
		})
	}
}
