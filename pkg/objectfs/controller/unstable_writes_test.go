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
	"bytes"
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	pb "github.com/gke-labs/in-cluster-storage/pkg/api/objectfs/v1alpha1"
	"github.com/gke-labs/in-cluster-storage/pkg/objectfs/blob"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// perPackGateBackend gates the Nth pack PutObject independently so tests can
// force out-of-order pack upload completion (e.g. pack 2 finishes before pack 1).
type perPackGateBackend struct {
	ObjectStorageBackend
	mu        sync.Mutex
	putIndex  int
	entered   []chan struct{}
	release   []chan struct{}
	putCounts atomic.Int64
}

func newPerPackGateBackend(count int) *perPackGateBackend {
	b := &perPackGateBackend{
		ObjectStorageBackend: NewMemoryBackend(),
		entered:              make([]chan struct{}, count),
		release:              make([]chan struct{}, count),
	}
	for i := range count {
		b.entered[i] = make(chan struct{})
		b.release[i] = make(chan struct{})
	}
	return b
}

func (b *perPackGateBackend) PutObject(ctx context.Context, volumeID, key string, data blob.ByteStream) (blob.ObjectVersion, error) {
	if bytes.HasSuffix([]byte(key), []byte(".pack")) {
		b.putCounts.Add(1)
		b.mu.Lock()
		idx := b.putIndex
		b.putIndex++
		var entered, release chan struct{}
		if idx < len(b.entered) {
			entered = b.entered[idx]
			release = b.release[idx]
		}
		b.mu.Unlock()
		if entered != nil {
			close(entered)
			select {
			case <-release:
			case <-ctx.Done():
				return blob.ObjectVersion{}, ctx.Err()
			}
		}
	}
	return b.ObjectStorageBackend.PutObject(ctx, volumeID, key, data)
}

func waitWatchEvent(t *testing.T, stream interface {
	Recv() (*pb.WatchVolumeResponse, error)
}, pred func(*pb.WatchVolumeResponse) bool) *pb.WatchVolumeResponse {
	t.Helper()
	type recvResult struct {
		ev  *pb.WatchVolumeResponse
		err error
	}
	done := make(chan recvResult, 1)
	go func() {
		for {
			ev, err := stream.Recv()
			if err != nil {
				done <- recvResult{err: err}
				return
			}
			if pred(ev) {
				done <- recvResult{ev: ev}
				return
			}
		}
	}()
	select {
	case res := <-done:
		if res.err != nil {
			t.Fatalf("WatchVolume.Recv failed: %v", res.err)
		}
		return res.ev
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for expected WatchVolume event")
		return nil
	}
}

func TestUnstableWrites_BlobBeforeMetadataVisibilityAndDurableBroadcast(t *testing.T) {
	ctx := t.Context()
	const volumeID = "vol-unstable-blob-before-meta"

	backend := newBlockingPackPutBackend()
	defer backend.unblockPackPuts()
	server := NewTestServer(t, backend, WithServerSyncCoalesceWindow(150*time.Millisecond))
	defer closeTestServer(t, server)

	volume := createLocalDurabilityVolume(t, ctx, server, volumeID)
	verifier := volume.WriteVerifier()
	if verifier == 0 {
		t.Fatal("expected non-zero write_verifier on loaded volume")
	}

	client := newWatchTestClient(t, server)
	watchCtx, cancelWatch := context.WithCancel(ctx)
	defer cancelWatch()
	watchStream, err := client.WatchVolume(watchCtx, &pb.WatchVolumeRequest{
		VolumeId: volumeID,
		NodeId:   "node-observer",
	})
	if err != nil {
		t.Fatalf("WatchVolume failed: %v", err)
	}
	bookmark, err := watchStream.Recv()
	if err != nil {
		t.Fatalf("initial WatchVolume.Recv failed: %v", err)
	}
	if bookmark.GetEventType() != pb.WatchEventType_EVENT_BOOKMARK ||
		bookmark.GetWriteVerifier() != verifier ||
		bookmark.GetDurableWriteToken() != 0 {
		t.Fatalf("initial bookmark = (type=%v verifier=%d durable=%d), want (BOOKMARK %d 0)",
			bookmark.GetEventType(), bookmark.GetWriteVerifier(), bookmark.GetDurableWriteToken(), verifier)
	}

	// Inline writes and namespace ops commit directly to v.stream (write_token == 0).
	inlineInode := mustCreateFile(t, ctx, server, volumeID, "inline.txt")
	inlineResp := mustWriteFileDirect(t, ctx, server, volumeID, inlineInode, 0, []byte("small-inline"))
	if inlineResp.GetWriteVerifier() != verifier || inlineResp.GetWriteToken() != 0 {
		t.Fatalf("inline WriteFile = (verifier=%d token=%d), want (%d 0)",
			inlineResp.GetWriteVerifier(), inlineResp.GetWriteToken(), verifier)
	}

	// Chunked WriteFile on LOCAL holds WAL metadata until pack upload while
	// immediately updating controller in-memory overlay and broadcasting EVENT_MODIFIED.
	inodeID := mustCreateFile(t, ctx, server, volumeID, "chunked.bin")
	posAfterCreate := volume.Position()

	payload1 := makeIncompressiblePayload(128*1024, 11)
	write1 := mustWriteFileDirect(t, ctx, server, volumeID, inodeID, 0, payload1)
	if write1.GetWriteVerifier() != verifier || write1.GetWriteToken() != 1 || write1.GetDurableWriteToken() != 0 {
		t.Fatalf("write1 tokens = (verifier=%d token=%d durable=%d), want (%d 1 0)",
			write1.GetWriteVerifier(), write1.GetWriteToken(), write1.GetDurableWriteToken(), verifier)
	}
	// Strictly zero WAL appends for the chunked write before PutObject succeeds.
	if gotPos := volume.Position(); gotPos != posAfterCreate {
		t.Fatalf("volume WAL position advanced from %d to %d before pack upload", posAfterCreate, gotPos)
	}

	// Cross-node EVENT_MODIFIED is broadcast immediately with overlaid size and mtime.
	modEvent := waitWatchEvent(t, watchStream, func(ev *pb.WatchVolumeResponse) bool {
		return ev.GetEventType() == pb.WatchEventType_EVENT_MODIFIED && ev.GetInode() == inodeID
	})
	if modEvent.GetAttr().GetInode().GetSize() != int64(len(payload1)) {
		t.Fatalf("EVENT_MODIFIED size = %d, want %d", modEvent.GetAttr().GetInode().GetSize(), len(payload1))
	}

	// Immediate cross-node read/attr/manifest/lookup/readdir visibility before pack upload.
	assertReadFileMatches(t, ctx, server, volumeID, inodeID, payload1)
	if attr, err := server.GetAttr(ctx, &pb.GetAttrRequest{VolumeId: volumeID, Inode: inodeID}); err != nil ||
		attr.GetAttr().GetInode().GetSize() != int64(len(payload1)) {
		t.Fatalf("GetAttr size=%d err=%v, want %d", attr.GetAttr().GetInode().GetSize(), err, len(payload1))
	}
	if lookup, err := server.Lookup(ctx, &pb.LookupRequest{VolumeId: volumeID, ParentInode: 1, Name: "chunked.bin"}); err != nil ||
		lookup.GetAttr().GetInode().GetSize() != int64(len(payload1)) {
		t.Fatalf("Lookup size=%d err=%v, want %d", lookup.GetAttr().GetInode().GetSize(), err, len(payload1))
	}
	readDir, err := server.ReadDir(ctx, &pb.ReadDirRequest{VolumeId: volumeID, Inode: 1})
	if err != nil {
		t.Fatalf("ReadDir failed: %v", err)
	}
	foundInDir := false
	for _, entry := range readDir.GetEntries() {
		if entry.GetName() == "chunked.bin" {
			foundInDir = true
			if entry.GetInode().GetSize() != int64(len(payload1)) {
				t.Fatalf("ReadDir entry size = %d, want %d", entry.GetInode().GetSize(), len(payload1))
			}
		}
	}
	if !foundInDir {
		t.Fatal("ReadDir did not list chunked.bin")
	}
	manifest, err := server.GetManifest(ctx, &pb.GetManifestRequest{VolumeId: volumeID, Inode: inodeID})
	if err != nil || manifest.GetTotalSize() != int64(len(payload1)) || len(manifest.GetChunkSha256()) != 2 {
		t.Fatalf("GetManifest size=%d chunks=%d err=%v, want %d/2",
			manifest.GetTotalSize(), len(manifest.GetChunkSha256()), err, len(payload1))
	}

	// Non-size SetAttr (mode + explicit mtime) commits immediately without leaking
	// unstable size into WAL, and preserves its mode and explicit mtime across background commit.
	explicitMtime := time.Date(2025, 6, 15, 10, 30, 0, 0, time.UTC)
	setAttrResp, err := server.SetAttr(ctx, &pb.SetAttrRequest{
		VolumeId: volumeID,
		Inode:    inodeID,
		Mode:     proto.Uint32(0600),
		Mtime:    timestamppb.New(explicitMtime),
	})
	if err != nil || setAttrResp.GetError() != 0 {
		t.Fatalf("SetAttr failed: err=%v code=%d", err, setAttrResp.GetError())
	}
	if setAttrResp.GetAttr().GetInode().GetSize() != int64(len(payload1)) ||
		!setAttrResp.GetAttr().GetInode().GetMtime().AsTime().Equal(explicitMtime) {
		t.Fatalf("SetAttr returned size=%d mtime=%v, want %d %v",
			setAttrResp.GetAttr().GetInode().GetSize(),
			setAttrResp.GetAttr().GetInode().GetMtime().AsTime(),
			len(payload1), explicitMtime)
	}

	// Background seal timer triggers PutObject; while PutObject is blocked, durable_write_token stays 0.
	backend.waitForPackPutEntered(t)
	if volume.DurableWriteToken() != 0 {
		t.Fatalf("durable_write_token = %d while PutObject blocked, want 0", volume.DurableWriteToken())
	}

	// Unblock PutObject: pack uploads -> WAL commits -> EVENT_BOOKMARK advances durable_write_token to 1.
	backend.unblockPackPuts()
	durableEvent := waitWatchEvent(t, watchStream, func(ev *pb.WatchVolumeResponse) bool {
		return ev.GetEventType() == pb.WatchEventType_EVENT_BOOKMARK && ev.GetDurableWriteToken() >= 1
	})
	if durableEvent.GetWriteVerifier() != verifier || durableEvent.GetDurableWriteToken() != 1 {
		t.Fatalf("durable bookmark = (verifier=%d token=%d), want (%d 1)",
			durableEvent.GetWriteVerifier(), durableEvent.GetDurableWriteToken(), verifier)
	}
	if volume.DurableWriteToken() != 1 {
		t.Fatalf("volume.DurableWriteToken() = %d, want 1", volume.DurableWriteToken())
	}
	// Verify SetAttr's mode and explicit mtime survived the background WAL commit.
	postAttr, err := server.GetAttr(ctx, &pb.GetAttrRequest{VolumeId: volumeID, Inode: inodeID})
	if err != nil || postAttr.GetAttr().GetInode().GetMode()&0777 != 0600 ||
		!postAttr.GetAttr().GetInode().GetMtime().AsTime().Equal(explicitMtime) ||
		postAttr.GetAttr().GetInode().GetSize() != int64(len(payload1)) {
		t.Fatalf("post-commit GetAttr = (mode=%o mtime=%v size=%d err=%v)",
			postAttr.GetAttr().GetInode().GetMode(),
			postAttr.GetAttr().GetInode().GetMtime().AsTime(),
			postAttr.GetAttr().GetInode().GetSize(), err)
	}

	// A second unstable write + explicit Fsync confirms durable_write_token == 2 on FsyncResponse.
	backend.blockPackPuts()
	payload2 := makeIncompressiblePayload(64*1024, 22)
	write2 := mustWriteFileDirect(t, ctx, server, volumeID, inodeID, int64(len(payload1)), payload2)
	if write2.GetWriteToken() != 2 || write2.GetDurableWriteToken() != 1 {
		t.Fatalf("write2 tokens = (token=%d durable=%d), want (2 1)",
			write2.GetWriteToken(), write2.GetDurableWriteToken())
	}
	fsyncRespCh := make(chan *pb.FsyncResponse, 1)
	go func() {
		resp, fsyncErr := server.Fsync(ctx, &pb.FsyncRequest{
			VolumeId: volumeID,
			Inode:    inodeID,
			Blocking: true,
			Trigger:  pb.FsyncRequest_SYNC_TRIGGER_CLIENT_REQUEST,
		})
		if fsyncErr != nil {
			t.Errorf("Fsync RPC failed: %v", fsyncErr)
		}
		fsyncRespCh <- resp
	}()
	backend.waitForPackPutEntered(t)
	backend.unblockPackPuts()
	fsyncResp := <-fsyncRespCh
	if !fsyncResp.GetSuccess() || fsyncResp.GetWriteVerifier() != verifier || fsyncResp.GetDurableWriteToken() != 2 {
		t.Fatalf("FsyncResponse = (success=%v verifier=%d durable=%d), want (true %d 2)",
			fsyncResp.GetSuccess(), fsyncResp.GetWriteVerifier(), fsyncResp.GetDurableWriteToken(), verifier)
	}
	assertReadFileMatches(t, ctx, server, volumeID, inodeID, append(payload1, payload2...))
}

func TestUnstableWrites_StrictTokenOrderOutOfOrderUploadsAndUnlinkDrop(t *testing.T) {
	ctx := t.Context()
	const volumeID = "vol-unstable-token-order"

	backend := newPerPackGateBackend(2)
	defer func() {
		for _, ch := range backend.release {
			select {
			case <-ch:
			default:
				close(ch)
			}
		}
	}()

	// Small maxPackBytes forces each 64 KiB write to seal its own pack immediately.
	server := NewTestServer(t, backend,
		WithServerSyncCoalesceWindow(10*time.Minute),
	)
	defer closeTestServer(t, server)

	volume := createLocalDurabilityVolume(t, ctx, server, volumeID)
	volume.stagingMu.Lock()
	volume.limits.maxPackBytes = 60 * 1024
	volume.stagingMu.Unlock()
	inode1 := mustCreateFile(t, ctx, server, volumeID, "first.bin")
	inode2 := mustCreateFile(t, ctx, server, volumeID, "second.bin")

	payload1 := makeIncompressiblePayload(64*1024, 31)
	payload2 := makeIncompressiblePayload(64*1024, 32)
	w1 := mustWriteFileDirect(t, ctx, server, volumeID, inode1, 0, payload1)
	<-backend.entered[0]
	w2 := mustWriteFileDirect(t, ctx, server, volumeID, inode2, 0, payload2)
	if w1.GetWriteToken() != 1 || w2.GetWriteToken() != 2 {
		t.Fatalf("tokens = (%d, %d), want (1, 2)", w1.GetWriteToken(), w2.GetWriteToken())
	}

	// Wait for pack 2 to enter PutObject, then release pack 2 BEFORE pack 1.
	<-backend.entered[1]
	close(backend.release[1])
	time.Sleep(100 * time.Millisecond)

	// Pack 2 uploaded, but token 1 (pack 1) has not yet uploaded: durable_write_token
	// must NOT advance past 0 (strict write_token order).
	if got := volume.DurableWriteToken(); got != 0 {
		t.Fatalf("durable_write_token = %d after out-of-order pack 2 upload, want 0", got)
	}

	// Release pack 1: both token 1 and token 2 now commit in order and durable_write_token reaches 2.
	close(backend.release[0])
	deadline := time.Now().Add(10 * time.Second)
	for volume.DurableWriteToken() < 2 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if got := volume.DurableWriteToken(); got != 2 {
		t.Fatalf("durable_write_token = %d after pack 1 unblocked, want 2", got)
	}
	assertReadFileMatches(t, ctx, server, volumeID, inode1, payload1)
	assertReadFileMatches(t, ctx, server, volumeID, inode2, payload2)

	// Unlink while open retains unstable data until Release deletes the orphan inode;
	// final Unlink (with no open handles) drops pending unstable writes immediately.
	blockingBackend := newBlockingPackPutBackend()
	defer blockingBackend.unblockPackPuts()
	serverUnlink := NewTestServer(t, blockingBackend, WithServerSyncCoalesceWindow(10*time.Minute))
	defer closeTestServer(t, serverUnlink)
	volUnlink := createLocalDurabilityVolume(t, ctx, serverUnlink, "vol-unlink-drop")

	// Case 1: open handle keeps unlinked file readable until Release.
	createOpen, err := serverUnlink.CreateFile(ctx, &pb.CreateFileRequest{
		VolumeId:    "vol-unlink-drop",
		ParentInode: 1,
		Name:        "open-ephemeral.bin",
		Mode:        0644,
	})
	if err != nil || createOpen.GetError() != 0 {
		t.Fatalf("CreateFile(open-ephemeral) failed: err=%v code=%d", err, createOpen.GetError())
	}
	openIno := createOpen.GetAttr().GetInode().GetIno()
	openPayload := makeIncompressiblePayload(64*1024, 33)
	wOpen := mustWriteFileDirect(t, ctx, serverUnlink, "vol-unlink-drop", openIno, 0, openPayload)
	if wOpen.GetWriteToken() != 1 {
		t.Fatalf("wOpen token = %d, want 1", wOpen.GetWriteToken())
	}
	if unlinkResp, err := serverUnlink.Unlink(ctx, &pb.UnlinkRequest{
		VolumeId:    "vol-unlink-drop",
		ParentInode: 1,
		Name:        "open-ephemeral.bin",
	}); err != nil || !unlinkResp.GetSuccess() {
		t.Fatalf("Unlink(open-ephemeral) failed: err=%v code=%d", err, unlinkResp.GetError())
	}
	// Still readable while open handle exists.
	assertReadFileMatches(t, ctx, serverUnlink, "vol-unlink-drop", openIno, openPayload)
	if releaseResp, err := serverUnlink.Release(ctx, &pb.ReleaseRequest{
		VolumeId: "vol-unlink-drop",
		Inode:    openIno,
		Fh:       createOpen.GetFh(),
	}); err != nil || releaseResp.GetError() != 0 {
		t.Fatalf("Release failed: err=%v code=%d", err, releaseResp.GetError())
	}
	deadline = time.Now().Add(5 * time.Second)
	for volUnlink.DurableWriteToken() < 1 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if got := volUnlink.DurableWriteToken(); got != 1 {
		t.Fatalf("durable_write_token after orphan Release = %d, want 1", got)
	}

	// Case 2: final Unlink (no open handles) drops pending unstable writes immediately.
	createNoHandle, err := serverUnlink.CreateFile(ctx, &pb.CreateFileRequest{
		VolumeId:    "vol-unlink-drop",
		ParentInode: 1,
		Name:        "ephemeral.bin",
		Mode:        0644,
		NoHandle:    true,
	})
	if err != nil || createNoHandle.GetError() != 0 {
		t.Fatalf("CreateFile(ephemeral) failed: err=%v code=%d", err, createNoHandle.GetError())
	}
	delIno := createNoHandle.GetAttr().GetInode().GetIno()
	wDel := mustWriteFileDirect(t, ctx, serverUnlink, "vol-unlink-drop", delIno, 0, makeIncompressiblePayload(64*1024, 34))
	if wDel.GetWriteToken() != 2 {
		t.Fatalf("wDel token = %d, want 2", wDel.GetWriteToken())
	}
	if unlinkResp, err := serverUnlink.Unlink(ctx, &pb.UnlinkRequest{
		VolumeId:    "vol-unlink-drop",
		ParentInode: 1,
		Name:        "ephemeral.bin",
	}); err != nil || !unlinkResp.GetSuccess() {
		t.Fatalf("Unlink(ephemeral) failed: err=%v code=%d", err, unlinkResp.GetError())
	}
	deadline = time.Now().Add(5 * time.Second)
	for volUnlink.DurableWriteToken() < 2 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if got := volUnlink.DurableWriteToken(); got != 2 {
		t.Fatalf("durable_write_token after final Unlink drop = %d, want 2", got)
	}
}

func TestUnstableWrites_ConflictingTruncateGrowPunchHoleAndSetAttrSize(t *testing.T) {
	ctx := t.Context()
	const volumeID = "vol-unstable-conflicts"

	backend := newBlockingPackPutBackend()
	defer backend.unblockPackPuts()
	server := NewTestServer(t, backend, WithServerSyncCoalesceWindow(10*time.Minute))
	defer closeTestServer(t, server)

	volume := createLocalDurabilityVolume(t, ctx, server, volumeID)
	inodeID := mustCreateFile(t, ctx, server, volumeID, "conflict.bin")
	initial := makeIncompressiblePayload(128*1024, 51)
	w1 := mustWriteFileDirect(t, ctx, server, volumeID, inodeID, 0, initial)
	if w1.GetWriteToken() == 0 {
		t.Fatal("expected unstable write_token > 0")
	}

	// SetAttr(Size) -> TruncateFile must flush unstable write (upload + WAL commit) before truncating.
	truncDone := make(chan error, 1)
	go func() {
		resp, err := server.SetAttr(ctx, &pb.SetAttrRequest{
			VolumeId: volumeID,
			Inode:    inodeID,
			Size:     proto.Int64(96 * 1024),
		})
		if err == nil && resp.GetError() != 0 {
			err = context.DeadlineExceeded
		}
		truncDone <- err
	}()
	backend.waitForPackPutEntered(t)
	select {
	case err := <-truncDone:
		t.Fatalf("SetAttr(Size) returned before unstable pack uploaded: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	backend.unblockPackPuts()
	if err := <-truncDone; err != nil {
		t.Fatalf("SetAttr(Size) failed after unblock: %v", err)
	}
	if volume.DurableWriteToken() < w1.GetWriteToken() {
		t.Fatalf("durable_write_token = %d, want >= %d after SetAttr(Size)", volume.DurableWriteToken(), w1.GetWriteToken())
	}
	assertReadFileMatches(t, ctx, server, volumeID, inodeID, initial[:96*1024])

	// Another unstable write followed by GrowFile must flush before growing.
	backend.blockPackPuts()
	patch := makeIncompressiblePayload(64*1024, 52)
	w2 := mustWriteFileDirect(t, ctx, server, volumeID, inodeID, 0, patch)
	growDone := make(chan error, 1)
	go func() {
		_, err := volume.GrowFile(ctx, inodeID, 128*1024)
		growDone <- err
	}()
	backend.waitForPackPutEntered(t)
	select {
	case err := <-growDone:
		t.Fatalf("GrowFile returned before unstable pack uploaded: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	backend.unblockPackPuts()
	if err := <-growDone; err != nil {
		t.Fatalf("GrowFile failed after unblock: %v", err)
	}
	if volume.DurableWriteToken() < w2.GetWriteToken() {
		t.Fatalf("durable_write_token = %d, want >= %d after GrowFile", volume.DurableWriteToken(), w2.GetWriteToken())
	}
	wantGrown := make([]byte, 128*1024)
	copy(wantGrown, patch)
	copy(wantGrown[64*1024:96*1024], initial[64*1024:96*1024])
	assertReadFileMatches(t, ctx, server, volumeID, inodeID, wantGrown)

	// Another unstable write followed by PunchHole must flush before punching.
	backend.blockPackPuts()
	w3 := mustWriteFileDirect(t, ctx, server, volumeID, inodeID, 64*1024, makeIncompressiblePayload(64*1024, 53))
	punchDone := make(chan error, 1)
	go func() {
		_, err := volume.PunchHole(ctx, inodeID, 64*1024+1024, 4096, true)
		punchDone <- err
	}()
	backend.waitForPackPutEntered(t)
	select {
	case err := <-punchDone:
		t.Fatalf("PunchHole returned before unstable pack uploaded: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	backend.unblockPackPuts()
	if err := <-punchDone; err != nil {
		t.Fatalf("PunchHole failed after unblock: %v", err)
	}
	if volume.DurableWriteToken() < w3.GetWriteToken() {
		t.Fatalf("durable_write_token = %d, want >= %d after PunchHole", volume.DurableWriteToken(), w3.GetWriteToken())
	}
}

func TestUnstableWrites_UncleanCloseReopenEmptyPVCZeroDanglingMetadata(t *testing.T) {
	ctx := t.Context()
	const volumeID = "vol-unstable-empty-pvc"

	backend := newBlockingPackPutBackend()
	defer backend.unblockPackPuts()

	server1 := NewTestServer(t, backend,
		WithServerMetadataDir(t.TempDir()),
		WithServerSyncCoalesceWindow(10*time.Minute),
	)
	vol1 := createLocalDurabilityVolume(t, ctx, server1, volumeID)
	verifier1 := vol1.WriteVerifier()

	inodeID := mustCreateFile(t, ctx, server1, volumeID, "pending.bin")
	payload := makeIncompressiblePayload(128*1024, 71)
	writeResp := mustWriteFileDirect(t, ctx, server1, volumeID, inodeID, 0, payload)
	if writeResp.GetWriteToken() == 0 || writeResp.GetWriteVerifier() != verifier1 {
		t.Fatalf("WriteFile = (verifier=%d token=%d), want (%d >0)",
			writeResp.GetWriteVerifier(), writeResp.GetWriteToken(), verifier1)
	}
	assertReadFileMatches(t, ctx, server1, volumeID, inodeID, payload)

	// Unclean Close() before PutObject ever runs, then reopen on a completely empty PVC.
	if err := server1.Close(); err != nil {
		t.Fatalf("server1.Close failed: %v", err)
	}
	backend.unblockPackPuts()

	server2 := NewTestServer(t, backend, WithServerMetadataDir(t.TempDir()))
	defer closeTestServer(t, server2)
	vol2, err := server2.getOrCreateVolume(ctx, volumeID)
	if err != nil {
		t.Fatalf("getOrCreateVolume(server2) failed: %v", err)
	}
	if vol2.WriteVerifier() == 0 || vol2.WriteVerifier() == verifier1 {
		t.Fatalf("reopened write_verifier = %d, want fresh non-zero != %d", vol2.WriteVerifier(), verifier1)
	}

	// File inode survived in WAL, has size 0, zero dangling chunk references, and reads cleanly.
	attr, err := server2.GetAttr(ctx, &pb.GetAttrRequest{VolumeId: volumeID, Inode: inodeID})
	if err != nil || attr.GetError() != 0 || attr.GetAttr().GetInode().GetSize() != 0 {
		t.Fatalf("reopened GetAttr size=%d code=%d err=%v, want 0",
			attr.GetAttr().GetInode().GetSize(), attr.GetError(), err)
	}
	manifest, err := server2.GetManifest(ctx, &pb.GetManifestRequest{VolumeId: volumeID, Inode: inodeID})
	if err != nil || manifest.GetError() != 0 || len(manifest.GetChunkSha256()) != 0 {
		t.Fatalf("reopened GetManifest chunks=%d code=%d err=%v, want 0",
			len(manifest.GetChunkSha256()), manifest.GetError(), err)
	}
	assertReadFileMatches(t, ctx, server2, volumeID, inodeID, nil)
}

func TestUnstableWrites_ObjectStoreAndNoneReturnZeroWriteToken(t *testing.T) {
	ctx := t.Context()
	for _, durability := range []string{"object-store", "none"} {
		t.Run(durability, func(t *testing.T) {
			backend := NewMemoryBackend()
			server := NewTestServer(t, backend)
			defer closeTestServer(t, server)

			volumeID := "vol-token-zero-" + durability
			vol := createDirectWriteVolume(t, ctx, server, volumeID, map[string]string{
				"blob-durability": durability,
			})
			inodeID := mustCreateFile(t, ctx, server, volumeID, "file.bin")
			resp := mustWriteFileDirect(t, ctx, server, volumeID, inodeID, 0, makeIncompressiblePayload(128*1024, 91))
			if resp.GetWriteVerifier() != vol.WriteVerifier() || resp.GetWriteVerifier() == 0 {
				t.Fatalf("write_verifier = %d, want non-zero %d", resp.GetWriteVerifier(), vol.WriteVerifier())
			}
			if resp.GetWriteToken() != 0 || resp.GetDurableWriteToken() != 0 {
				t.Fatalf("durability=%s tokens = (write=%d durable=%d), want (0, 0)",
					durability, resp.GetWriteToken(), resp.GetDurableWriteToken())
			}
		})
	}
}
