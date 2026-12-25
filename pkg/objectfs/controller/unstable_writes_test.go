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
	"fmt"
	"sync"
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
	mu       sync.Mutex
	putIndex int
	entered  []chan struct{}
	release  []chan struct{}
}

func newPerPackGateBackend(count int) *perPackGateBackend {
	backend := &perPackGateBackend{
		ObjectStorageBackend: NewMemoryBackend(),
		entered:              make([]chan struct{}, count),
		release:              make([]chan struct{}, count),
	}
	for index := range count {
		backend.entered[index] = make(chan struct{})
		backend.release[index] = make(chan struct{})
	}
	return backend
}

func (backend *perPackGateBackend) PutObject(ctx context.Context, volumeID, key string, data blob.ByteStream) (blob.ObjectVersion, error) {
	if bytes.HasSuffix([]byte(key), []byte(".pack")) {
		backend.mu.Lock()
		index := backend.putIndex
		backend.putIndex++
		var entered, release chan struct{}
		if index < len(backend.entered) {
			entered = backend.entered[index]
			release = backend.release[index]
		}
		backend.mu.Unlock()
		if entered != nil {
			close(entered)
			select {
			case <-release:
			case <-ctx.Done():
				return blob.ObjectVersion{}, ctx.Err()
			}
		}
	}
	return backend.ObjectStorageBackend.PutObject(ctx, volumeID, key, data)
}

func waitWatchEvent(t *testing.T, stream interface {
	Recv() (*pb.WatchVolumeResponse, error)
}, predicate func(*pb.WatchVolumeResponse) bool) *pb.WatchVolumeResponse {
	t.Helper()
	type receiveResult struct {
		event *pb.WatchVolumeResponse
		err   error
	}
	done := make(chan receiveResult, 1)
	go func() {
		for {
			event, err := stream.Recv()
			if err != nil {
				done <- receiveResult{err: err}
				return
			}
			if predicate(event) {
				done <- receiveResult{event: event}
				return
			}
		}
	}()
	select {
	case result := <-done:
		if result.err != nil {
			t.Fatalf("WatchVolume.Recv failed: %v", result.err)
		}
		return result.event
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for expected WatchVolume event")
		return nil
	}
}

func assertBlockedUntilUnblock(t *testing.T, backend *blockingPackPutBackend, operationName string, operation func() error) {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- operation() }()
	backend.waitForPackPutEntered(t)
	select {
	case err := <-done:
		t.Fatalf("%s returned before blocking pack uploaded: %v", operationName, err)
	case <-time.After(100 * time.Millisecond):
	}
	backend.unblockPackPuts()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("%s failed after unblock: %v", operationName, err)
		}
	case <-time.After(10 * time.Second):
		t.Fatalf("timed out waiting for %s after unblock", operationName)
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
	watchContext, cancelWatch := context.WithCancel(ctx)
	defer cancelWatch()
	watchStream, err := client.WatchVolume(watchContext, &pb.WatchVolumeRequest{
		VolumeId: volumeID,
		NodeId:   "node-observer",
	})
	if err != nil {
		t.Fatalf("WatchVolume failed: %v", err)
	}
	bookmark, err := watchStream.Recv()
	if err != nil || bookmark.GetEventType() != pb.WatchEventType_EVENT_BOOKMARK ||
		bookmark.GetWriteVerifier() != verifier || bookmark.GetDurableWriteToken() != 0 {
		t.Fatalf("initial bookmark = (type=%v verifier=%d durable=%d err=%v), want (BOOKMARK %d 0)",
			bookmark.GetEventType(), bookmark.GetWriteVerifier(), bookmark.GetDurableWriteToken(), err, verifier)
	}

	// Inline writes commit directly to v.stream (write_token == 0).
	inlineInode := mustCreateFile(t, ctx, server, volumeID, "inline.txt")
	inlineResp := mustWriteFileDirect(t, ctx, server, volumeID, inlineInode, 0, []byte("small-inline"))
	if inlineResp.GetWriteVerifier() != verifier || inlineResp.GetWriteToken() != 0 {
		t.Fatalf("inline WriteFile = (verifier=%d token=%d), want (%d 0)",
			inlineResp.GetWriteVerifier(), inlineResp.GetWriteToken(), verifier)
	}

	// Chunked WriteFile on LOCAL holds WAL metadata until pack upload while
	// immediately updating overlay visibility and broadcasting EVENT_MODIFIED.
	inodeID := mustCreateFile(t, ctx, server, volumeID, "chunked.bin")
	positionAfterCreate := volume.Position()
	payload1 := makeIncompressiblePayload(128*1024, 11)
	write1 := mustWriteFileDirect(t, ctx, server, volumeID, inodeID, 0, payload1)
	if write1.GetWriteVerifier() != verifier || write1.GetWriteToken() != 1 || write1.GetDurableWriteToken() != 0 {
		t.Fatalf("write1 tokens = (verifier=%d token=%d durable=%d), want (%d 1 0)",
			write1.GetWriteVerifier(), write1.GetWriteToken(), write1.GetDurableWriteToken(), verifier)
	}
	if volume.Position() != positionAfterCreate {
		t.Fatalf("WAL position advanced from %d to %d before pack upload", positionAfterCreate, volume.Position())
	}

	modifiedEvent := waitWatchEvent(t, watchStream, func(event *pb.WatchVolumeResponse) bool {
		return event.GetEventType() == pb.WatchEventType_EVENT_MODIFIED && event.GetInode() == inodeID
	})
	if modifiedEvent.GetAttr().GetInode().GetSize() != int64(len(payload1)) {
		t.Fatalf("EVENT_MODIFIED size = %d, want %d", modifiedEvent.GetAttr().GetInode().GetSize(), len(payload1))
	}
	if modifiedEvent.GetWriteVerifier() != verifier || modifiedEvent.GetWriteToken() != write1.GetWriteToken() {
		t.Fatalf("EVENT_MODIFIED tokens = (verifier=%d token=%d), want (%d %d)",
			modifiedEvent.GetWriteVerifier(), modifiedEvent.GetWriteToken(), verifier, write1.GetWriteToken())
	}

	// Immediate ReadFile/GetAttr/Lookup/ReadDir/GetManifest visibility before upload.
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
	foundEntry := false
	for _, entry := range readDir.GetEntries() {
		if entry.GetName() == "chunked.bin" && entry.GetInode().GetSize() == int64(len(payload1)) {
			foundEntry = true
		}
	}
	if !foundEntry {
		t.Fatalf("ReadDir missing chunked.bin with size %d", len(payload1))
	}
	manifest, err := server.GetManifest(ctx, &pb.GetManifestRequest{VolumeId: volumeID, Inode: inodeID})
	if err != nil || manifest.GetTotalSize() != int64(len(payload1)) || len(manifest.GetChunkSha256()) != 2 {
		t.Fatalf("GetManifest size=%d chunks=%d err=%v, want %d/2",
			manifest.GetTotalSize(), len(manifest.GetChunkSha256()), err, len(payload1))
	}

	// Non-size SetAttr (mode + explicit mtime) commits immediately and survives background WAL commit.
	explicitMtime := time.Date(2025, 6, 15, 10, 30, 0, 0, time.UTC)
	setAttrResp, err := server.SetAttr(ctx, &pb.SetAttrRequest{
		VolumeId: volumeID,
		Inode:    inodeID,
		Mode:     proto.Uint32(0600),
		Mtime:    timestamppb.New(explicitMtime),
	})
	if err != nil || setAttrResp.GetError() != 0 ||
		setAttrResp.GetAttr().GetInode().GetSize() != int64(len(payload1)) ||
		!setAttrResp.GetAttr().GetInode().GetMtime().AsTime().Equal(explicitMtime) {
		t.Fatalf("SetAttr = (size=%d mtime=%v code=%d err=%v)",
			setAttrResp.GetAttr().GetInode().GetSize(),
			setAttrResp.GetAttr().GetInode().GetMtime().AsTime(),
			setAttrResp.GetError(), err)
	}

	// Background seal triggers PutObject; unblock advances durable_write_token via EVENT_BOOKMARK.
	backend.waitForPackPutEntered(t)
	if volume.DurableWriteToken() != 0 {
		t.Fatalf("durable_write_token = %d while PutObject blocked, want 0", volume.DurableWriteToken())
	}
	backend.unblockPackPuts()
	durableEvent := waitWatchEvent(t, watchStream, func(event *pb.WatchVolumeResponse) bool {
		return event.GetEventType() == pb.WatchEventType_EVENT_BOOKMARK && event.GetDurableWriteToken() >= 1
	})
	if durableEvent.GetWriteVerifier() != verifier || durableEvent.GetDurableWriteToken() != 1 {
		t.Fatalf("durable bookmark = (verifier=%d token=%d), want (%d 1)",
			durableEvent.GetWriteVerifier(), durableEvent.GetDurableWriteToken(), verifier)
	}
	postAttr, err := server.GetAttr(ctx, &pb.GetAttrRequest{VolumeId: volumeID, Inode: inodeID})
	if err != nil || postAttr.GetAttr().GetInode().GetMode()&0777 != 0600 ||
		!postAttr.GetAttr().GetInode().GetMtime().AsTime().Equal(explicitMtime) ||
		postAttr.GetAttr().GetInode().GetSize() != int64(len(payload1)) {
		t.Fatalf("post-commit GetAttr = (mode=%o mtime=%v size=%d err=%v)",
			postAttr.GetAttr().GetInode().GetMode(),
			postAttr.GetAttr().GetInode().GetMtime().AsTime(),
			postAttr.GetAttr().GetInode().GetSize(), err)
	}

	// Second unstable write + explicit Fsync confirms durable_write_token == 2 on FsyncResponse.
	backend.blockPackPuts()
	payload2 := makeIncompressiblePayload(64*1024, 22)
	write2 := mustWriteFileDirect(t, ctx, server, volumeID, inodeID, int64(len(payload1)), payload2)
	if write2.GetWriteToken() != 2 || write2.GetDurableWriteToken() != 1 {
		t.Fatalf("write2 tokens = (token=%d durable=%d), want (2 1)",
			write2.GetWriteToken(), write2.GetDurableWriteToken())
	}
	var fsyncResponse *pb.FsyncResponse
	assertBlockedUntilUnblock(t, backend, "Fsync", func() error {
		var fsyncErr error
		fsyncResponse, fsyncErr = server.Fsync(ctx, &pb.FsyncRequest{
			VolumeId: volumeID,
			Inode:    inodeID,
			Blocking: true,
			Trigger:  pb.FsyncRequest_SYNC_TRIGGER_CLIENT_REQUEST,
		})
		return fsyncErr
	})
	if !fsyncResponse.GetSuccess() || fsyncResponse.GetWriteVerifier() != verifier || fsyncResponse.GetDurableWriteToken() != 2 {
		t.Fatalf("FsyncResponse = (success=%v verifier=%d durable=%d), want (true %d 2)",
			fsyncResponse.GetSuccess(), fsyncResponse.GetWriteVerifier(), fsyncResponse.GetDurableWriteToken(), verifier)
	}
	assertReadFileMatches(t, ctx, server, volumeID, inodeID, append(payload1, payload2...))
}

func TestUnstableWrites_StrictTokenOrderOutOfOrderUploadsAndUnlinkDrop(t *testing.T) {
	ctx := t.Context()
	const volumeID = "vol-unstable-token-order"

	backend := newPerPackGateBackend(2)
	defer func() {
		for _, channel := range backend.release {
			select {
			case <-channel:
			default:
				close(channel)
			}
		}
	}()

	server := NewTestServer(t, backend, WithServerSyncCoalesceWindow(10*time.Minute))
	defer closeTestServer(t, server)

	volume := createLocalDurabilityVolume(t, ctx, server, volumeID)
	volume.stagingMu.Lock()
	volume.limits.maxPackBytes = 60 * 1024
	volume.stagingMu.Unlock()

	inode1 := mustCreateFile(t, ctx, server, volumeID, "first.bin")
	inode2 := mustCreateFile(t, ctx, server, volumeID, "second.bin")
	payload1 := makeIncompressiblePayload(64*1024, 31)
	payload2 := makeIncompressiblePayload(64*1024, 32)
	write1 := mustWriteFileDirect(t, ctx, server, volumeID, inode1, 0, payload1)
	<-backend.entered[0]
	write2 := mustWriteFileDirect(t, ctx, server, volumeID, inode2, 0, payload2)
	if write1.GetWriteToken() != 1 || write2.GetWriteToken() != 2 {
		t.Fatalf("tokens = (%d, %d), want (1, 2)", write1.GetWriteToken(), write2.GetWriteToken())
	}

	// Release pack 2 BEFORE pack 1 and synchronize deterministically on uploadedPackIDs
	// plus an explicit commitReadyUnstableWrites pass: durable_write_token must stay 0.
	<-backend.entered[1]
	close(backend.release[1])
	waitUntil(t, "pack 2 marked uploaded", func() bool {
		volume.stagingMu.Lock()
		defer volume.stagingMu.Unlock()
		return len(volume.uploadedPackIDs) == 1
	})
	if err := volume.commitReadyUnstableWrites(ctx); err != nil {
		t.Fatalf("commitReadyUnstableWrites failed: %v", err)
	}
	if volume.DurableWriteToken() != 0 {
		t.Fatalf("durable_write_token = %d after out-of-order pack 2 upload, want 0", volume.DurableWriteToken())
	}

	// Release pack 1: both tokens commit in order and durable_write_token reaches 2.
	close(backend.release[0])
	waitUntil(t, "durable_write_token == 2", func() bool { return volume.DurableWriteToken() == 2 })
	assertReadFileMatches(t, ctx, server, volumeID, inode1, payload1)
	assertReadFileMatches(t, ctx, server, volumeID, inode2, payload2)

	// Unlink while open retains unstable data until Release; final Unlink drops immediately.
	blockingBackend := newBlockingPackPutBackend()
	defer blockingBackend.unblockPackPuts()
	serverUnlink := NewTestServer(t, blockingBackend, WithServerSyncCoalesceWindow(10*time.Minute))
	defer closeTestServer(t, serverUnlink)
	volumeUnlink := createLocalDurabilityVolume(t, ctx, serverUnlink, "vol-unlink-drop")

	openResp, err := serverUnlink.CreateFile(ctx, &pb.CreateFileRequest{
		VolumeId: "vol-unlink-drop", ParentInode: 1, Name: "open.bin", Mode: 0644,
	})
	if err != nil || openResp.GetError() != 0 {
		t.Fatalf("CreateFile(open) failed: err=%v code=%d", err, openResp.GetError())
	}
	openInode := openResp.GetAttr().GetInode().GetIno()
	openPayload := makeIncompressiblePayload(64*1024, 33)
	mustWriteFileDirect(t, ctx, serverUnlink, "vol-unlink-drop", openInode, 0, openPayload)
	if resp, err := serverUnlink.Unlink(ctx, &pb.UnlinkRequest{
		VolumeId: "vol-unlink-drop", ParentInode: 1, Name: "open.bin",
	}); err != nil || !resp.GetSuccess() {
		t.Fatalf("Unlink(open) failed: err=%v code=%d", err, resp.GetError())
	}
	assertReadFileMatches(t, ctx, serverUnlink, "vol-unlink-drop", openInode, openPayload)
	if resp, err := serverUnlink.Release(ctx, &pb.ReleaseRequest{
		VolumeId: "vol-unlink-drop", Inode: openInode, Fh: openResp.GetFh(),
	}); err != nil || resp.GetError() != 0 {
		t.Fatalf("Release failed: err=%v code=%d", err, resp.GetError())
	}
	waitUntil(t, "durable_write_token == 1 after orphan Release", func() bool {
		return volumeUnlink.DurableWriteToken() == 1
	})

	noHandleResp, err := serverUnlink.CreateFile(ctx, &pb.CreateFileRequest{
		VolumeId: "vol-unlink-drop", ParentInode: 1, Name: "ephemeral.bin", Mode: 0644, NoHandle: true,
	})
	if err != nil || noHandleResp.GetError() != 0 {
		t.Fatalf("CreateFile(ephemeral) failed: err=%v code=%d", err, noHandleResp.GetError())
	}
	mustWriteFileDirect(t, ctx, serverUnlink, "vol-unlink-drop", noHandleResp.GetAttr().GetInode().GetIno(), 0, makeIncompressiblePayload(64*1024, 34))
	if resp, err := serverUnlink.Unlink(ctx, &pb.UnlinkRequest{
		VolumeId: "vol-unlink-drop", ParentInode: 1, Name: "ephemeral.bin",
	}); err != nil || !resp.GetSuccess() {
		t.Fatalf("Unlink(ephemeral) failed: err=%v code=%d", err, resp.GetError())
	}
	waitUntil(t, "durable_write_token == 2 after final Unlink", func() bool {
		return volumeUnlink.DurableWriteToken() == 2
	})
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
	write1 := mustWriteFileDirect(t, ctx, server, volumeID, inodeID, 0, initial)

	assertBlockedUntilUnblock(t, backend, "SetAttr(Size)", func() error {
		resp, err := server.SetAttr(ctx, &pb.SetAttrRequest{
			VolumeId: volumeID, Inode: inodeID, Size: proto.Int64(96 * 1024),
		})
		if err == nil && resp.GetError() != 0 {
			return fmt.Errorf("SetAttr(Size) errno %d", resp.GetError())
		}
		return err
	})
	if volume.DurableWriteToken() < write1.GetWriteToken() {
		t.Fatalf("durable_write_token = %d, want >= %d", volume.DurableWriteToken(), write1.GetWriteToken())
	}
	assertReadFileMatches(t, ctx, server, volumeID, inodeID, initial[:96*1024])

	backend.blockPackPuts()
	patch := makeIncompressiblePayload(64*1024, 52)
	write2 := mustWriteFileDirect(t, ctx, server, volumeID, inodeID, 0, patch)
	assertBlockedUntilUnblock(t, backend, "GrowFile", func() error {
		_, err := volume.GrowFile(ctx, inodeID, 128*1024)
		return err
	})
	if volume.DurableWriteToken() < write2.GetWriteToken() {
		t.Fatalf("durable_write_token = %d, want >= %d", volume.DurableWriteToken(), write2.GetWriteToken())
	}
	wantGrown := make([]byte, 128*1024)
	copy(wantGrown, patch)
	copy(wantGrown[64*1024:96*1024], initial[64*1024:96*1024])
	assertReadFileMatches(t, ctx, server, volumeID, inodeID, wantGrown)

	backend.blockPackPuts()
	write3 := mustWriteFileDirect(t, ctx, server, volumeID, inodeID, 64*1024, makeIncompressiblePayload(64*1024, 53))
	assertBlockedUntilUnblock(t, backend, "PunchHole", func() error {
		_, err := volume.PunchHole(ctx, inodeID, 64*1024+1024, 4096, true)
		return err
	})
	if volume.DurableWriteToken() < write3.GetWriteToken() {
		t.Fatalf("durable_write_token = %d, want >= %d", volume.DurableWriteToken(), write3.GetWriteToken())
	}
}

func TestUnstableWrites_UncleanCloseReopenEmptyPVCAndOtherDurabilityModes(t *testing.T) {
	ctx := t.Context()

	t.Run("UncleanCloseEmptyPVC", func(t *testing.T) {
		const volumeID = "vol-unstable-empty-pvc"
		backend := newBlockingPackPutBackend()
		defer backend.unblockPackPuts()

		server1 := NewTestServer(t, backend, WithServerMetadataDir(t.TempDir()), WithServerSyncCoalesceWindow(10*time.Minute))
		volume1 := createLocalDurabilityVolume(t, ctx, server1, volumeID)
		verifier1 := volume1.WriteVerifier()
		inodeID := mustCreateFile(t, ctx, server1, volumeID, "pending.bin")
		payload := makeIncompressiblePayload(128*1024, 71)
		writeResp := mustWriteFileDirect(t, ctx, server1, volumeID, inodeID, 0, payload)
		if writeResp.GetWriteToken() == 0 || writeResp.GetWriteVerifier() != verifier1 {
			t.Fatalf("WriteFile = (verifier=%d token=%d), want (%d >0)",
				writeResp.GetWriteVerifier(), writeResp.GetWriteToken(), verifier1)
		}
		assertReadFileMatches(t, ctx, server1, volumeID, inodeID, payload)
		if err := server1.Close(); err != nil {
			t.Fatalf("server1.Close failed: %v", err)
		}
		backend.unblockPackPuts()

		server2 := NewTestServer(t, backend, WithServerMetadataDir(t.TempDir()))
		defer closeTestServer(t, server2)
		volume2, err := server2.getOrCreateVolume(ctx, volumeID)
		if err != nil {
			t.Fatalf("getOrCreateVolume(server2) failed: %v", err)
		}
		if volume2.WriteVerifier() == 0 || volume2.WriteVerifier() == verifier1 {
			t.Fatalf("reopened write_verifier = %d, want fresh non-zero != %d", volume2.WriteVerifier(), verifier1)
		}
		if attr, err := server2.GetAttr(ctx, &pb.GetAttrRequest{VolumeId: volumeID, Inode: inodeID}); err != nil ||
			attr.GetError() != 0 || attr.GetAttr().GetInode().GetSize() != 0 {
			t.Fatalf("reopened GetAttr size=%d code=%d err=%v, want 0",
				attr.GetAttr().GetInode().GetSize(), attr.GetError(), err)
		}
		if manifest, err := server2.GetManifest(ctx, &pb.GetManifestRequest{VolumeId: volumeID, Inode: inodeID}); err != nil ||
			manifest.GetError() != 0 || len(manifest.GetChunkSha256()) != 0 {
			t.Fatalf("reopened GetManifest chunks=%d code=%d err=%v, want 0",
				len(manifest.GetChunkSha256()), manifest.GetError(), err)
		}
		assertReadFileMatches(t, ctx, server2, volumeID, inodeID, nil)
	})

	for _, durability := range []string{"object-store", "none"} {
		t.Run("ZeroWriteToken_"+durability, func(t *testing.T) {
			server := NewTestServer(t, NewMemoryBackend())
			defer closeTestServer(t, server)
			volumeID := "vol-token-zero-" + durability
			volume := createDirectWriteVolume(t, ctx, server, volumeID, map[string]string{"blob-durability": durability})
			inodeID := mustCreateFile(t, ctx, server, volumeID, "file.bin")
			resp := mustWriteFileDirect(t, ctx, server, volumeID, inodeID, 0, makeIncompressiblePayload(128*1024, 91))
			if resp.GetWriteVerifier() != volume.WriteVerifier() || resp.GetWriteVerifier() == 0 ||
				resp.GetWriteToken() != 0 || resp.GetDurableWriteToken() != 0 {
				t.Fatalf("durability=%s tokens=(verifier=%d write=%d durable=%d), want (%d 0 0)",
					durability, resp.GetWriteVerifier(), resp.GetWriteToken(), resp.GetDurableWriteToken(), volume.WriteVerifier())
			}
		})
	}
}
