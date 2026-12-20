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
	"errors"
	"fmt"
	"io"
	"path"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	pb "github.com/gke-labs/in-cluster-storage/pkg/api/objectfs/v1alpha1"
	"github.com/gke-labs/in-cluster-storage/pkg/objectfs/blob"
	walclient "github.com/gke-labs/in-cluster-storage/pkg/wal/client"
	"google.golang.org/protobuf/proto"
)

type directWriteCountingStream struct {
	durabilityCountingStream
	flushCount atomic.Int64
}

func (s *directWriteCountingStream) Flush(ctx context.Context) error {
	s.flushCount.Add(1)
	return s.durabilityCountingStream.Flush(ctx)
}

func createDirectWriteVolume(t *testing.T, ctx context.Context, server *Server, volumeID string, params map[string]string) *Volume {
	t.Helper()
	if _, err := NewCSIController(server).CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name: volumeID,
		VolumeCapabilities: []*csi.VolumeCapability{
			{AccessMode: &csi.VolumeCapability_AccessMode{Mode: csi.VolumeCapability_AccessMode_MULTI_NODE_MULTI_WRITER}},
		},
		Parameters: params,
	}); err != nil {
		t.Fatalf("CreateVolume(%s) failed: %v", volumeID, err)
	}
	volume, err := server.getOrCreateVolume(ctx, volumeID)
	if err != nil {
		t.Fatalf("getOrCreateVolume(%s) failed: %v", volumeID, err)
	}
	return volume
}

func mustCreateFile(t *testing.T, ctx context.Context, server *Server, volumeID, name string) uint64 {
	t.Helper()
	response, err := server.CreateFile(ctx, &pb.CreateFileRequest{
		VolumeId:    volumeID,
		ParentInode: 1,
		Name:        name,
		Mode:        0644,
	})
	if err != nil || response.GetError() != 0 {
		t.Fatalf("CreateFile(%s) failed: err=%v code=%d", name, err, response.GetError())
	}
	return response.GetAttr().GetInode().GetIno()
}

func closeTestServer(t *testing.T, server *Server) {
	t.Helper()
	if err := server.Close(); err != nil && !errors.Is(err, context.Canceled) {
		t.Errorf("server.Close failed: %v", err)
	}
}

func mustWriteFileDirect(t *testing.T, ctx context.Context, server *Server, volumeID string, inodeID uint64, offset int64, data []byte) *pb.WriteFileResponse {
	t.Helper()
	response, err := server.WriteFile(ctx, &pb.WriteFileRequest{
		VolumeId:  volumeID,
		Inode:     inodeID,
		Offset:    offset,
		Data:      data,
		WriteMode: pb.WriteMode_LAZY,
	})
	if err != nil || response.GetError() != 0 {
		t.Fatalf("WriteFile(inode=%d, offset=%d) failed: err=%v code=%d", inodeID, offset, err, response.GetError())
	}
	return response
}

func TestDirectWrite_InlineAndPromotion(t *testing.T) {
	for _, durability := range []string{"local", "none"} {
		t.Run(durability, func(t *testing.T) {
			ctx := t.Context()
			backend := &packPutRejectingBackend{ObjectStorageBackend: NewMemoryBackend(), blockedPrefix: "packs/"}
			server := NewTestServer(t, backend)
			defer closeTestServer(t, server)

			volumeID := "vol-direct-inline-" + durability
			volume := createDirectWriteVolume(t, ctx, server, volumeID, map[string]string{"blob-durability": durability})

			eventChannel := server.broadcaster.Subscribe(volumeID)
			defer server.broadcaster.Unsubscribe(volumeID, eventChannel)

			inodeID := mustCreateFile(t, ctx, server, volumeID, "inline.txt")
			<-eventChannel

			firstWrite := mustWriteFileDirect(t, ctx, server, volumeID, inodeID, 0, bytes.Repeat([]byte("A"), 512))
			if firstWrite.GetStagingEpoch() != 0 || firstWrite.GetStreamPosition() == 0 {
				t.Fatalf("WriteFile epoch=%d pos=%d, want epoch=0 pos>0", firstWrite.GetStagingEpoch(), firstWrite.GetStreamPosition())
			}
			select {
			case event := <-eventChannel:
				if event.GetEventType() != pb.WatchEventType_EVENT_MODIFIED || event.GetStreamPosition() != firstWrite.GetStreamPosition() {
					t.Fatalf("unexpected event type=%v pos=%d", event.GetEventType(), event.GetStreamPosition())
				}
			case <-time.After(2 * time.Second):
				t.Fatal("timed out waiting for EVENT_MODIFIED")
			}

			mustWriteFileDirect(t, ctx, server, volumeID, inodeID, 256, bytes.Repeat([]byte("B"), 256))
			volume.stagingMu.Lock()
			packCount := len(volume.packs)
			stagedCount := len(volume.stagedFiles)
			volume.stagingMu.Unlock()
			if packCount != 0 || stagedCount != 0 || volume.UnuploadedPackBytes() != 0 {
				t.Fatalf("expected zero pack I/O for inline writes, got packs=%d staged=%d unuploaded=%d",
					packCount, stagedCount, volume.UnuploadedPackBytes())
			}

			wantInline := append(bytes.Repeat([]byte("A"), 256), bytes.Repeat([]byte("B"), 256)...)
			assertReadFileMatches(t, ctx, server, volumeID, inodeID, wantInline)

			// Extend past maxInlineLen and write in chunk 1: chunk 0 must promote to a sha256 chunk row.
			const targetSize = 2 * 64 * 1024
			if response, err := server.TruncateFile(ctx, &pb.TruncateFileRequest{
				VolumeId: volumeID,
				Inode:    inodeID,
				Size:     targetSize,
			}); err != nil || response.GetError() != 0 {
				t.Fatalf("TruncateFile failed: err=%v code=%d", err, response.GetError())
			}
			const patchOffset = 64*1024 + 500
			patch := []byte("PROMOTED")
			mustWriteFileDirect(t, ctx, server, volumeID, inodeID, patchOffset, patch)

			wantPromoted := make([]byte, targetSize)
			copy(wantPromoted[:len(wantInline)], wantInline)
			copy(wantPromoted[patchOffset:], patch)
			assertReadFileMatches(t, ctx, server, volumeID, inodeID, wantPromoted)
		})
	}
}

func TestDirectWrite_BarrierHandlersAndExplicitFsync(t *testing.T) {
	for _, durability := range []string{"local", "none"} {
		t.Run(durability, func(t *testing.T) {
			ctx := t.Context()
			isLocal := durability == "local"
			stream := &directWriteCountingStream{}
			localBackend := newBlockingPackPutBackend()
			rejectBackend := &packPutRejectingBackend{ObjectStorageBackend: NewMemoryBackend(), blockedPrefix: "packs/"}
			var backend ObjectStorageBackend = rejectBackend
			if isLocal {
				localBackend.blockPackPuts()
				backend = localBackend
			}

			server := NewTestServer(t, backend,
				WithServerStreamFactory(func(string) (walclient.Stream, error) { return stream, nil }),
				WithServerDurability(walclient.Permanent),
				WithServerSyncCoalesceWindow(10*time.Minute),
			)
			defer func() {
				if isLocal {
					localBackend.unblockPackPuts()
				}
				closeTestServer(t, server)
			}()

			volumeID := "vol-direct-barrier-" + durability
			volume := createDirectWriteVolume(t, ctx, server, volumeID, map[string]string{
				"blob-durability":     durability,
				"metadata-durability": "barrier",
				"consistency-mode":    "close-to-open",
			})
			inodeID := mustCreateFile(t, ctx, server, volumeID, "data.bin")

			waitsBefore := stream.waitCount.Load()
			flushesBefore := stream.flushCount.Load()

			payload := makeIncompressiblePayload(128*1024, 42)
			writeResponse := mustWriteFileDirect(t, ctx, server, volumeID, inodeID, 0, payload)
			if writeResponse.GetStagingEpoch() != 0 || writeResponse.GetStreamPosition() == 0 {
				t.Fatalf("WriteFile epoch=%d pos=%d, want epoch=0 pos>0", writeResponse.GetStagingEpoch(), writeResponse.GetStreamPosition())
			}

			// Non-blocking CLOSE Fsync and all non-fsync handlers must see committed state without WAL waits.
			if response, err := server.Fsync(ctx, &pb.FsyncRequest{
				VolumeId: volumeID, Inode: inodeID, Blocking: false, Trigger: pb.FsyncRequest_SYNC_TRIGGER_CLOSE,
			}); err != nil || response.GetError() != 0 {
				t.Fatalf("CLOSE Fsync failed: err=%v code=%d", err, response.GetError())
			}

			if attr, err := server.GetAttr(ctx, &pb.GetAttrRequest{VolumeId: volumeID, Inode: inodeID}); err != nil || attr.GetAttr().GetInode().GetSize() != int64(len(payload)) {
				t.Fatalf("GetAttr mismatch: size=%d err=%v", attr.GetAttr().GetInode().GetSize(), err)
			}
			if openResponse, err := server.Open(ctx, &pb.OpenRequest{VolumeId: volumeID, Inode: inodeID}); err != nil || openResponse.GetAttr().GetInode().GetSize() != int64(len(payload)) {
				t.Fatalf("Open mismatch: size=%d err=%v", openResponse.GetAttr().GetInode().GetSize(), err)
			}
			if stats, err := server.GetVolumeStats(ctx, &pb.GetVolumeStatsRequest{VolumeId: volumeID}); err != nil || stats.GetUsedBytes() < int64(len(payload)) {
				t.Fatalf("GetVolumeStats used=%d err=%v", stats.GetUsedBytes(), err)
			}

			manifest, err := server.GetManifest(ctx, &pb.GetManifestRequest{VolumeId: volumeID, Inode: inodeID})
			if err != nil || len(manifest.GetChunkSha256()) != 2 || len(manifest.GetChunkPackTimeUnixNano()) != 2 {
				t.Fatalf("GetManifest chunks=%d packTimes=%d err=%v", len(manifest.GetChunkSha256()), len(manifest.GetChunkPackTimeUnixNano()), err)
			}
			chunkSHAs := append([]string(nil), manifest.GetChunkSha256()...)
			chunkPackTimes := append([]int64(nil), manifest.GetChunkPackTimeUnixNano()...)

			assertReadFileMatches(t, ctx, server, volumeID, inodeID, payload)

			if response, err := server.SetAttr(ctx, &pb.SetAttrRequest{VolumeId: volumeID, Inode: inodeID, Mode: proto.Uint32(0600)}); err != nil || response.GetError() != 0 {
				t.Fatalf("SetAttr failed: err=%v code=%d", err, response.GetError())
			}
			if response, err := server.PunchHole(ctx, &pb.PunchHoleRequest{VolumeId: volumeID, Inode: inodeID, Offset: 1024, Length: 4096, KeepSize: true}); err != nil || response.GetError() != 0 {
				t.Fatalf("PunchHole failed: err=%v code=%d", err, response.GetError())
			}
			wantAfterPunch := append([]byte(nil), payload...)
			clear(wantAfterPunch[1024 : 1024+4096])
			assertReadFileMatches(t, ctx, server, volumeID, inodeID, wantAfterPunch)

			if stream.waitCount.Load() != waitsBefore || stream.flushCount.Load() != flushesBefore {
				t.Fatalf("expected 0 WAL waits/flushes in BARRIER mode, got waits=%d flushes=%d",
					stream.waitCount.Load()-waitsBefore, stream.flushCount.Load()-flushesBefore)
			}
			if volume.StagedBytes() != 0 {
				t.Fatalf("StagedBytes = %d, want 0", volume.StagedBytes())
			}

			// Explicit blocking Fsync seals open pack, flushes WAL, and on LOCAL waits for object-store upload.
			fsyncDone := make(chan error, 1)
			go func() {
				response, fsyncErr := server.Fsync(ctx, &pb.FsyncRequest{
					VolumeId: volumeID, Inode: inodeID, Blocking: true, Trigger: pb.FsyncRequest_SYNC_TRIGGER_CLIENT_REQUEST,
				})
				if fsyncErr == nil && response.GetError() != 0 {
					fsyncErr = fmt.Errorf("fsync code %d", response.GetError())
				}
				fsyncDone <- fsyncErr
			}()
			if isLocal {
				localBackend.waitForPackPutEntered(t)
				localBackend.unblockPackPuts()
			}
			if err := <-fsyncDone; err != nil {
				t.Fatalf("explicit Fsync failed: %v", err)
			}
			if stream.waitCount.Load() == waitsBefore || stream.flushCount.Load() == flushesBefore {
				t.Fatal("expected explicit Fsync to wait and flush permanent WAL stream")
			}

			if isLocal {
				coldStore := blob.NewStore(localBackend, 0)
				for i, sha := range chunkSHAs {
					if chunkPackTimes[i] <= 0 {
						t.Fatalf("chunk %d packTimeUnixNano = %d, want > 0", i, chunkPackTimes[i])
					}
					blobStream, getErr := coldStore.GetBlobByPackTime(ctx, volumeID, sha, chunkPackTimes[i])
					if getErr != nil {
						t.Fatalf("cold GetBlobByPackTime(chunk %d) failed: %v", i, getErr)
					}
					if closeErr := blobStream.Close(); closeErr != nil {
						t.Fatalf("blobStream.Close failed: %v", closeErr)
					}
				}
				verifyPackTimesInSealedRanges(t, ctx, localBackend, volumeID, chunkPackTimes)
			} else if rejectBackend.packPutCount.Load() != 0 {
				t.Fatalf("NONE pack PutObject count = %d, want 0", rejectBackend.packPutCount.Load())
			}
		})
	}
}

func verifyPackTimesInSealedRanges(t *testing.T, ctx context.Context, backend ObjectStorageBackend, volumeID string, packTimes []int64) {
	t.Helper()
	var ranges [][2]int64
	for obj, err := range backend.ListObjects(ctx, "", "packs/"+volumeID+"/") {
		if err != nil {
			t.Fatalf("ListObjects failed: %v", err)
		}
		if first, last, _, ok := blob.ParsePackFileName(path.Base(obj.Key)); ok {
			ranges = append(ranges, [2]int64{first, last})
		}
	}
	for i, packTime := range packTimes {
		matched := false
		for _, packRange := range ranges {
			if packTime >= packRange[0] && packTime <= packRange[1] {
				matched = true
				break
			}
		}
		if !matched {
			t.Fatalf("chunk %d packTimeUnixNano=%d outside sealed pack ranges %v", i, packTime, ranges)
		}
	}
}

func TestDirectWrite_ConcurrentRMWAndUnrelatedInodeIsolation(t *testing.T) {
	t.Run("SameInodeNoLostUpdate", func(t *testing.T) {
		ctx := t.Context()
		server := NewTestServer(t, NewMemoryBackend(), WithServerSyncCoalesceWindow(10*time.Minute))
		defer closeTestServer(t, server)

		volumeID := "vol-direct-rmw-same"
		createLocalDurabilityVolume(t, ctx, server, volumeID)
		inodeID := mustCreateFile(t, ctx, server, volumeID, "shared.bin")

		initial := bytes.Repeat([]byte{0xEE}, 64*1024)
		mustWriteFileDirect(t, ctx, server, volumeID, inodeID, 0, initial)

		const writers, stride = 16, 256
		var wg sync.WaitGroup
		for i := range writers {
			wg.Add(1)
			go func(index int) {
				defer wg.Done()
				mustWriteFileDirect(t, ctx, server, volumeID, inodeID, int64(index*stride), bytes.Repeat([]byte{byte(index + 1)}, stride))
			}(i)
		}
		wg.Wait()

		want := append([]byte(nil), initial...)
		for i := range writers {
			copy(want[i*stride:(i+1)*stride], bytes.Repeat([]byte{byte(i + 1)}, stride))
		}
		assertReadFileMatches(t, ctx, server, volumeID, inodeID, want)
	})

	t.Run("UnrelatedInodesDoNotBlockOnBaseChunkGet", func(t *testing.T) {
		ctx := t.Context()
		entered, release := make(chan struct{}), make(chan struct{})
		server := NewTestServer(t, newGatedGetBackend(NewMemoryBackend(), entered, release), WithServerSyncCoalesceWindow(10*time.Minute))
		defer closeTestServer(t, server)

		volumeID := "vol-direct-rmw-isolated"
		volume := createLocalDurabilityVolume(t, ctx, server, volumeID)
		inodeA := mustCreateFile(t, ctx, server, volumeID, "a.bin")
		inodeB := mustCreateFile(t, ctx, server, volumeID, "b.bin")

		mustWriteFileDirect(t, ctx, server, volumeID, inodeA, 0, makeIncompressiblePayload(64*1024, 1))
		if _, err := server.Fsync(ctx, &pb.FsyncRequest{VolumeId: volumeID, Inode: inodeA, Blocking: true, Trigger: pb.FsyncRequest_SYNC_TRIGGER_CLIENT_REQUEST}); err != nil {
			t.Fatalf("Fsync A failed: %v", err)
		}
		volume.evictAllUploadedPacksForTest()

		writeADone := make(chan error, 1)
		go func() {
			_, err := server.WriteFile(ctx, &pb.WriteFileRequest{VolumeId: volumeID, Inode: inodeA, Offset: 100, Data: []byte("PATCH")})
			writeADone <- err
		}()
		<-entered

		// Unrelated inode B must complete immediately while A is blocked fetching chunk 0.
		mustWriteFileDirect(t, ctx, server, volumeID, inodeB, 0, []byte("inline"))
		mustWriteFileDirect(t, ctx, server, volumeID, inodeB, 0, makeIncompressiblePayload(64*1024, 2))

		close(release)
		if err := <-writeADone; err != nil {
			t.Fatalf("WriteFile A failed: %v", err)
		}
	})
}

func TestDirectWrite_SealingTriggersAndCrashRecovery(t *testing.T) {
	t.Run("TimerConsolidatesSmallFileBurst", func(t *testing.T) {
		ctx := t.Context()
		backend := NewMemoryBackend()
		server := NewTestServer(t, backend, WithServerSyncCoalesceWindow(10*time.Minute))
		defer closeTestServer(t, server)

		volumeID := "vol-direct-burst"
		volume := createDirectWriteVolume(t, ctx, server, volumeID, map[string]string{
			"blob-durability": "local", "metadata-durability": "barrier",
		})
		for i := range 100 {
			inodeID := mustCreateFile(t, ctx, server, volumeID, fmt.Sprintf("f-%03d.bin", i))
			mustWriteFileDirect(t, ctx, server, volumeID, inodeID, 0, makeIncompressiblePayload(8*1024, uint64(i+1)))
			if response, err := server.Fsync(ctx, &pb.FsyncRequest{
				VolumeId: volumeID, Inode: inodeID, Blocking: false, Trigger: pb.FsyncRequest_SYNC_TRIGGER_CLOSE,
			}); err != nil || response.GetError() != 0 {
				t.Fatalf("CLOSE Fsync failed: err=%v code=%d", err, response.GetError())
			}
		}

		// All 100 files must consolidate into a single open pack with the seal timer armed.
		volume.stagingMu.Lock()
		activeEntries := 0
		if volume.activePack != nil {
			activeEntries = volume.activePack.Count()
		}
		timerArmed := volume.openPackSealTimer != nil
		if timerArmed {
			volume.openPackSealTimer.Reset(10 * time.Millisecond)
		}
		volume.stagingMu.Unlock()
		if activeEntries != 100 || !timerArmed {
			t.Fatalf("expected 100 entries in single open pack with armed timer, got entries=%d timerArmed=%v", activeEntries, timerArmed)
		}

		waitForLocalUploadsComplete(t, volume)
		if count := countVolumePacksInBackend(t, ctx, backend, volumeID); count != 1 {
			t.Fatalf("100 small files produced %d packs, want 1", count)
		}
	})

	t.Run("ByteCapAndCancelledSealCaller", func(t *testing.T) {
		ctx := t.Context()
		backend := NewMemoryBackend()
		server := NewTestServer(t, backend, WithServerSyncCoalesceWindow(10*time.Minute))
		defer closeTestServer(t, server)

		volumeID := "vol-direct-caps-cancel"
		volume := createLocalDurabilityVolume(t, ctx, server, volumeID)
		volume.limits.maxPackBytes = 160 * 1024

		inodeID := mustCreateFile(t, ctx, server, volumeID, "capped.bin")
		payload := makeIncompressiblePayload(3*64*1024, 7)
		mustWriteFileDirect(t, ctx, server, volumeID, inodeID, 0, payload)

		// Byte cap seals pack 1 eagerly without Fsync.
		deadline := time.Now().Add(10 * time.Second)
		for time.Now().Before(deadline) && countVolumePacksInBackend(t, ctx, backend, volumeID) < 1 {
			time.Sleep(20 * time.Millisecond)
		}
		if count := countVolumePacksInBackend(t, ctx, backend, volumeID); count < 1 {
			t.Fatalf("expected eager byte-cap seal upload, got %d packs", count)
		}

		// Calling sealOpenLocalPack with an already-cancelled ctx must still finish sealing
		// the remaining open pack on v.uploadContext and upload it (never orphan it).
		cancelledCtx, cancel := context.WithCancel(ctx)
		cancel()
		if err := volume.sealOpenLocalPack(cancelledCtx, pb.BlobDurability_BLOB_DURABILITY_LOCAL); err != nil && !errors.Is(err, context.Canceled) {
			t.Fatalf("sealOpenLocalPack unexpected error: %v", err)
		}

		waitForLocalUploadsComplete(t, volume)
		if count := countVolumePacksInBackend(t, ctx, backend, volumeID); count < 2 {
			t.Fatalf("expected detached pack to finish sealing and upload after caller cancellation, got %d packs", count)
		}
		assertReadFileMatches(t, ctx, server, volumeID, inodeID, payload)
	})

	t.Run("CrashRestartRecoversUnsealedOpenPack", func(t *testing.T) {
		ctx := t.Context()
		const volumeID = "vol-direct-unsealed-restart"
		backend := &toggleablePackPutBackend{ObjectStorageBackend: NewMemoryBackend()}
		backend.failPackPut.Store(true)
		metadataDirectory := t.TempDir()

		server1 := NewTestServer(t, backend, WithServerMetadataDir(metadataDirectory), WithServerSyncCoalesceWindow(10*time.Minute))
		createLocalDurabilityVolume(t, ctx, server1, volumeID)
		inodeID := mustCreateFile(t, ctx, server1, volumeID, "unsealed.bin")
		payload := makeIncompressiblePayload(128*1024, 77)
		mustWriteFileDirect(t, ctx, server1, volumeID, inodeID, 0, payload)
		if err := server1.Close(); err != nil {
			t.Fatalf("server1.Close failed: %v", err)
		}

		server2 := NewTestServer(t, backend, WithServerMetadataDir(metadataDirectory))
		defer func() {
			if err := server2.Close(); err != nil && !errors.Is(err, context.Canceled) {
				t.Errorf("server2.Close failed: %v", err)
			}
		}()
		volume2, err := server2.getOrCreateVolume(ctx, volumeID)
		if err != nil {
			t.Fatalf("server2.getOrCreateVolume failed: %v", err)
		}
		assertReadFileMatches(t, ctx, server2, volumeID, inodeID, payload)
		backend.failPackPut.Store(false)
		waitForLocalUploadsComplete(t, volume2)
		if count := countVolumePacksInBackend(t, ctx, backend, volumeID); count != 1 {
			t.Fatalf("backend pack count after restart recovery = %d, want 1", count)
		}
	})
}

func TestDirectWrite_ObjectStore_InlineAndChunkedCommit(t *testing.T) {
	ctx := t.Context()
	backend := &toggleablePackPutBackend{ObjectStorageBackend: NewMemoryBackend()}
	server := NewTestServer(t, backend)
	defer closeTestServer(t, server)

	const volumeID = "vol-direct-object-store-commit"
	volume, err := server.getOrCreateVolume(ctx, volumeID)
	if err != nil {
		t.Fatalf("getOrCreateVolume failed: %v", err)
	}
	if volume.BlobDurability() != pb.BlobDurability_BLOB_DURABILITY_OBJECT_STORE {
		t.Fatalf("BlobDurability = %v, want BLOB_DURABILITY_OBJECT_STORE", volume.BlobDurability())
	}

	eventCh := server.broadcaster.Subscribe(volumeID)
	defer server.broadcaster.Unsubscribe(volumeID, eventCh)

	inodeID := mustCreateFile(t, ctx, server, volumeID, "file.bin")

	// 1. Inline writes (<= maxInlineLen) must commit directly with zero object-store PUTs.
	backend.failPackPut.Store(true)
	inline1 := []byte("hello")
	resp1 := mustWriteFileDirect(t, ctx, server, volumeID, inodeID, 0, inline1)
	if resp1.GetStagingEpoch() != 0 || resp1.GetStreamPosition() == 0 {
		t.Fatalf("inline WriteFile stagingEpoch=%d streamPos=%d, want 0 and > 0", resp1.GetStagingEpoch(), resp1.GetStreamPosition())
	}
	inline2 := []byte("-world")
	resp2 := mustWriteFileDirect(t, ctx, server, volumeID, inodeID, int64(len(inline1)), inline2)
	if resp2.GetStreamPosition() <= resp1.GetStreamPosition() {
		t.Fatalf("second inline streamPos=%d did not advance past %d", resp2.GetStreamPosition(), resp1.GetStreamPosition())
	}
	if count := countVolumePacksInBackend(t, ctx, backend, volumeID); count != 0 {
		t.Fatalf("expected 0 object-store packs after inline writes, got %d", count)
	}
	assertReadFileMatches(t, ctx, server, volumeID, inodeID, append(inline1, inline2...))

	// 2. Strict OBJECT_STORE invariant: failed chunked PutObject must not commit metadata.
	chunkedPayload := makeIncompressiblePayload(96*1024, 17)
	failedResp, failedErr := server.WriteFile(ctx, &pb.WriteFileRequest{
		VolumeId: volumeID,
		Inode:    inodeID,
		Offset:   0,
		Data:     chunkedPayload,
	})
	if failedErr == nil && failedResp.GetError() == 0 {
		t.Fatal("expected chunked WriteFile to fail when object-store PutObject fails")
	}
	assertReadFileMatches(t, ctx, server, volumeID, inodeID, []byte("hello-world"))

	// 3. Re-enable object-store PUTs: chunked WriteFile uploads blobs first, then commits metadata.
	backend.failPackPut.Store(false)
	resp3 := mustWriteFileDirect(t, ctx, server, volumeID, inodeID, 0, chunkedPayload)
	if resp3.GetStagingEpoch() != 0 || resp3.GetStreamPosition() <= resp2.GetStreamPosition() {
		t.Fatalf("chunked WriteFile stagingEpoch=%d streamPos=%d, want 0 and > %d",
			resp3.GetStagingEpoch(), resp3.GetStreamPosition(), resp2.GetStreamPosition())
	}
	if count := countVolumePacksInBackend(t, ctx, backend, volumeID); count != 1 {
		t.Fatalf("expected 1 object-store pack after chunked WriteFile, got %d", count)
	}
	if volume.StagedBytes() != 0 || volume.UnuploadedPackBytes() != 0 {
		t.Fatalf("expected 0 staged/unuploaded bytes on OBJECT_STORE, got staged=%d unuploaded=%d",
			volume.StagedBytes(), volume.UnuploadedPackBytes())
	}
	assertReadFileMatches(t, ctx, server, volumeID, inodeID, chunkedPayload)

	// Verify EVENT_MODIFIED was broadcast for the committed WriteFile stream position.
	sawModified := false
	drainDeadline := time.After(2 * time.Second)
	for !sawModified {
		select {
		case evt := <-eventCh:
			if evt.GetEventType() == pb.WatchEventType_EVENT_MODIFIED && evt.GetInode() == inodeID && evt.GetStreamPosition() == resp3.GetStreamPosition() {
				sawModified = true
			}
		case <-drainDeadline:
			t.Fatalf("timed out waiting for EVENT_MODIFIED at streamPos=%d", resp3.GetStreamPosition())
		}
	}
}

func TestDirectWrite_ObjectStore_ConcurrencyAndIsolation(t *testing.T) {
	t.Run("SameInodeSerializesPartialChunkRMWAndUpload", func(t *testing.T) {
		ctx := t.Context()
		server := NewTestServer(t, NewMemoryBackend())
		defer closeTestServer(t, server)

		const volumeID = "vol-object-store-rmw-serial"
		inodeID := mustCreateFile(t, ctx, server, volumeID, "rmw.bin")

		initial := bytes.Repeat([]byte{0xAA}, 64*1024)
		mustWriteFileDirect(t, ctx, server, volumeID, inodeID, 0, initial)

		const writers = 8
		const stride = 512
		var wg sync.WaitGroup
		for i := range writers {
			wg.Add(1)
			go func(index int) {
				defer wg.Done()
				mustWriteFileDirect(t, ctx, server, volumeID, inodeID, int64(index*stride), bytes.Repeat([]byte{byte(index + 1)}, stride))
			}(i)
		}
		wg.Wait()

		want := append([]byte(nil), initial...)
		for i := range writers {
			copy(want[i*stride:(i+1)*stride], bytes.Repeat([]byte{byte(i + 1)}, stride))
		}
		assertReadFileMatches(t, ctx, server, volumeID, inodeID, want)
	})

	t.Run("UnrelatedInodesDoNotBlockOnObjectStorePut", func(t *testing.T) {
		ctx := t.Context()
		backend := newRecordingBackend(NewMemoryBackend())
		server := NewTestServer(t, backend)
		defer closeTestServer(t, server)

		const volumeID = "vol-object-store-put-isolated"
		inodeA := mustCreateFile(t, ctx, server, volumeID, "a.bin")
		inodeB := mustCreateFile(t, ctx, server, volumeID, "b.bin")

		// Gate only the first pack PutObject (inode A's upload).
		gateEntered := make(chan struct{}, 1)
		gateRelease := make(chan struct{})
		backend.setGate(gateEntered, gateRelease)
		release := sync.OnceFunc(func() { close(gateRelease) })
		defer release()

		payloadA := makeIncompressiblePayload(64*1024, 1)
		writeADone := make(chan error, 1)
		go func() {
			resp, err := server.WriteFile(ctx, &pb.WriteFileRequest{
				VolumeId: volumeID,
				Inode:    inodeA,
				Offset:   0,
				Data:     payloadA,
			})
			if err == nil && resp.GetError() != 0 {
				err = fmt.Errorf("WriteFile A errno=%d", resp.GetError())
			}
			writeADone <- err
		}()

		select {
		case <-gateEntered:
		case err := <-writeADone:
			t.Fatalf("WriteFile A returned before PutObject gate: %v", err)
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for WriteFile A to enter PutObject gate")
		}

		// Clear the gate so subsequent uploads (inode B) are not held while inode A remains parked.
		backend.setGate(nil, nil)

		// Unrelated metadata ops and chunked WriteFile on inode B must complete immediately
		// without waiting for inode A's network I/O (proves v.mu is not held across PutBlobs).
		if mkResp, err := server.Mkdir(ctx, &pb.MkdirRequest{VolumeId: volumeID, ParentInode: 1, Name: "dir-during-put", Mode: 0755}); err != nil || mkResp.GetError() != 0 {
			t.Fatalf("Mkdir during WriteFile A PutObject failed: err=%v code=%d", err, mkResp.GetError())
		}
		payloadB := makeIncompressiblePayload(64*1024, 2)
		mustWriteFileDirect(t, ctx, server, volumeID, inodeB, 0, payloadB)
		assertReadFileMatches(t, ctx, server, volumeID, inodeB, payloadB)

		release()
		if err := <-writeADone; err != nil {
			t.Fatalf("WriteFile A failed: %v", err)
		}
		assertReadFileMatches(t, ctx, server, volumeID, inodeA, payloadA)
	})
}

func TestDirectWrite_ObjectStore_ImmediateVisibilityAcrossAllRPCs(t *testing.T) {
	ctx := t.Context()
	backend := NewMemoryBackend()
	server := NewTestServer(t, backend)
	defer closeTestServer(t, server)

	const volumeID = "vol-object-store-all-rpcs"
	const chunkSize = 64 * 1024
	payload := makeIncompressiblePayload(2*chunkSize, 42)

	inodeID := mustCreateFile(t, ctx, server, volumeID, "main.bin")
	writeResp := mustWriteFileDirect(t, ctx, server, volumeID, inodeID, 0, payload)
	if writeResp.GetNewSize() != int64(len(payload)) || writeResp.GetStagingEpoch() != 0 || writeResp.GetStreamPosition() == 0 {
		t.Fatalf("WriteFile response unexpected: %+v", writeResp)
	}

	// 1. GetAttr
	attrResp, err := server.GetAttr(ctx, &pb.GetAttrRequest{VolumeId: volumeID, Inode: inodeID})
	if err != nil || attrResp.GetError() != 0 || attrResp.GetAttr().GetInode().GetSize() != int64(len(payload)) {
		t.Fatalf("GetAttr: err=%v code=%d size=%d want=%d", err, attrResp.GetError(), attrResp.GetAttr().GetInode().GetSize(), len(payload))
	}

	// 2. Lookup
	lookupResp, err := server.Lookup(ctx, &pb.LookupRequest{VolumeId: volumeID, ParentInode: 1, Name: "main.bin"})
	if err != nil || lookupResp.GetError() != 0 || lookupResp.GetAttr().GetInode().GetSize() != int64(len(payload)) {
		t.Fatalf("Lookup: err=%v code=%d size=%d want=%d", err, lookupResp.GetError(), lookupResp.GetAttr().GetInode().GetSize(), len(payload))
	}

	// 3. ReadDir
	readDirResp, err := server.ReadDir(ctx, &pb.ReadDirRequest{VolumeId: volumeID, Inode: 1})
	if err != nil || readDirResp.GetError() != 0 {
		t.Fatalf("ReadDir: err=%v code=%d", err, readDirResp.GetError())
	}
	foundInReadDir := false
	for _, entry := range readDirResp.GetEntries() {
		if entry.GetName() == "main.bin" && entry.GetInode().GetSize() == int64(len(payload)) {
			foundInReadDir = true
		}
	}
	if !foundInReadDir {
		t.Fatal("ReadDir did not immediately observe committed WriteFile size")
	}

	// 4. ReadFile
	assertReadFileMatches(t, ctx, server, volumeID, inodeID, payload)

	// 5. GetManifest (+ verify blobs exist in object storage via cold blob store)
	manifestResp, err := server.GetManifest(ctx, &pb.GetManifestRequest{VolumeId: volumeID, Inode: inodeID})
	if err != nil || manifestResp.GetError() != 0 || len(manifestResp.GetChunkSha256()) != 2 || len(manifestResp.GetChunkPackTimeUnixNano()) != 2 {
		t.Fatalf("GetManifest: err=%v code=%d chunks=%d packTimes=%d",
			err, manifestResp.GetError(), len(manifestResp.GetChunkSha256()), len(manifestResp.GetChunkPackTimeUnixNano()))
	}
	coldStore := blob.NewStore(backend, 0)
	for i, sha := range manifestResp.GetChunkSha256() {
		packTime := manifestResp.GetChunkPackTimeUnixNano()[i]
		if sha == "" || packTime == 0 {
			t.Fatalf("GetManifest chunk %d missing sha256 or packTime: sha=%q packTime=%d", i, sha, packTime)
		}
		stream, getErr := coldStore.GetBlobByPackTime(ctx, volumeID, sha, packTime)
		if getErr != nil {
			t.Fatalf("cold GetBlobByPackTime chunk %d failed: %v", i, getErr)
		}
		gotChunk, readErr := io.ReadAll(stream)
		_ = stream.Close()
		if readErr != nil || !bytes.Equal(gotChunk, payload[i*chunkSize:(i+1)*chunkSize]) {
			t.Fatalf("cold object-store chunk %d mismatch: err=%v len=%d", i, readErr, len(gotChunk))
		}
	}

	// 6. Open
	openResp, err := server.Open(ctx, &pb.OpenRequest{VolumeId: volumeID, Inode: inodeID})
	if err != nil || openResp.GetError() != 0 || openResp.GetAttr().GetInode().GetSize() != int64(len(payload)) {
		t.Fatalf("Open: err=%v code=%d size=%d", err, openResp.GetError(), openResp.GetAttr().GetInode().GetSize())
	}

	// 7. SetAttr
	newMode := uint32(0600)
	setAttrResp, err := server.SetAttr(ctx, &pb.SetAttrRequest{VolumeId: volumeID, Inode: inodeID, Mode: &newMode})
	if err != nil || setAttrResp.GetError() != 0 || setAttrResp.GetAttr().GetInode().GetSize() != int64(len(payload)) {
		t.Fatalf("SetAttr: err=%v code=%d size=%d", err, setAttrResp.GetError(), setAttrResp.GetAttr().GetInode().GetSize())
	}

	// 8. SetXAttr & 9. RemoveXAttr
	if resp, err := server.SetXAttr(ctx, &pb.SetXAttrRequest{VolumeId: volumeID, Inode: inodeID, Name: "user.k", Value: []byte("v")}); err != nil || resp.GetError() != 0 {
		t.Fatalf("SetXAttr: err=%v code=%d", err, resp.GetError())
	}
	if resp, err := server.RemoveXAttr(ctx, &pb.RemoveXAttrRequest{VolumeId: volumeID, Inode: inodeID, Name: "user.k"}); err != nil || resp.GetError() != 0 {
		t.Fatalf("RemoveXAttr: err=%v code=%d", err, resp.GetError())
	}
	assertReadFileMatches(t, ctx, server, volumeID, inodeID, payload)

	// 10. Link
	if resp, err := server.Link(ctx, &pb.LinkRequest{VolumeId: volumeID, OldInode: inodeID, NewParentInode: 1, NewName: "linked.bin"}); err != nil || resp.GetError() != 0 || resp.GetAttr().GetInode().GetSize() != int64(len(payload)) {
		t.Fatalf("Link: err=%v code=%d size=%d", err, resp.GetError(), resp.GetAttr().GetInode().GetSize())
	}

	// 11. Rename
	if resp, err := server.Rename(ctx, &pb.RenameRequest{VolumeId: volumeID, OldParentInode: 1, OldName: "main.bin", NewParentInode: 1, NewName: "renamed.bin"}); err != nil || resp.GetError() != 0 {
		t.Fatalf("Rename: err=%v code=%d", err, resp.GetError())
	}
	renamedLookup, err := server.Lookup(ctx, &pb.LookupRequest{VolumeId: volumeID, ParentInode: 1, Name: "renamed.bin"})
	if err != nil || renamedLookup.GetError() != 0 || renamedLookup.GetAttr().GetInode().GetSize() != int64(len(payload)) {
		t.Fatalf("Lookup(renamed.bin): err=%v code=%d size=%d", err, renamedLookup.GetError(), renamedLookup.GetAttr().GetInode().GetSize())
	}

	// 12. PunchHole
	if resp, err := server.PunchHole(ctx, &pb.PunchHoleRequest{VolumeId: volumeID, Inode: inodeID, Offset: 1024, Length: 4096}); err != nil || resp.GetError() != 0 {
		t.Fatalf("PunchHole: err=%v code=%d", err, resp.GetError())
	}
	expected := append([]byte(nil), payload...)
	clear(expected[1024 : 1024+4096])
	assertReadFileMatches(t, ctx, server, volumeID, inodeID, expected)

	// 13. GrowFile (TruncateFile with GrowOnly: true)
	if resp, err := server.TruncateFile(ctx, &pb.TruncateFileRequest{VolumeId: volumeID, Inode: inodeID, Size: 100, GrowOnly: true}); err != nil || resp.GetError() != 0 || resp.GetAttr().GetInode().GetSize() != int64(len(payload)) {
		t.Fatalf("GrowFile(smaller): err=%v code=%d size=%d want=%d", err, resp.GetError(), resp.GetAttr().GetInode().GetSize(), len(payload))
	}
	grownSize := int64(len(payload) + 8192)
	if resp, err := server.TruncateFile(ctx, &pb.TruncateFileRequest{VolumeId: volumeID, Inode: inodeID, Size: grownSize, GrowOnly: true}); err != nil || resp.GetError() != 0 || resp.GetAttr().GetInode().GetSize() != grownSize {
		t.Fatalf("GrowFile(larger): err=%v code=%d size=%d", err, resp.GetError(), resp.GetAttr().GetInode().GetSize())
	}
	expected = append(expected, make([]byte, 8192)...)
	assertReadFileMatches(t, ctx, server, volumeID, inodeID, expected)

	// 14. TruncateFile (shrink)
	shrunkSize := int64(chunkSize + 512)
	if resp, err := server.TruncateFile(ctx, &pb.TruncateFileRequest{VolumeId: volumeID, Inode: inodeID, Size: shrunkSize}); err != nil || resp.GetError() != 0 || resp.GetAttr().GetInode().GetSize() != shrunkSize {
		t.Fatalf("TruncateFile(shrink): err=%v code=%d size=%d", err, resp.GetError(), resp.GetAttr().GetInode().GetSize())
	}
	assertReadFileMatches(t, ctx, server, volumeID, inodeID, expected[:shrunkSize])

	// 15. CreateFile (existing file with Truncate: true)
	createTruncResp, err := server.CreateFile(ctx, &pb.CreateFileRequest{
		VolumeId:    volumeID,
		ParentInode: 1,
		Name:        "renamed.bin",
		Mode:        0644,
		Truncate:    true,
	})
	if err != nil || createTruncResp.GetError() != 0 || createTruncResp.GetAttr().GetInode().GetSize() != 0 {
		t.Fatalf("CreateFile(Truncate): err=%v code=%d size=%d", err, createTruncResp.GetError(), createTruncResp.GetAttr().GetInode().GetSize())
	}
	assertReadFileMatches(t, ctx, server, volumeID, inodeID, nil)
}
