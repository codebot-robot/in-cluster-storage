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
