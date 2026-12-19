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
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	pb "github.com/gke-labs/in-cluster-storage/pkg/api/objectfs/v1alpha1"
	"github.com/gke-labs/in-cluster-storage/pkg/objectfs/blob"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// toggleablePackPutBackend wraps an ObjectStorageBackend and rejects PutObject
// calls for pack/blob keys while failPackPut is true.
type toggleablePackPutBackend struct {
	ObjectStorageBackend
	failPackPut  atomic.Bool
	packPutFails atomic.Int64
}

func (b *toggleablePackPutBackend) PutObject(ctx context.Context, volumeID, key string, data blob.ByteStream) (blob.ObjectVersion, error) {
	if b.failPackPut.Load() && (strings.HasPrefix(key, "packs/") || strings.HasPrefix(key, "blobs/")) {
		b.packPutFails.Add(1)
		return blob.ObjectVersion{}, errors.New("simulated object store pack upload outage")
	}
	return b.ObjectStorageBackend.PutObject(ctx, volumeID, key, data)
}

func makeIncompressiblePayload(size int, seed uint64) []byte {
	output := make([]byte, size)
	var state [8]byte
	for offset := 0; offset < size; offset += 32 {
		binary.LittleEndian.PutUint64(state[:], seed+uint64(offset))
		sum := sha256.Sum256(state[:])
		copy(output[offset:], sum[:])
	}
	return output
}

func createLocalDurabilityVolume(t *testing.T, ctx context.Context, server *Server, volumeID string) *Volume {
	t.Helper()
	csiController := NewCSIController(server)
	if _, err := csiController.CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name: volumeID,
		VolumeCapabilities: []*csi.VolumeCapability{
			{AccessMode: &csi.VolumeCapability_AccessMode{Mode: csi.VolumeCapability_AccessMode_MULTI_NODE_MULTI_WRITER}},
		},
		Parameters: map[string]string{"blob-durability": "local"},
	}); err != nil {
		t.Fatalf("CreateVolume(%s, local) failed: %v", volumeID, err)
	}
	volume, err := server.getOrCreateVolume(ctx, volumeID)
	if err != nil {
		t.Fatalf("getOrCreateVolume(%s) failed: %v", volumeID, err)
	}
	return volume
}

func createWriteAndFsyncFile(t *testing.T, ctx context.Context, server *Server, volumeID, filePath string, payload []byte) uint64 {
	t.Helper()
	createResponse, err := testCreateFile(ctx, server, volumeID, filePath, 0644, nil, 0, 0)
	if err != nil || createResponse.GetError() != 0 {
		t.Fatalf("CreateFile(%s) failed: err=%v code=%d", filePath, err, createResponse.GetError())
	}
	inodeID := createResponse.GetAttr().GetInode().GetIno()
	writeResponse, err := server.WriteFile(ctx, &pb.WriteFileRequest{
		VolumeId:  volumeID,
		Inode:     inodeID,
		Offset:    0,
		Data:      payload,
		WriteMode: pb.WriteMode_LAZY,
	})
	if err != nil || writeResponse.GetError() != 0 {
		t.Fatalf("WriteFile(%s) failed: err=%v code=%d", filePath, err, writeResponse.GetError())
	}
	fsyncResponse, err := server.Fsync(ctx, &pb.FsyncRequest{
		VolumeId: volumeID,
		Inode:    inodeID,
		Blocking: true,
	})
	if err != nil || fsyncResponse.GetError() != 0 {
		t.Fatalf("Fsync(%s) failed: err=%v code=%d", filePath, err, fsyncResponse.GetError())
	}
	return inodeID
}

func assertReadFileMatches(t *testing.T, ctx context.Context, server *Server, volumeID string, inodeID uint64, expected []byte) {
	t.Helper()
	readResponse, err := server.ReadFile(ctx, &pb.ReadFileRequest{
		VolumeId: volumeID,
		Inode:    inodeID,
		Offset:   0,
		Size:     int64(len(expected)),
	})
	if err != nil || readResponse.GetError() != 0 {
		t.Fatalf("ReadFile(inode=%d) failed: err=%v code=%d", inodeID, err, readResponse.GetError())
	}
	if !bytes.Equal(readResponse.GetData(), expected) {
		t.Fatalf("ReadFile(inode=%d) data mismatch (got %d bytes, want %d)", inodeID, len(readResponse.GetData()), len(expected))
	}
}

func countVolumePacksInBackend(t *testing.T, ctx context.Context, backend ObjectStorageBackend, volumeID string) int {
	t.Helper()
	count := 0
	for _, err := range backend.ListObjects(ctx, "", "packs/"+volumeID+"/") {
		if err != nil {
			t.Fatalf("ListObjects failed: %v", err)
		}
		count++
	}
	return count
}

func waitForLocalUploadsComplete(t *testing.T, volume *Volume) {
	t.Helper()
	volume.stagingMu.Lock()
	defer volume.stagingMu.Unlock()
	deadlineTimer := time.AfterFunc(15*time.Second, func() {
		volume.stagingMu.Lock()
		volume.syncCond.Broadcast()
		volume.stagingMu.Unlock()
	})
	defer deadlineTimer.Stop()

	deadline := time.Now().Add(15 * time.Second)
	for {
		pendingCount := 0
		for _, info := range volume.packs {
			if info != nil && info.localDurable && info.state != packUploaded {
				pendingCount++
			}
		}
		if volume.unuploadedPackBytes == 0 && pendingCount == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for local uploads to complete (unuploadedPackBytes=%d, pendingPacks=%d)",
				volume.unuploadedPackBytes, pendingCount)
		}
		volume.syncCond.Wait()
	}
}

func TestBlobDurabilityLocal_SyncDuringOutageAndBackgroundRecovery(t *testing.T) {
	ctx := t.Context()
	const volumeID = "vol-local-outage-recovery"
	const perVolumeStagingLimit = 256 * 1024

	backend := &toggleablePackPutBackend{ObjectStorageBackend: NewMemoryBackend()}
	backend.failPackPut.Store(true)

	server := NewTestServer(t, backend,
		WithServerMaxStagingBytes(perVolumeStagingLimit),
		WithServerLocalPackCacheTargetBytes(1),
	)
	volume := createLocalDurabilityVolume(t, ctx, server, volumeID)

	payload := makeIncompressiblePayload(192*1024, 1)
	inodeID := createWriteAndFsyncFile(t, ctx, server, volumeID, "/local.bin", payload)

	if packCount := countVolumePacksInBackend(t, ctx, backend, volumeID); packCount != 0 {
		t.Fatalf("backend pack count during outage = %d, want 0", packCount)
	}

	// ReadFile, GetManifest, and GetBlob must serve exact bytes from the local pack.
	assertReadFileMatches(t, ctx, server, volumeID, inodeID, payload)

	manifestResponse, err := server.GetManifest(ctx, &pb.GetManifestRequest{VolumeId: volumeID, Inode: inodeID})
	if err != nil || manifestResponse.GetError() != 0 {
		t.Fatalf("GetManifest during outage failed: err=%v code=%d", err, manifestResponse.GetError())
	}
	if len(manifestResponse.GetChunkSha256()) != 3 {
		t.Fatalf("GetManifest chunks = %d, want 3", len(manifestResponse.GetChunkSha256()))
	}
	var firstPackTime int64
	if len(manifestResponse.GetChunkPackTimeUnixNano()) > 0 {
		firstPackTime = manifestResponse.GetChunkPackTimeUnixNano()[0]
	}
	blobStream := &testGetBlobServer{ctx: ctx}
	if err := server.GetBlob(&pb.GetBlobRequest{
		VolumeId:         volumeID,
		Sha256:           manifestResponse.GetChunkSha256()[0],
		PackTimeUnixNano: firstPackTime,
	}, blobStream); err != nil {
		t.Fatalf("GetBlob during outage failed: %v", err)
	}
	if gotChunk := bytes.Join(blobStream.chunks, nil); !bytes.Equal(gotChunk, payload[:64*1024]) {
		t.Fatalf("GetBlob chunk 0 mismatch (got %d bytes, want %d)", len(gotChunk), 64*1024)
	}

	// Unuploaded pack must remain pinned against the pack cache evictor and count
	// toward staging limits until upload succeeds.
	unuploadedBytes := volume.UnuploadedPackBytes()
	if unuploadedBytes <= 0 {
		t.Fatalf("UnuploadedPackBytes = %d, want > 0", unuploadedBytes)
	}
	stats := server.Stats()
	if stats.LocalStagingBytes != unuploadedBytes {
		t.Fatalf("LocalStagingBytes = %d, want %d", stats.LocalStagingBytes, unuploadedBytes)
	}
	if stats.LocalPackCacheBytes != 0 {
		t.Fatalf("LocalPackCacheBytes = %d, want 0 while pack is unuploaded", stats.LocalPackCacheBytes)
	}

	server.runPackCacheEvictionPass(ctx)
	assertReadFileMatches(t, ctx, server, volumeID, inodeID, payload)

	// Exceeding max-staging-bytes while the unuploaded pack is pinned must return ENOSPC.
	secondCreate, err := testCreateFile(ctx, server, volumeID, "/overflow.bin", 0644, nil, 0, 0)
	if err != nil || secondCreate.GetError() != 0 {
		t.Fatalf("CreateFile overflow failed: err=%v code=%d", err, secondCreate.GetError())
	}
	overflowInode := secondCreate.GetAttr().GetInode().GetIno()
	overflowWrite, err := server.WriteFile(ctx, &pb.WriteFileRequest{
		VolumeId:  volumeID,
		Inode:     overflowInode,
		Offset:    0,
		Data:      makeIncompressiblePayload(128*1024, 2),
		WriteMode: pb.WriteMode_LAZY,
	})
	if err != nil {
		t.Fatalf("WriteFile overflow RPC error: %v", err)
	}
	if overflowWrite.GetError() != int32(syscall.ENOSPC) {
		t.Fatalf("WriteFile overflow error = %d, want ENOSPC (%d)", overflowWrite.GetError(), syscall.ENOSPC)
	}

	// Recover the object store: background uploader must upload the pack and
	// release the staging budget. Even after local cache eviction, ReadFile must
	// serve the exact bytes from object storage.
	backend.failPackPut.Store(false)
	waitForLocalUploadsComplete(t, volume)

	if packCount := countVolumePacksInBackend(t, ctx, backend, volumeID); packCount != 1 {
		t.Fatalf("backend pack count after recovery = %d, want 1", packCount)
	}
	if remaining := volume.UnuploadedPackBytes(); remaining != 0 {
		t.Fatalf("UnuploadedPackBytes after upload = %d, want 0", remaining)
	}
	if stats := server.Stats(); stats.LocalStagingBytes != 0 {
		t.Fatalf("LocalStagingBytes after upload = %d, want 0", stats.LocalStagingBytes)
	}

	server.runPackCacheEvictionPass(ctx)
	assertReadFileMatches(t, ctx, server, volumeID, inodeID, payload)

	// Previously rejected write now succeeds once staging budget is released.
	retryWrite, err := server.WriteFile(ctx, &pb.WriteFileRequest{
		VolumeId:  volumeID,
		Inode:     overflowInode,
		Offset:    0,
		Data:      makeIncompressiblePayload(128*1024, 2),
		WriteMode: pb.WriteMode_LAZY,
	})
	if err != nil || retryWrite.GetError() != 0 {
		t.Fatalf("WriteFile after recovery failed: err=%v code=%d", err, retryWrite.GetError())
	}
}

func TestBlobDurabilityLocal_RecoverAndUploadAfterRestart(t *testing.T) {
	ctx := t.Context()
	const volumeID = "vol-local-restart-recovery"

	backend := &toggleablePackPutBackend{ObjectStorageBackend: NewMemoryBackend()}
	backend.failPackPut.Store(true)
	metadataDirectory := t.TempDir()

	// Phase 1: write and fsync while object store is failing, then close before upload completes.
	server1 := NewTestServer(t, backend, WithServerMetadataDir(metadataDirectory))
	createLocalDurabilityVolume(t, ctx, server1, volumeID)
	payload := makeIncompressiblePayload(128*1024, 10)
	inodeID := createWriteAndFsyncFile(t, ctx, server1, volumeID, "/survive.bin", payload)

	if packCount := countVolumePacksInBackend(t, ctx, backend, volumeID); packCount != 0 {
		t.Fatalf("backend pack count before close = %d, want 0", packCount)
	}
	if err := server1.Close(); err != nil {
		t.Fatalf("server1.Close failed: %v", err)
	}

	// Phase 2: reopen on the same metadataDirectory while object store is still failing.
	// The recovered pack must serve reads immediately and count against staging budget.
	server2 := NewTestServer(t, backend, WithServerMetadataDir(metadataDirectory))
	volume2, err := server2.getOrCreateVolume(ctx, volumeID)
	if err != nil {
		t.Fatalf("getOrCreateVolume(server2) failed: %v", err)
	}

	assertReadFileMatches(t, ctx, server2, volumeID, inodeID, payload)
	if volume2.UnuploadedPackBytes() <= 0 || server2.Stats().LocalStagingBytes <= 0 {
		t.Fatalf("expected recovered unuploaded pack to count toward staging budget, got vol=%d server=%d",
			volume2.UnuploadedPackBytes(), server2.Stats().LocalStagingBytes)
	}

	// Recover object store: recovered pack finishes uploading in the background.
	backend.failPackPut.Store(false)
	waitForLocalUploadsComplete(t, volume2)

	if packCount := countVolumePacksInBackend(t, ctx, backend, volumeID); packCount != 1 {
		t.Fatalf("backend pack count after restart upload = %d, want 1", packCount)
	}
	if volume2.UnuploadedPackBytes() != 0 || server2.Stats().LocalStagingBytes != 0 {
		t.Fatalf("expected staging budget released after upload, got vol=%d server=%d",
			volume2.UnuploadedPackBytes(), server2.Stats().LocalStagingBytes)
	}
}

func TestBlobDurabilityLocal_LostLocalPackBeforeUploadReturnsError(t *testing.T) {
	ctx := t.Context()
	const volumeID = "vol-local-lost-pack"

	backend := &toggleablePackPutBackend{ObjectStorageBackend: NewMemoryBackend()}
	metadataDirectory := t.TempDir()

	server1 := NewTestServer(t, backend, WithServerMetadataDir(metadataDirectory))
	volume1 := createLocalDurabilityVolume(t, ctx, server1, volumeID)

	// File A: written and uploaded to object storage before outage.
	payloadA := makeIncompressiblePayload(128*1024, 100)
	inodeA := createWriteAndFsyncFile(t, ctx, server1, volumeID, "/uploaded.bin", payloadA)
	waitForLocalUploadsComplete(t, volume1)

	// Block pack uploads, then write and fsync File B (local only, never uploaded).
	backend.failPackPut.Store(true)
	payloadB := makeIncompressiblePayload(128*1024, 200)
	inodeB := createWriteAndFsyncFile(t, ctx, server1, volumeID, "/unuploaded.bin", payloadB)
	if err := server1.Close(); err != nil {
		t.Fatalf("server1.Close failed: %v", err)
	}

	// Reopen on an empty localStorageDir (staging directory wiped before File B's pack uploaded).
	backend.failPackPut.Store(false)
	server2 := NewTestServer(t, backend, WithServerMetadataDir(t.TempDir()))
	volume2, err := server2.getOrCreateVolume(ctx, volumeID)
	if err != nil {
		t.Fatalf("getOrCreateVolume(server2) failed: %v", err)
	}

	// File B must return EIO / blob.ErrNotFound, never zeros.
	_, _, _, directReadErr := volume2.ReadFile(ctx, inodeB, 0, int64(len(payloadB)))
	if !errors.Is(directReadErr, blob.ErrNotFound) {
		t.Fatalf("volume2.ReadFile(unuploaded) err = %v, want wrapping blob.ErrNotFound", directReadErr)
	}
	readBResponse, err := server2.ReadFile(ctx, &pb.ReadFileRequest{
		VolumeId: volumeID,
		Inode:    inodeB,
		Offset:   0,
		Size:     int64(len(payloadB)),
	})
	if err != nil {
		t.Fatalf("server2.ReadFile(unuploaded) RPC error: %v", err)
	}
	if readBResponse.GetError() != int32(syscall.EIO) {
		t.Fatalf("server2.ReadFile(unuploaded) error = %d, want EIO (%d)", readBResponse.GetError(), syscall.EIO)
	}
	if len(readBResponse.GetData()) != 0 {
		t.Fatalf("server2.ReadFile(unuploaded) returned %d bytes on error, want 0", len(readBResponse.GetData()))
	}

	chunkBDigest := sha256.Sum256(payloadB[:64*1024])
	missingStream := &testGetBlobServer{ctx: ctx}
	if err := server2.GetBlob(&pb.GetBlobRequest{
		VolumeId: volumeID,
		Sha256:   hex.EncodeToString(chunkBDigest[:]),
	}, missingStream); status.Code(err) != codes.NotFound {
		t.Fatalf("GetBlob(unuploaded) code = %v, want NotFound (err=%v)", status.Code(err), err)
	}

	// File A (already uploaded) remains readable.
	assertReadFileMatches(t, ctx, server2, volumeID, inodeA, payloadA)
}
