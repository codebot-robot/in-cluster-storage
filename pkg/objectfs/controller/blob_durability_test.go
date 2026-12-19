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
	"strings"
	"sync/atomic"
	"testing"

	"github.com/container-storage-interface/spec/lib/go/csi"
	pb "github.com/gke-labs/in-cluster-storage/pkg/api/objectfs/v1alpha1"
	"github.com/gke-labs/in-cluster-storage/pkg/objectfs/blob"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// packPutRejectingBackend wraps an ObjectStorageBackend, counting and rejecting
// PutObject calls for pack keys matching blockedPrefix (or all pack keys if empty).
type packPutRejectingBackend struct {
	ObjectStorageBackend
	blockedPrefix string
	packPutCount  atomic.Int64
}

func (b *packPutRejectingBackend) PutObject(ctx context.Context, volumeID, key string, data blob.ByteStream) (blob.ObjectVersion, error) {
	isPack := strings.HasPrefix(key, "packs/") || strings.HasPrefix(key, "blobs/")
	if isPack && (b.blockedPrefix == "" || strings.HasPrefix(key, b.blockedPrefix)) {
		b.packPutCount.Add(1)
		return blob.ObjectVersion{}, errors.New("pack uploads are blocked for test")
	}
	return b.ObjectStorageBackend.PutObject(ctx, volumeID, key, data)
}

func TestCSIBlobDurabilityParameter(t *testing.T) {
	ctx := t.Context()
	server := NewTestServer(t, NewMemoryBackend())
	csiController := NewCSIController(server)

	makeReq := func(name string, params map[string]string) *csi.CreateVolumeRequest {
		return &csi.CreateVolumeRequest{
			Name: name,
			VolumeCapabilities: []*csi.VolumeCapability{
				{AccessMode: &csi.VolumeCapability_AccessMode{Mode: csi.VolumeCapability_AccessMode_MULTI_NODE_MULTI_WRITER}},
			},
			Parameters: params,
		}
	}

	// Unset defaults to OBJECT_STORE while stored stays UNSPECIFIED.
	if _, err := csiController.CreateVolume(ctx, makeReq("vol-blob-default", nil)); err != nil {
		t.Fatalf("CreateVolume default failed: %v", err)
	}
	defaultVol, err := server.getOrCreateVolume(ctx, "vol-blob-default")
	if err != nil {
		t.Fatalf("getOrCreateVolume default failed: %v", err)
	}
	if defaultVol.BlobDurability() != pb.BlobDurability_BLOB_DURABILITY_OBJECT_STORE {
		t.Fatalf("default effective BlobDurability = %v, want OBJECT_STORE", defaultVol.BlobDurability())
	}
	if defaultVol.StoredBlobDurability() != pb.BlobDurability_BLOB_DURABILITY_UNSPECIFIED {
		t.Fatalf("default stored BlobDurability = %v, want UNSPECIFIED", defaultVol.StoredBlobDurability())
	}

	// Explicit "object-store" is persisted.
	if _, err := csiController.CreateVolume(ctx, makeReq("vol-blob-object-store", map[string]string{"blob-durability": "object-store"})); err != nil {
		t.Fatalf("CreateVolume object-store failed: %v", err)
	}
	objVol, err := server.getOrCreateVolume(ctx, "vol-blob-object-store")
	if err != nil {
		t.Fatalf("getOrCreateVolume object-store failed: %v", err)
	}
	if objVol.StoredBlobDurability() != pb.BlobDurability_BLOB_DURABILITY_OBJECT_STORE {
		t.Fatalf("object-store stored BlobDurability = %v, want OBJECT_STORE", objVol.StoredBlobDurability())
	}

	// Explicit "none" is persisted, idempotent on retry, and rejects conflicting re-create.
	if _, err := csiController.CreateVolume(ctx, makeReq("vol-blob-none", map[string]string{"blob-durability": "none"})); err != nil {
		t.Fatalf("CreateVolume none failed: %v", err)
	}
	noneVol, err := server.getOrCreateVolume(ctx, "vol-blob-none")
	if err != nil {
		t.Fatalf("getOrCreateVolume none failed: %v", err)
	}
	if noneVol.BlobDurability() != pb.BlobDurability_BLOB_DURABILITY_NONE || noneVol.StoredBlobDurability() != pb.BlobDurability_BLOB_DURABILITY_NONE {
		t.Fatalf("none volume durability = (%v, %v), want (NONE, NONE)", noneVol.BlobDurability(), noneVol.StoredBlobDurability())
	}
	if _, err := csiController.CreateVolume(ctx, makeReq("vol-blob-none", map[string]string{"blob-durability": "none"})); err != nil {
		t.Fatalf("idempotent CreateVolume none failed: %v", err)
	}
	if _, err := csiController.CreateVolume(ctx, makeReq("vol-blob-none", map[string]string{"blob-durability": "object-store"})); status.Code(err) != codes.AlreadyExists {
		t.Fatalf("conflicting CreateVolume code = %v, want AlreadyExists (err=%v)", status.Code(err), err)
	}
	if noneVol.StoredBlobDurability() != pb.BlobDurability_BLOB_DURABILITY_NONE {
		t.Fatalf("stored BlobDurability changed after conflict: got %v", noneVol.StoredBlobDurability())
	}

	// "local" is rejected with Unimplemented and does not create the volume.
	if _, err := csiController.CreateVolume(ctx, makeReq("vol-blob-local", map[string]string{"blob-durability": "local"})); status.Code(err) != codes.Unimplemented {
		t.Fatalf("CreateVolume local code = %v, want Unimplemented (err=%v)", status.Code(err), err)
	}

	// Unknown value is rejected with InvalidArgument and does not create the volume.
	if _, err := csiController.CreateVolume(ctx, makeReq("vol-blob-invalid", map[string]string{"blob-durability": "bogus"})); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("CreateVolume invalid code = %v, want InvalidArgument (err=%v)", status.Code(err), err)
	}

	// ListVolumes reports persisted blob durability and excludes rejected volumes.
	listResp, err := server.ListVolumes(ctx, &pb.ListVolumesRequest{})
	if err != nil {
		t.Fatalf("ListVolumes failed: %v", err)
	}
	gotByID := make(map[string]pb.BlobDurability, len(listResp.GetVolumes()))
	for _, info := range listResp.GetVolumes() {
		gotByID[info.GetVolumeId()] = info.GetBlobDurability()
	}
	if gotByID["vol-blob-none"] != pb.BlobDurability_BLOB_DURABILITY_NONE {
		t.Fatalf("ListVolumes vol-blob-none BlobDurability = %v, want NONE", gotByID["vol-blob-none"])
	}
	if _, exists := gotByID["vol-blob-local"]; exists {
		t.Fatal("rejected local volume should not have been created")
	}
	if _, exists := gotByID["vol-blob-invalid"]; exists {
		t.Fatal("rejected invalid volume should not have been created")
	}
}

func TestBlobDurabilityNone_MultiChunkWriteFsyncReadAndEvictor(t *testing.T) {
	ctx := t.Context()
	const noneVolumeID = "vol-ephemeral-none"
	const durableVolumeID = "vol-durable-object-store"

	backend := &packPutRejectingBackend{
		ObjectStorageBackend: NewMemoryBackend(),
		blockedPrefix:        "packs/" + noneVolumeID + "/",
	}
	server := NewTestServer(t, backend)
	csiController := NewCSIController(server)

	if _, err := csiController.CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name: noneVolumeID,
		VolumeCapabilities: []*csi.VolumeCapability{
			{AccessMode: &csi.VolumeCapability_AccessMode{Mode: csi.VolumeCapability_AccessMode_MULTI_NODE_MULTI_WRITER}},
		},
		Parameters: map[string]string{"blob-durability": "none"},
	}); err != nil {
		t.Fatalf("CreateVolume none failed: %v", err)
	}

	// Write a 3-chunk file (192 KiB > default 64 KiB chunk size) and fsync.
	const chunkSize = 64 * 1024
	payload := make([]byte, 3*chunkSize)
	for i := range payload {
		payload[i] = byte((i*31 + 17) % 251)
	}

	createResp, err := server.CreateFile(ctx, &pb.CreateFileRequest{
		VolumeId:    noneVolumeID,
		ParentInode: 1,
		Name:        "multi-chunk.bin",
		Mode:        0644,
	})
	if err != nil || createResp.GetError() != 0 {
		t.Fatalf("CreateFile failed: err=%v code=%d", err, createResp.GetError())
	}
	ino := createResp.GetAttr().GetInode().GetIno()

	writeResp, err := server.WriteFile(ctx, &pb.WriteFileRequest{
		VolumeId: noneVolumeID,
		Inode:    ino,
		Offset:   0,
		Data:     payload,
	})
	if err != nil || writeResp.GetError() != 0 {
		t.Fatalf("WriteFile failed: err=%v code=%d", err, writeResp.GetError())
	}

	fsyncResp, err := server.Fsync(ctx, &pb.FsyncRequest{
		VolumeId: noneVolumeID,
		Inode:    ino,
		Blocking: true,
	})
	if err != nil || fsyncResp.GetError() != 0 {
		t.Fatalf("Fsync failed: err=%v code=%d", err, fsyncResp.GetError())
	}

	if got := backend.packPutCount.Load(); got != 0 {
		t.Fatalf("pack PutObject calls for BLOB_DURABILITY_NONE volume = %d, want 0", got)
	}

	// Verify ReadFile returns exact written bytes.
	readResp, err := server.ReadFile(ctx, &pb.ReadFileRequest{
		VolumeId: noneVolumeID,
		Inode:    ino,
		Offset:   0,
		Size:     int64(len(payload)),
	})
	if err != nil || readResp.GetError() != 0 {
		t.Fatalf("ReadFile failed: err=%v code=%d", err, readResp.GetError())
	}
	if !bytes.Equal(readResp.GetData(), payload) {
		t.Fatalf("ReadFile data mismatch: got %d bytes", len(readResp.GetData()))
	}

	// Verify GetManifest + GetBlob returns exact written bytes for every chunk.
	manifestResp, err := server.GetManifest(ctx, &pb.GetManifestRequest{
		VolumeId: noneVolumeID,
		Inode:    ino,
	})
	if err != nil || manifestResp.GetError() != 0 {
		t.Fatalf("GetManifest failed: err=%v code=%d", err, manifestResp.GetError())
	}
	if len(manifestResp.GetChunkSha256()) != 3 {
		t.Fatalf("GetManifest chunk count = %d, want 3", len(manifestResp.GetChunkSha256()))
	}

	readViaGetBlob := func() []byte {
		t.Helper()
		var assembled []byte
		for i, hash := range manifestResp.GetChunkSha256() {
			var packTime int64
			if i < len(manifestResp.GetChunkPackTimeUnixNano()) {
				packTime = manifestResp.GetChunkPackTimeUnixNano()[i]
			}
			stream := &testGetBlobServer{ctx: ctx}
			if err := server.GetBlob(&pb.GetBlobRequest{
				VolumeId:         noneVolumeID,
				Sha256:           hash,
				PackTimeUnixNano: packTime,
			}, stream); err != nil {
				t.Fatalf("GetBlob chunk %d failed: %v", i, err)
			}
			assembled = append(assembled, bytes.Join(stream.chunks, nil)...)
		}
		return assembled
	}
	if !bytes.Equal(readViaGetBlob(), payload) {
		t.Fatal("GetBlob assembled bytes mismatch before eviction pass")
	}

	// Verify BLOB_DURABILITY_NONE packs are not counted in LocalPackCacheBytes and
	// are not evicted even when another volume pushes the pack cache over target.
	if got := server.Stats().LocalPackCacheBytes; got != 0 {
		t.Fatalf("LocalPackCacheBytes after NONE sync = %d, want 0", got)
	}
	durableVol, err := server.getOrCreateVolume(ctx, durableVolumeID)
	if err != nil {
		t.Fatalf("getOrCreateVolume durable failed: %v", err)
	}
	_ = createAndUploadPack(t, server, durableVol, "/durable.bin", 0, 1)
	if server.Stats().LocalPackCacheBytes <= 0 {
		t.Fatal("expected durable volume upload to increase LocalPackCacheBytes")
	}
	setLocalPackCacheTargetBytesForTest(server, 1)
	server.runPackCacheEvictionPass(ctx)

	noneVol, err := server.getOrCreateVolume(ctx, noneVolumeID)
	if err != nil {
		t.Fatalf("getOrCreateVolume none failed: %v", err)
	}
	noneVol.stagingMu.Lock()
	nonePackCount := len(noneVol.packs)
	noneVol.stagingMu.Unlock()
	if nonePackCount == 0 {
		t.Fatal("BLOB_DURABILITY_NONE local pack was unexpectedly evicted")
	}

	// Re-read via both ReadFile and GetBlob after eviction pass.
	readAfterEvict, err := server.ReadFile(ctx, &pb.ReadFileRequest{
		VolumeId: noneVolumeID,
		Inode:    ino,
		Offset:   0,
		Size:     int64(len(payload)),
	})
	if err != nil || readAfterEvict.GetError() != 0 || !bytes.Equal(readAfterEvict.GetData(), payload) {
		t.Fatalf("ReadFile after eviction failed or mismatched: err=%v code=%d", err, readAfterEvict.GetError())
	}
	if !bytes.Equal(readViaGetBlob(), payload) {
		t.Fatal("GetBlob assembled bytes mismatch after eviction pass")
	}
	if got := backend.packPutCount.Load(); got != 0 {
		t.Fatalf("pack PutObject calls after eviction = %d, want 0", got)
	}
}
