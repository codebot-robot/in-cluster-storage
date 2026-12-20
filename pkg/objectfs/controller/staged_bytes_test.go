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
	"context"
	"strings"
	"testing"
	"time"

	pb "github.com/gke-labs/in-cluster-storage/pkg/api/objectfs/v1alpha1"
	"github.com/gke-labs/in-cluster-storage/pkg/objectfs/blob"
	walclient "github.com/gke-labs/in-cluster-storage/pkg/wal/client"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestControllerStagedBytesAccounting(t *testing.T) {
	ctx := t.Context()
	backend := newRecordingBackend(NewMemoryBackend())
	server := NewTestServer(t, backend,
		WithServerBlobDurability(pb.BlobDurability_BLOB_DURABILITY_LOCAL),
		WithServerSyncCoalesceWindow(10*time.Minute),
		WithServerMaxStagingBytes(64*1024*1024),
	)
	defer func() {
		if closeError := server.Close(); closeError != nil {
			t.Errorf("server.Close failed: %v", closeError)
		}
	}()

	if staged := server.Stats().LocalStagingBytes; staged != 0 {
		t.Fatalf("expected initial localStagingBytes = 0, got %d", staged)
	}

	volume1ID := "test-accounting-volume-1"
	createResponse1, err := testCreateFile(ctx, server, volume1ID, "/file1.bin", 0644, nil, 0, 0)
	if err != nil || createResponse1.GetError() != 0 {
		t.Fatalf("CreateFile file 1 failed: %v", err)
	}
	inode1 := createResponse1.GetAttr().GetInode().GetIno()

	// Volume 1 writes 50 KiB to its local pack.
	data50K := make([]byte, 50*1024)
	writeResponse1, err := server.WriteFile(ctx, &pb.WriteFileRequest{
		VolumeId:  volume1ID,
		Inode:     inode1,
		Offset:    0,
		Data:      data50K,
		WriteMode: pb.WriteMode_LAZY,
	})
	if err != nil || writeResponse1.GetError() != 0 {
		t.Fatalf("WriteFile volume 1 failed: %v", err)
	}
	vol1Bytes := server.Stats().LocalStagingBytes
	if vol1Bytes <= 0 {
		t.Fatalf("expected server localStagingBytes > 0 after volume 1 write, got %d", vol1Bytes)
	}

	volume2ID := "test-accounting-volume-2"
	createResponse2, err := testCreateFile(ctx, server, volume2ID, "/file2.bin", 0644, nil, 0, 0)
	if err != nil || createResponse2.GetError() != 0 {
		t.Fatalf("CreateFile file 2 failed: %v", err)
	}
	inode2 := createResponse2.GetAttr().GetInode().GetIno()

	// Volume 2 writes 30 KiB to its local pack.
	data30K := make([]byte, 30*1024)
	writeResponse2, err := server.WriteFile(ctx, &pb.WriteFileRequest{
		VolumeId:  volume2ID,
		Inode:     inode2,
		Offset:    0,
		Data:      data30K,
		WriteMode: pb.WriteMode_LAZY,
	})
	if err != nil || writeResponse2.GetError() != 0 {
		t.Fatalf("WriteFile volume 2 failed: %v", err)
	}
	bothBytes := server.Stats().LocalStagingBytes
	vol2Bytes := bothBytes - vol1Bytes
	if vol2Bytes <= 0 {
		t.Fatalf("expected volume 2 write to increase localStagingBytes above %d, got %d", vol1Bytes, bothBytes)
	}

	// Volume 1 fsyncs to upload its local pack. Total drops to volume 2's unuploaded bytes.
	fsyncResponse, err := server.Fsync(ctx, &pb.FsyncRequest{VolumeId: volume1ID, Inode: inode1, Blocking: true})
	if err != nil || !fsyncResponse.GetSuccess() {
		t.Fatalf("Fsync volume 1 failed: %v", err)
	}
	if staged := server.Stats().LocalStagingBytes; staged != vol2Bytes {
		t.Fatalf("expected server localStagingBytes = %d after volume 1 sync, got %d", vol2Bytes, staged)
	}

	// Close volume 2 while it still has unuploaded local pack bytes.
	volume2, err := server.getOrCreateVolume(t.Context(), volume2ID)
	if err != nil {
		t.Fatalf("getOrCreateVolume volume 2 failed: %v", err)
	}
	if err := volume2.Close(); err != nil {
		t.Fatalf("volume 2 Close failed: %v", err)
	}

	// Staged bytes must return to zero.
	if staged := server.Stats().LocalStagingBytes; staged != 0 {
		t.Fatalf("expected server localStagingBytes = 0 after volume 2 Close, got %d", staged)
	}
}

// blockingUploadBackend wraps an ObjectStorageBackend to hold pack uploads until explicitly released.
type blockingUploadBackend struct {
	ObjectStorageBackend
	uploadEntered chan struct{}
	releaseUpload chan struct{}
}

func (b *blockingUploadBackend) PutObject(ctx context.Context, volumeID, key string, stream blob.ByteStream) (blob.ObjectVersion, error) {
	isPack := strings.Contains(key, "blobs/") || strings.HasSuffix(key, ".pack")
	if isPack {
		select {
		case b.uploadEntered <- struct{}{}:
		default:
		}
		select {
		case <-b.releaseUpload:
		case <-ctx.Done():
			return blob.ObjectVersion{}, ctx.Err()
		}
	}
	return b.ObjectStorageBackend.PutObject(ctx, volumeID, key, stream)
}

func TestControllerStagedBytesAccounting_CloseVolumeWithInFlightSync(t *testing.T) {
	ctx := t.Context()
	backend := &blockingUploadBackend{
		ObjectStorageBackend: NewMemoryBackend(),
		uploadEntered:        make(chan struct{}, 1),
		releaseUpload:        make(chan struct{}),
	}
	volume1ID := "test-inflight-vol-1"
	volume2ID := "test-inflight-vol-2"

	stream1 := &durabilityCountingStream{}
	stream2 := &durabilityCountingStream{}
	server := NewTestServer(t, backend,
		WithServerBlobDurability(pb.BlobDurability_BLOB_DURABILITY_LOCAL),
		WithServerSyncCoalesceWindow(10*time.Minute),
		WithServerMetadataIndex("memory"),
		WithServerStreamFactory(func(volumeID string) (walclient.Stream, error) {
			if volumeID == volume1ID {
				return stream1, nil
			}
			return stream2, nil
		}),
	)

	// Create files on volume 1 and volume 2.
	createResp1, err := testCreateFile(ctx, server, volume1ID, "/file1.bin", 0644, nil, 0, 0)
	if err != nil || createResp1.GetError() != 0 {
		t.Fatalf("CreateFile vol1 failed: %v", err)
	}
	inode1 := createResp1.GetAttr().GetInode().GetIno()

	createResp2, err := testCreateFile(ctx, server, volume2ID, "/file2.bin", 0644, nil, 0, 0)
	if err != nil || createResp2.GetError() != 0 {
		t.Fatalf("CreateFile vol2 failed: %v", err)
	}
	inode2 := createResp2.GetAttr().GetInode().GetIno()

	// Write chunked (> maxInlineLen) payloads to volume 1 and volume 2.
	data1 := make([]byte, 16*1024)
	writeResp1, err := server.WriteFile(ctx, &pb.WriteFileRequest{
		VolumeId:  volume1ID,
		Inode:     inode1,
		Offset:    0,
		Data:      data1,
		WriteMode: pb.WriteMode_LAZY,
	})
	if err != nil || writeResp1.GetError() != 0 {
		t.Fatalf("WriteFile vol1 failed: %v", err)
	}

	data2 := make([]byte, 16*1024)
	writeResp2, err := server.WriteFile(ctx, &pb.WriteFileRequest{
		VolumeId:  volume2ID,
		Inode:     inode2,
		Offset:    0,
		Data:      data2,
		WriteMode: pb.WriteMode_LAZY,
	})
	if err != nil || writeResp2.GetError() != 0 {
		t.Fatalf("WriteFile vol2 failed: %v", err)
	}

	// Start a blocking sync on volume 1 so that the pack upload is in flight.
	syncDone := make(chan error, 1)
	go func() {
		_, err := server.Fsync(ctx, &pb.FsyncRequest{
			VolumeId: volume1ID,
			Inode:    inode1,
			Blocking: true,
		})
		syncDone <- err
	}()

	// Wait until pack upload enters the backend gate.
	select {
	case <-backend.uploadEntered:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for upload to enter gate")
	}

	// Close the first volume while the pack upload is in flight.
	volume1, err := server.getOrCreateVolume(t.Context(), volume1ID)
	if err != nil {
		t.Fatalf("getOrCreateVolume vol1 failed: %v", err)
	}
	if err := volume1.Close(); err != nil {
		t.Fatalf("volume 1 Close failed: %v", err)
	}

	// Release the upload.
	close(backend.releaseUpload)

	select {
	case err := <-syncDone:
		if status.Code(err) != codes.Unavailable && err != nil {
			t.Fatalf("expected nil or Unavailable error after closing volume mid-upload, got: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for sync to finish")
	}

	// Assert the closed volume's unuploaded bytes are zero.
	if unuploaded := volume1.UnuploadedPackBytes(); unuploaded != 0 {
		t.Fatalf("expected volume 1 UnuploadedPackBytes = 0, got %d", unuploaded)
	}

	// Assert controller-wide local staging total equals the second volume's unuploaded bytes.
	volume2, err := server.getOrCreateVolume(t.Context(), volume2ID)
	if err != nil {
		t.Fatalf("getOrCreateVolume vol2 failed: %v", err)
	}
	volume2Unuploaded := volume2.UnuploadedPackBytes()
	if volume2Unuploaded <= 0 {
		t.Fatalf("expected volume 2 UnuploadedPackBytes > 0, got %d", volume2Unuploaded)
	}

	stats := server.Stats()
	if stats.LocalStagingBytes != volume2Unuploaded {
		t.Fatalf("expected LocalStagingBytes = %d, got %d", volume2Unuploaded, stats.LocalStagingBytes)
	}
}
