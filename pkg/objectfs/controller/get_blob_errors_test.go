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
	"crypto/sha256"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	pb "github.com/gke-labs/in-cluster-storage/pkg/api/objectfs/v1alpha1"
	"github.com/gke-labs/in-cluster-storage/pkg/grpcutil"
	"github.com/gke-labs/in-cluster-storage/pkg/objectfs/blob"
	"github.com/gke-labs/in-cluster-storage/pkg/objectstore/inmemorystorage"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func TestGetBlob_ErrorCodes(t *testing.T) {
	ctx := t.Context()
	missingDigest := sha256.Sum256([]byte("absent-blob"))
	missingSHA := missingDigest[:]

	t.Run("InvalidLength", func(t *testing.T) {
		server := NewTestServer(t, inmemorystorage.New())
		for _, bad := range [][]byte{nil, {}, []byte("short"), make([]byte, 31), make([]byte, 33), make([]byte, 64)} {
			err := server.GetBlob(&pb.GetBlobRequest{Sha256: bad}, &testGetBlobServer{ctx: ctx})
			if status.Code(err) != codes.InvalidArgument {
				t.Fatalf("GetBlob(len=%d) code = %v, want %v (err=%v)", len(bad), status.Code(err), codes.InvalidArgument, err)
			}
		}
	})

	t.Run("Absent", func(t *testing.T) {
		server := NewTestServer(t, inmemorystorage.New())
		err := server.GetBlob(&pb.GetBlobRequest{Sha256: missingSHA}, &testGetBlobServer{ctx: ctx})
		if status.Code(err) != codes.NotFound {
			t.Fatalf("GetBlob absent code = %v, want %v (err=%v)", status.Code(err), codes.NotFound, err)
		}
	})

	t.Run("Unavailable", func(t *testing.T) {
		backend := &snapshotFaultBackend{Backend: inmemorystorage.New()}
		server := NewTestServer(t, backend)
		backend.failList.Store(true)
		t.Cleanup(func() { backend.failList.Store(false) })

		err := server.GetBlob(&pb.GetBlobRequest{Sha256: missingSHA}, &testGetBlobServer{ctx: ctx})
		if status.Code(err) != codes.Unavailable {
			t.Fatalf("GetBlob unavailable code = %v, want %v (err=%v)", status.Code(err), codes.Unavailable, err)
		}
		if delay, resend := grpcutil.ResendDelay(err); !resend || delay != time.Second {
			t.Fatalf("ResendDelay(%v) = (%v, %v), want (%v, true)", err, delay, resend, time.Second)
		}
	})

	t.Run("Corrupt", func(t *testing.T) {
		backend := inmemorystorage.New()
		corruptPackKey := "blobs/corrupt-pack-1.pack"
		if _, err := backend.PutObject(ctx, "", corruptPackKey, blob.NewByteStreamFromBytes([]byte("corrupt-pack-bytes"))); err != nil {
			t.Fatalf("PutObject corrupt pack failed: %v", err)
		}

		server := NewTestServer(t, backend)
		err := server.GetBlob(&pb.GetBlobRequest{Sha256: missingSHA}, &testGetBlobServer{ctx: ctx})
		if status.Code(err) != codes.Internal {
			t.Fatalf("GetBlob corrupt code = %v, want %v (err=%v)", status.Code(err), codes.Internal, err)
		}
		message := status.Convert(err).Message()
		wantMessage := fmt.Sprintf("failed to get blob %x", missingDigest)
		if message != wantMessage {
			t.Fatalf("GetBlob corrupt status message = %q, want %q", message, wantMessage)
		}
		if strings.Contains(message, "blobs/") || strings.Contains(message, ".pack") {
			t.Fatalf("GetBlob corrupt status message leaked object key: %q", message)
		}
	})

	t.Run("ChecksumMismatch", func(t *testing.T) {
		backend := inmemorystorage.New()
		encoded, err := blob.EncodeBlob(ctx, blob.NewByteStreamFromBytes([]byte("indexed-blob-payload")), false)
		if err != nil {
			t.Fatalf("EncodeBlob failed: %v", err)
		}

		packPath := filepath.Join(t.TempDir(), "bitrot.pack")
		packHandle, err := os.Create(packPath)
		if err != nil {
			t.Fatalf("Create temp pack failed: %v", err)
		}
		packFile, writeErr := blob.WritePackfile(ctx, packHandle, []*blob.EncodedBlob{encoded})
		closeErr := packHandle.Close()
		if writeErr != nil {
			t.Fatalf("WritePackfile failed: %v", writeErr)
		}
		if closeErr != nil {
			t.Fatalf("Close temp pack failed: %v", closeErr)
		}
		packBytes, err := os.ReadFile(packPath)
		if err != nil {
			t.Fatalf("ReadFile temp pack failed: %v", err)
		}

		packBytes[packFile.Entries[0].DataOffset] ^= 0xFF
		packKey := "blobs/bitrot-pack-1.pack"
		if _, err := backend.PutObject(ctx, "", packKey, blob.NewByteStreamFromBytes(packBytes)); err != nil {
			t.Fatalf("PutObject bitrot pack failed: %v", err)
		}

		server := NewTestServer(t, backend)
		digest := encoded.SHA256
		listResponse, err := server.ListBlobs(ctx, &pb.ListBlobsRequest{})
		if err != nil {
			t.Fatalf("ListBlobs failed: %v", err)
		}
		if !slices.ContainsFunc(listResponse.GetSha256(), func(item []byte) bool { return bytes.Equal(item, digest[:]) }) {
			t.Fatalf("ListBlobs did not index blob %x: got %v", digest, listResponse.GetSha256())
		}

		err = server.GetBlob(&pb.GetBlobRequest{Sha256: digest[:]}, &testGetBlobServer{ctx: ctx})
		if status.Code(err) != codes.Internal {
			t.Fatalf("GetBlob checksum mismatch code = %v, want %v (err=%v)", status.Code(err), codes.Internal, err)
		}
		message := status.Convert(err).Message()
		wantMessage := fmt.Sprintf("failed to get blob %x", digest)
		if message != wantMessage {
			t.Fatalf("GetBlob checksum mismatch status message = %q, want %q", message, wantMessage)
		}
	})
}

func TestVolumeRejectsMalformedSHA256Metadata(t *testing.T) {
	ctx := t.Context()
	vol := MustNewVolume(t, "test-malformed-sha", NewMemoryBackend(), NewEventBroadcaster())
	defer func() {
		if err := vol.Close(); err != nil {
			t.Errorf("vol.Close failed: %v", err)
		}
	}()

	// Pre-flag-day 64-byte ASCII hex string unmarshaled as protobuf bytes (wire type 2).
	legacyHexBytes := []byte(strings.Repeat("a", 64))

	t.Run("MalformedFileChunkSha256", func(t *testing.T) {
		vol.mu.Lock()
		tx := vol.beginTxLocked("seed-malformed-chunk")
		ino := vol.allocInode(tx)
		if _, err := tx.Insert(ctx, &pb.Inode{
			Ino:       proto.Uint64(ino),
			Mode:      0100644,
			Size:      4096,
			ChunkSize: 64 * 1024,
			Nlink:     1,
		}); err != nil {
			vol.mu.Unlock()
			t.Fatalf("Insert Inode: %v", err)
		}
		if _, err := tx.Insert(ctx, &pb.FileChunk{
			Ino:    proto.Uint64(ino),
			Index:  proto.Uint32(0),
			Sha256: legacyHexBytes,
		}); err != nil {
			vol.mu.Unlock()
			t.Fatalf("Insert FileChunk: %v", err)
		}
		if _, err := vol.commitTxLocked(ctx, tx); err != nil {
			vol.mu.Unlock()
			t.Fatalf("commitTxLocked: %v", err)
		}
		vol.mu.Unlock()

		if _, _, _, err := vol.ReadFile(ctx, ino, 0, 16); err == nil || !strings.Contains(err.Error(), "invalid sha256 length") {
			t.Fatalf("ReadFile error = %v, want invalid sha256 length", err)
		}
		if _, err := vol.GetManifest(ctx, ino); err == nil || !strings.Contains(err.Error(), "invalid sha256 length") {
			t.Fatalf("GetManifest error = %v, want invalid sha256 length", err)
		}
		// Partial write exercises resolveChunkRowLocked point lookup.
		if _, _, _, err := vol.WriteFile(ctx, ino, 100, []byte("patch")); err == nil || !strings.Contains(err.Error(), "invalid sha256 length") {
			t.Fatalf("WriteFile error = %v, want invalid sha256 length", err)
		}
	})

	t.Run("MalformedInodeContentSha256", func(t *testing.T) {
		vol.mu.Lock()
		tx := vol.beginTxLocked("seed-malformed-content-sha")
		ino := vol.allocInode(tx)
		if _, err := tx.Insert(ctx, &pb.Inode{
			Ino:           proto.Uint64(ino),
			Mode:          0100644,
			Size:          16,
			ChunkSize:     64 * 1024,
			ContentSha256: legacyHexBytes,
			Nlink:         1,
		}); err != nil {
			vol.mu.Unlock()
			t.Fatalf("Insert Inode: %v", err)
		}
		if _, err := vol.commitTxLocked(ctx, tx); err != nil {
			vol.mu.Unlock()
			t.Fatalf("commitTxLocked: %v", err)
		}
		vol.mu.Unlock()

		if _, _, _, err := vol.ReadFile(ctx, ino, 0, 16); err == nil || !strings.Contains(err.Error(), "invalid sha256 length") {
			t.Fatalf("ReadFile error = %v, want invalid sha256 length", err)
		}
		if _, err := vol.GetManifest(ctx, ino); err == nil || !strings.Contains(err.Error(), "invalid sha256 length") {
			t.Fatalf("GetManifest error = %v, want invalid sha256 length", err)
		}
		if _, _, _, err := vol.WriteFile(ctx, ino, 4, []byte("xy")); err == nil || !strings.Contains(err.Error(), "invalid sha256 length") {
			t.Fatalf("WriteFile error = %v, want invalid sha256 length", err)
		}
	})

	t.Run("MultiChunkMalformedLaterChunkDoesNotPolluteCache", func(t *testing.T) {
		const chunkSize = 64 * 1024
		validChunk0Digest := sha256.Sum256([]byte("chunk-0-valid"))

		vol.mu.Lock()
		tx := vol.beginTxLocked("seed-multi-chunk-malformed")
		ino := vol.allocInode(tx)
		if _, err := tx.Insert(ctx, &pb.Inode{
			Ino:       proto.Uint64(ino),
			Mode:      0100644,
			Size:      chunkSize + 4096,
			ChunkSize: chunkSize,
			Nlink:     1,
		}); err != nil {
			vol.mu.Unlock()
			t.Fatalf("Insert Inode: %v", err)
		}
		if _, err := tx.Insert(ctx, &pb.FileChunk{
			Ino:    proto.Uint64(ino),
			Index:  proto.Uint32(0),
			Sha256: validChunk0Digest[:],
		}); err != nil {
			vol.mu.Unlock()
			t.Fatalf("Insert FileChunk 0: %v", err)
		}
		if _, err := tx.Insert(ctx, &pb.FileChunk{
			Ino:    proto.Uint64(ino),
			Index:  proto.Uint32(1),
			Sha256: legacyHexBytes,
		}); err != nil {
			vol.mu.Unlock()
			t.Fatalf("Insert FileChunk 1: %v", err)
		}
		if _, err := vol.commitTxLocked(ctx, tx); err != nil {
			vol.mu.Unlock()
			t.Fatalf("commitTxLocked: %v", err)
		}
		vol.mu.Unlock()

		// Repeated ReadFile and GetManifest calls must all fail (no partial chunk 0 caching).
		for attempt := 1; attempt <= 2; attempt++ {
			if _, _, _, err := vol.ReadFile(ctx, ino, chunkSize, 16); err == nil || !strings.Contains(err.Error(), "invalid sha256 length") {
				t.Fatalf("ReadFile attempt %d error = %v, want invalid sha256 length", attempt, err)
			}
			if _, err := vol.GetManifest(ctx, ino); err == nil || !strings.Contains(err.Error(), "invalid sha256 length") {
				t.Fatalf("GetManifest attempt %d error = %v, want invalid sha256 length", attempt, err)
			}
		}
	})
}
