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
	"iter"
	"slices"
	"syscall"
	"testing"
	"time"

	pb "github.com/gke-labs/in-cluster-storage/pkg/api/objectfs/v1alpha1"
	walpb "github.com/gke-labs/in-cluster-storage/pkg/api/wal/v1alpha1"
	"github.com/gke-labs/in-cluster-storage/pkg/crypto/aead"
	"github.com/gke-labs/in-cluster-storage/pkg/grpcutil"
	"github.com/gke-labs/in-cluster-storage/pkg/objectfs/blob"
	"github.com/gke-labs/in-cluster-storage/pkg/scoped"
	walclient "github.com/gke-labs/in-cluster-storage/pkg/wal/client"
	"github.com/gke-labs/in-cluster-storage/pkg/wal/streamserver/streamservertest"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

type stubBlobRowScanner struct{ rows map[string][]proto.Message }

func (s stubBlobRowScanner) Scan(_ context.Context, typeName string, _ []byte) iter.Seq2[proto.Message, error] {
	return func(yield func(proto.Message, error) bool) {
		for _, message := range s.rows[typeName] {
			if !yield(message, nil) {
				return
			}
		}
	}
}

func TestVerifyVolume_LiveSnapshotsCorruptionAndReadOnly(t *testing.T) {
	watcher := watchSpans(t)
	ctx := t.Context()
	backend := NewMemoryBackend()
	server := NewTestServer(t, backend, WithServerCompactInterval(0))

	if _, err := server.VerifyVolume(ctx, &pb.VerifyVolumeRequest{VolumeId: "bad/id"}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("invalid volume ID err = %v, want InvalidArgument", err)
	}
	if _, err := server.VerifyVolume(ctx, &pb.VerifyVolumeRequest{VolumeId: "missing-vol"}); status.Code(err) != codes.NotFound {
		t.Fatalf("missing volume err = %v, want NotFound", err)
	}
	if volumes, err := server.ListVolumes(ctx, &pb.ListVolumesRequest{}); err != nil || len(volumes.GetVolumes()) != 0 {
		t.Fatalf("VerifyVolume created missing volume: %v (err=%v)", volumes.GetVolumes(), err)
	}

	const volumeID = "vol-verify"
	volume, err := server.getOrCreateVolume(ctx, volumeID)
	if err != nil {
		t.Fatalf("getOrCreateVolume: %v", err)
	}
	if response, err := testCreateFile(ctx, server, volumeID, "/inline.txt", 0644, []byte("inline"), 0, 0); err != nil || response.GetError() != 0 {
		t.Fatalf("CreateFile inline: err=%v errno=%d", err, response.GetError())
	}
	liveData := append(bytes.Repeat([]byte("A"), 64*1024), bytes.Repeat([]byte("B"), 64*1024)...)
	liveInode := writeAndSyncFileForGCTest(t, ctx, server, volume, volumeID, "/live.bin", liveData)
	livePacks := listVolumePackKeysForTest(t, ctx, backend, volumeID)

	snapshotInode := writeAndSyncFileForGCTest(t, ctx, server, volume, volumeID, "/snap.bin", bytes.Repeat([]byte("S"), 64*1024))
	if _, err := server.CreateSnapshot(ctx, &pb.CreateSnapshotRequest{VolumeId: volumeID, Name: "snap-1"}); err != nil {
		t.Fatalf("CreateSnapshot: %v", err)
	}
	if response, err := testUnlink(ctx, server, volumeID, "/snap.bin"); err != nil || response.GetError() != 0 {
		t.Fatalf("Unlink: err=%v errno=%d", err, response.GetError())
	}

	allPacks := listVolumePackKeysForTest(t, ctx, backend, volumeID)
	var snapshotPackKey string
	for _, key := range allPacks {
		if !slices.Contains(livePacks, key) {
			snapshotPackKey = key
		}
	}

	liveResponse, err := server.VerifyVolume(ctx, &pb.VerifyVolumeRequest{VolumeId: volumeID})
	if err != nil || !liveResponse.GetHealthy() || liveResponse.GetFilesChecked() != 2 || liveResponse.GetChunksChecked() != 2 || liveResponse.GetBlobsVerified() != 2 || liveResponse.GetBytesVerified() != int64(len(liveData)) {
		t.Fatalf("live verify = (%+v, %v)", liveResponse, err)
	}
	verifySpans := watcher.spansNamed(spanVerifyVolume)
	if len(verifySpans) == 0 {
		t.Fatalf("expected %s span", spanVerifyVolume)
	}
	if volumeAttribute, ok := findSpanAttribute(verifySpans[len(verifySpans)-1].Attributes(), scoped.VolumeIDKey); !ok || volumeAttribute.AsString() != volumeID {
		t.Fatalf("span volume attribute = (%v, %v), want %q", volumeAttribute, ok, volumeID)
	}
	if !slices.Equal(listVolumePackKeysForTest(t, ctx, backend, volumeID), allPacks) {
		t.Fatalf("VerifyVolume mutated volume packs")
	}

	if _, err := server.VerifyVolume(ctx, &pb.VerifyVolumeRequest{VolumeId: volumeID, SnapshotNames: []string{"missing"}}); status.Code(err) != codes.NotFound {
		t.Fatalf("missing snapshot err = %v, want NotFound", err)
	}
	if response, err := server.VerifyVolume(ctx, &pb.VerifyVolumeRequest{VolumeId: volumeID, IncludeSnapshots: true}); err != nil || !response.GetHealthy() || response.GetSnapshotsChecked() != 1 || response.GetBlobsVerified() != 3 {
		t.Fatalf("snapshot verify = (%+v, %v)", response, err)
	}

	// Corrupt snapshot pack: live stays healthy, named snapshot reports CORRUPT_BLOB with context.
	var packData bytes.Buffer
	if _, err := backend.GetObject(ctx, "", snapshotPackKey, 0, 0, &packData); err != nil {
		t.Fatalf("GetObject: %v", err)
	}
	corrupted := packData.Bytes()
	corrupted[len(corrupted)-1] ^= 0xff
	if _, err := backend.PutObject(ctx, "", snapshotPackKey, blob.NewByteStreamFromBytes(corrupted)); err != nil {
		t.Fatalf("PutObject corrupt pack: %v", err)
	}
	if response, err := server.VerifyVolume(ctx, &pb.VerifyVolumeRequest{VolumeId: volumeID}); err != nil || !response.GetHealthy() {
		t.Fatalf("live verify after snapshot pack corruption = (%+v, %v)", response, err)
	}
	corruptResponse, err := server.VerifyVolume(ctx, &pb.VerifyVolumeRequest{VolumeId: volumeID, SnapshotNames: []string{"snap-1"}})
	if err != nil || corruptResponse.GetHealthy() || len(corruptResponse.GetIssues()) != 1 {
		t.Fatalf("corrupt snapshot verify = (%+v, %v)", corruptResponse, err)
	}
	if issue := corruptResponse.GetIssues()[0]; issue.GetKind() != pb.VerifyVolumeIssue_CORRUPT_BLOB || issue.GetSnapshot() != "snap-1" || issue.GetInode() != snapshotInode || issue.GetObjectKey() != snapshotPackKey {
		t.Fatalf("unexpected corrupt issue: %+v", issue)
	}

	// Missing snapshot object deduplicates across include_snapshots and repeated snapshot_names.
	snapshotPointer, err := volume.lookupSnapshotPointer(ctx, "snap-1")
	if err != nil {
		t.Fatalf("lookupSnapshotPointer: %v", err)
	}
	if err := backend.DeleteObject(ctx, "", snapshotPointer.GetLocation()); err != nil {
		t.Fatalf("DeleteObject snapshot: %v", err)
	}
	missingSnapResponse, err := server.VerifyVolume(ctx, &pb.VerifyVolumeRequest{
		VolumeId: volumeID, IncludeSnapshots: true, SnapshotNames: []string{"snap-1", "snap-1"},
	})
	if err != nil || missingSnapResponse.GetHealthy() || missingSnapResponse.GetSnapshotsChecked() != 1 || len(missingSnapResponse.GetIssues()) != 1 {
		t.Fatalf("missing snapshot object verify = (%+v, %v)", missingSnapResponse, err)
	}
	if issue := missingSnapResponse.GetIssues()[0]; issue.GetKind() != pb.VerifyVolumeIssue_SNAPSHOT_ERROR || issue.GetSnapshot() != "snap-1" || issue.GetObjectKey() != snapshotPointer.GetLocation() {
		t.Fatalf("unexpected missing snapshot issue: %+v", issue)
	}

	// Delete live pack: live verify reports MISSING_BLOB for both chunks with inode and offsets.
	if err := backend.DeleteObject(ctx, "", livePacks[0]); err != nil {
		t.Fatalf("DeleteObject: %v", err)
	}
	missingResponse, err := server.VerifyVolume(ctx, &pb.VerifyVolumeRequest{VolumeId: volumeID})
	if err != nil || missingResponse.GetHealthy() || len(missingResponse.GetIssues()) != 2 {
		t.Fatalf("missing pack verify = (%+v, %v)", missingResponse, err)
	}
	offsets := []int64{missingResponse.GetIssues()[0].GetOffset(), missingResponse.GetIssues()[1].GetOffset()}
	slices.Sort(offsets)
	if missingResponse.GetIssues()[0].GetKind() != pb.VerifyVolumeIssue_MISSING_BLOB || missingResponse.GetIssues()[0].GetInode() != liveInode || !slices.Equal(offsets, []int64{0, 64 * 1024}) {
		t.Fatalf("unexpected missing issues: %+v", missingResponse.GetIssues())
	}
}

func TestVerifyVolume_EncryptedRotatedDEKAfterRestoreAndReload(t *testing.T) {
	ctx := t.Context()
	backend := NewMemoryBackend()
	bufferTest, _ := streamservertest.Start(ctx, t, streamservertest.WithBackend(backend))
	clock := streamservertest.NewFakeClock(time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC))
	provider, err := aead.NewFileKeyProvider("kek-v1", map[string][aead.KeySize]byte{"kek-v1": makeTestEncryptionKEK(0x42)})
	if err != nil {
		t.Fatalf("NewFileKeyProvider: %v", err)
	}
	newServer := func() *Server {
		return NewTestServer(t, backend,
			WithServerWAL(t.TempDir(), bufferTest.Target, walclient.Witness),
			WithServerWALClient(bufferTest.Client),
			WithServerWALDialOptions(bufferTest.DialOpts...),
			WithServerMetadataDir(t.TempDir()),
			WithServerClock(clock),
			WithServerCompactInterval(0),
			WithServerKeyProvider(provider),
		)
	}

	const volumeID = "vol-verify-enc"
	server1 := newServer()
	volume1, err := server1.getOrCreateVolume(ctx, volumeID)
	if err != nil {
		t.Fatalf("getOrCreateVolume: %v", err)
	}
	writeAndSyncFileForGCTest(t, ctx, server1, volume1, volumeID, "/base.bin", bytes.Repeat([]byte("E"), 64*1024))
	if _, err := server1.CreateSnapshot(ctx, &pb.CreateSnapshotRequest{VolumeId: volumeID, Name: "snap-old"}); err != nil {
		t.Fatalf("CreateSnapshot(snap-old): %v", err)
	}
	clock.Advance(defaultDEKMaxAge + time.Minute)
	writeAndSyncFileForGCTest(t, ctx, server1, volume1, volumeID, "/rotated.bin", bytes.Repeat([]byte("R"), 64*1024))
	if _, err := server1.CreateSnapshot(ctx, &pb.CreateSnapshotRequest{VolumeId: volumeID, Name: "snap-rotated"}); err != nil {
		t.Fatalf("CreateSnapshot(snap-rotated): %v", err)
	}
	if _, err := server1.RestoreSnapshot(ctx, &pb.RestoreSnapshotRequest{VolumeId: volumeID, SnapshotName: "snap-old"}); err != nil {
		t.Fatalf("RestoreSnapshot(snap-old): %v", err)
	}
	if err := server1.Close(); err != nil {
		t.Fatalf("server1.Close: %v", err)
	}
	if _, err := bufferTest.Client.Flush(ctx, &walpb.FlushRequest{}); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	server2 := newServer()
	if response, err := server2.VerifyVolume(ctx, &pb.VerifyVolumeRequest{VolumeId: volumeID}); err != nil || !response.GetHealthy() || response.GetBlobsVerified() != 1 {
		t.Fatalf("live encrypted verify = (%+v, %v)", response, err)
	}
	if response, err := server2.VerifyVolume(ctx, &pb.VerifyVolumeRequest{VolumeId: volumeID, SnapshotNames: []string{"snap-rotated"}}); err != nil || !response.GetHealthy() || response.GetSnapshotsChecked() != 1 || response.GetBlobsVerified() != 2 || response.GetBytesVerified() != 128*1024 {
		t.Fatalf("rotated-DEK snapshot verify = (%+v, %v)", response, err)
	}
}

func TestVerifyVolume_PropagatesTransientObjectStoreUnavailable(t *testing.T) {
	ctx := t.Context()
	backend := &unavailableGetBackend{ObjectStorageBackend: NewMemoryBackend()}
	server := NewTestServer(t, backend, WithServerCompactInterval(0))
	t.Cleanup(func() { backend.unavailable.Store(false) })

	const volumeID = "vol-verify-unavailable"
	volume, err := server.getOrCreateVolume(ctx, volumeID)
	if err != nil {
		t.Fatalf("getOrCreateVolume: %v", err)
	}
	writeAndSyncFileForGCTest(t, ctx, server, volume, volumeID, "/data.bin", bytes.Repeat([]byte("U"), 64*1024))

	backend.unavailable.Store(true)
	_, err = server.VerifyVolume(ctx, &pb.VerifyVolumeRequest{VolumeId: volumeID})
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("VerifyVolume during outage err = %v (code %v), want Unavailable", err, status.Code(err))
	}
	if _, resend := grpcutil.ResendDelay(err); !resend {
		t.Fatalf("expected ResendDelay to report resend on %v", err)
	}
}

func TestVerifyVolume_MalformedDigestsDoNotInflateChunksChecked(t *testing.T) {
	validDigest := sha256.Sum256([]byte("valid-chunk"))
	verifier := &volumeVerifier{
		defaultChunkSize: 64 * 1024,
		digests:          make(map[[32]byte]struct{}),
		references:       make(map[[32]byte][]verifyChunkReference),
	}
	scanner := stubBlobRowScanner{rows: map[string][]proto.Message{
		InodeTypeName: {
			&pb.Inode{Ino: proto.Uint64(10), Mode: syscall.S_IFREG | 0644, Size: 128 * 1024, ChunkSize: 64 * 1024},
			&pb.Inode{Ino: proto.Uint64(11), Mode: syscall.S_IFREG | 0644, Size: 16, ContentSha256: []byte("bad")},
		},
		FileChunkTypeName: {
			&pb.FileChunk{Ino: proto.Uint64(10), Index: proto.Uint32(0), Sha256: validDigest[:]},
			&pb.FileChunk{Ino: proto.Uint64(10), Index: proto.Uint32(1), Sha256: []byte("short")},
			&pb.FileChunk{Ino: proto.Uint64(10), Index: proto.Uint32(2), Sha256: make([]byte, 32)},
			&pb.FileChunk{Ino: proto.Uint64(10), Index: proto.Uint32(3)},
		},
	}}

	if err := verifier.scanMetadata(t.Context(), scanner, nil, ""); err != nil {
		t.Fatalf("scanMetadata: %v", err)
	}
	if verifier.filesChecked != 2 || verifier.chunksChecked != 1 || len(verifier.digests) != 1 || len(verifier.issues) != 3 {
		t.Fatalf("got files=%d chunks=%d digests=%d issues=%d, want 2/1/1/3",
			verifier.filesChecked, verifier.chunksChecked, len(verifier.digests), len(verifier.issues))
	}
	for _, issue := range verifier.issues {
		if issue.GetKind() != pb.VerifyVolumeIssue_INVALID_DIGEST {
			t.Fatalf("expected INVALID_DIGEST issue, got %+v", issue)
		}
	}
}
