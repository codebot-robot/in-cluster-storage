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
	"slices"
	"strings"
	"testing"
	"time"

	pb "github.com/gke-labs/in-cluster-storage/pkg/api/objectfs/v1alpha1"
	"github.com/gke-labs/in-cluster-storage/pkg/crypto/aead"
	"github.com/gke-labs/in-cluster-storage/pkg/objectfs/blob"
	walclient "github.com/gke-labs/in-cluster-storage/pkg/wal/client"
	"github.com/gke-labs/in-cluster-storage/pkg/wal/streamserver/streamservertest"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func listAllBackendKeys(t *testing.T, backend *MemoryBackend) []string {
	t.Helper()
	var keys []string
	for entry, err := range backend.ListObjects(t.Context(), "", "") {
		if err != nil {
			t.Fatalf("ListObjects: %v", err)
		}
		keys = append(keys, entry.Key)
	}
	slices.Sort(keys)
	return keys
}

func TestVerifyVolume_LiveSnapshotsMissingAndCorrupt(t *testing.T) {
	ctx := t.Context()
	backend := NewMemoryBackend()
	bufferTest, _ := streamservertest.Start(ctx, t, streamservertest.WithBackend(backend))
	server := NewTestServer(t, backend,
		WithServerWAL(t.TempDir(), bufferTest.Target, walclient.Witness),
		WithServerWALClient(bufferTest.Client),
		WithServerWALDialOptions(bufferTest.DialOpts...),
	)

	// Missing volume returns NotFound and does not auto-create it.
	if _, err := server.VerifyVolume(ctx, &pb.VerifyVolumeRequest{VolumeId: "does-not-exist"}); status.Code(err) != codes.NotFound {
		t.Fatalf("VerifyVolume(unknown) code = %v, want NotFound (err=%v)", status.Code(err), err)
	}
	listResponse, err := server.ListVolumes(ctx, &pb.ListVolumesRequest{})
	if err != nil {
		t.Fatalf("ListVolumes: %v", err)
	}
	if len(listResponse.GetVolumes()) != 0 {
		t.Fatalf("VerifyVolume auto-created volume: %v", listResponse.GetVolumes())
	}

	const volumeID = "verify-vol"
	// Create a file that will exist only in a named snapshot after unlink.
	snapshotOnlyData := bytes.Repeat([]byte("S"), 70*1024)
	snapshotOnlyFile, err := server.CreateFile(ctx, &pb.CreateFileRequest{
		VolumeId:       volumeID,
		ParentInode:    1,
		Name:           "snap-only.bin",
		Mode:           0644,
		InitialContent: snapshotOnlyData,
		NoHandle:       true,
	})
	if err != nil {
		t.Fatalf("CreateFile(snap-only): %v", err)
	}
	snapshotOnlyPacks := listVolumePackKeys(t, backend, volumeID)
	if len(snapshotOnlyPacks) != 1 {
		t.Fatalf("expected 1 pack for snap-only.bin, got %v", snapshotOnlyPacks)
	}
	snapshotOnlyPackKey := snapshotOnlyPacks[0]

	if _, err := server.CreateSnapshot(ctx, &pb.CreateSnapshotRequest{
		VolumeId: volumeID,
		Name:     "snap-1",
	}); err != nil {
		t.Fatalf("CreateSnapshot: %v", err)
	}
	if _, err := server.Unlink(ctx, &pb.UnlinkRequest{
		VolumeId:    volumeID,
		ParentInode: 1,
		Name:        "snap-only.bin",
	}); err != nil {
		t.Fatalf("Unlink(snap-only): %v", err)
	}

	// Create a live multi-chunk file (2 chunks: 64 KiB + 10 KiB).
	liveData := append(bytes.Repeat([]byte("A"), 64*1024), bytes.Repeat([]byte("B"), 10*1024)...)
	liveFile, err := server.CreateFile(ctx, &pb.CreateFileRequest{
		VolumeId:       volumeID,
		ParentInode:    1,
		Name:           "live.bin",
		Mode:           0644,
		InitialContent: liveData,
		NoHandle:       true,
	})
	if err != nil {
		t.Fatalf("CreateFile(live): %v", err)
	}
	livePacks := listVolumePackKeys(t, backend, volumeID)
	var livePackKey string
	for _, key := range livePacks {
		if key != snapshotOnlyPackKey {
			livePackKey = key
			break
		}
	}
	if livePackKey == "" {
		t.Fatalf("expected distinct live pack key, got %v", livePacks)
	}

	// Verify live volume (read-only: backend keys must remain unchanged).
	keysBefore := listAllBackendKeys(t, backend)
	liveResult, err := server.VerifyVolume(ctx, &pb.VerifyVolumeRequest{VolumeId: volumeID})
	if err != nil {
		t.Fatalf("VerifyVolume(live): %v", err)
	}
	if liveResult.GetFilesChecked() != 1 || liveResult.GetChunksChecked() != 2 || liveResult.GetBytesVerified() != int64(len(liveData)) || liveResult.GetSnapshotsChecked() != 0 || len(liveResult.GetIssues()) != 0 {
		t.Fatalf("unexpected live verify response: %+v", liveResult)
	}
	keysAfter := listAllBackendKeys(t, backend)
	if !slices.Equal(keysBefore, keysAfter) {
		t.Fatalf("VerifyVolume mutated object storage: before=%v after=%v", keysBefore, keysAfter)
	}

	// Verify including named snapshots passes when all packs exist.
	withSnapshotsResult, err := server.VerifyVolume(ctx, &pb.VerifyVolumeRequest{
		VolumeId:         volumeID,
		IncludeSnapshots: true,
	})
	if err != nil {
		t.Fatalf("VerifyVolume(with snapshots): %v", err)
	}
	if withSnapshotsResult.GetSnapshotsChecked() != 1 || len(withSnapshotsResult.GetIssues()) != 0 {
		t.Fatalf("unexpected with-snapshots verify response: %+v", withSnapshotsResult)
	}

	// Delete the snapshot-only pack: live verify still passes, snapshot verify reports missing chunks.
	if err := backend.DeleteObject(ctx, "", snapshotOnlyPackKey); err != nil {
		t.Fatalf("DeleteObject(%s): %v", snapshotOnlyPackKey, err)
	}
	liveAfterDelete, err := server.VerifyVolume(ctx, &pb.VerifyVolumeRequest{VolumeId: volumeID})
	if err != nil {
		t.Fatalf("VerifyVolume(live after snapshot pack delete): %v", err)
	}
	if len(liveAfterDelete.GetIssues()) != 0 {
		t.Fatalf("expected 0 live issues after deleting snapshot-only pack, got %+v", liveAfterDelete.GetIssues())
	}

	snapAfterDelete, err := server.VerifyVolume(ctx, &pb.VerifyVolumeRequest{
		VolumeId:         volumeID,
		IncludeSnapshots: true,
	})
	if err != nil {
		t.Fatalf("VerifyVolume(snapshots after delete): %v", err)
	}
	if len(snapAfterDelete.GetIssues()) != 2 {
		t.Fatalf("expected 2 missing snapshot chunk issues, got %d: %+v", len(snapAfterDelete.GetIssues()), snapAfterDelete.GetIssues())
	}
	firstChunkSHA := sha256.Sum256(snapshotOnlyData[:64*1024])
	if issue := snapAfterDelete.GetIssues()[0]; issue.GetSnapshot() != "snap-1" || issue.GetInode() != snapshotOnlyFile.GetAttr().GetInode().GetIno() || issue.GetOffset() != 0 || !bytes.Equal(issue.GetSha256(), firstChunkSHA[:]) {
		t.Fatalf("unexpected snapshot issue[0]: %+v", issue)
	}

	// Corrupt a payload byte inside the live pack in object storage (last byte of payload).
	var packBytes bytes.Buffer
	if _, err := backend.GetObject(ctx, "", livePackKey, 0, 0, &packBytes); err != nil {
		t.Fatalf("GetObject(%s): %v", livePackKey, err)
	}
	corrupted := append([]byte(nil), packBytes.Bytes()...)
	corrupted[len(corrupted)-1] ^= 0xff
	if _, err := backend.PutObject(ctx, "", livePackKey, blob.NewByteStreamFromBytes(corrupted)); err != nil {
		t.Fatalf("PutObject(corrupted %s): %v", livePackKey, err)
	}

	corruptResult, err := server.VerifyVolume(ctx, &pb.VerifyVolumeRequest{VolumeId: volumeID})
	if err != nil {
		t.Fatalf("VerifyVolume(corrupt live pack): %v", err)
	}
	if len(corruptResult.GetIssues()) == 0 {
		t.Fatalf("expected corruption issue after flipping payload byte in %s", livePackKey)
	}
	foundLiveCorrupt := false
	for _, issue := range corruptResult.GetIssues() {
		if issue.GetInode() == liveFile.GetAttr().GetInode().GetIno() && issue.GetPackKey() == livePackKey && len(issue.GetSha256()) == sha256.Size {
			foundLiveCorrupt = true
		}
	}
	if !foundLiveCorrupt {
		t.Fatalf("expected corrupt issue referencing inode %d and pack %s, got %+v", liveFile.GetAttr().GetInode().GetIno(), livePackKey, corruptResult.GetIssues())
	}
}

func TestVerifyVolume_Encrypted(t *testing.T) {
	ctx := t.Context()
	backend := NewMemoryBackend()
	bufferTest, _ := streamservertest.Start(ctx, t, streamservertest.WithBackend(backend))
	clock := streamservertest.NewFakeClock(time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC))

	provider, err := aead.NewFileKeyProvider("kek-v1", map[string][aead.KeySize]byte{
		"kek-v1": makeTestEncryptionKEK(0x42),
	})
	if err != nil {
		t.Fatalf("NewFileKeyProvider: %v", err)
	}

	server := NewTestServer(t, backend,
		WithServerWAL(t.TempDir(), bufferTest.Target, walclient.Witness),
		WithServerWALClient(bufferTest.Client),
		WithServerWALDialOptions(bufferTest.DialOpts...),
		WithServerClock(clock),
		WithServerKeyProvider(provider),
	)

	const volumeID = "verify-encrypted-vol"
	payload := append(bytes.Repeat([]byte("E"), 64*1024), bytes.Repeat([]byte("F"), 16*1024)...)
	created, err := server.CreateFile(ctx, &pb.CreateFileRequest{
		VolumeId:       volumeID,
		ParentInode:    1,
		Name:           "secret.bin",
		Mode:           0644,
		InitialContent: payload,
	})
	if err != nil {
		t.Fatalf("CreateFile: %v", err)
	}
	if _, err := server.CreateSnapshot(ctx, &pb.CreateSnapshotRequest{
		VolumeId: volumeID,
		Name:     "enc-snap",
	}); err != nil {
		t.Fatalf("CreateSnapshot: %v", err)
	}

	cleanResult, err := server.VerifyVolume(ctx, &pb.VerifyVolumeRequest{
		VolumeId:         volumeID,
		IncludeSnapshots: true,
	})
	if err != nil {
		t.Fatalf("VerifyVolume(encrypted clean): %v", err)
	}
	if len(cleanResult.GetIssues()) != 0 || cleanResult.GetBytesVerified() != int64(len(payload)) || cleanResult.GetSnapshotsChecked() != 1 {
		t.Fatalf("unexpected clean encrypted verify result: %+v", cleanResult)
	}

	// Tamper with ciphertext of the encrypted pack; AEAD verification must fail cleanly.
	packs := listVolumePackKeys(t, backend, volumeID)
	if len(packs) != 1 {
		t.Fatalf("expected 1 encrypted pack, got %v", packs)
	}
	packKey := packs[0]
	var raw bytes.Buffer
	if _, err := backend.GetObject(ctx, "", packKey, 0, 0, &raw); err != nil {
		t.Fatalf("GetObject(%s): %v", packKey, err)
	}
	tampered := append([]byte(nil), raw.Bytes()...)
	tampered[len(tampered)-1] ^= 0x01
	if _, err := backend.PutObject(ctx, "", packKey, blob.NewByteStreamFromBytes(tampered)); err != nil {
		t.Fatalf("PutObject(tampered %s): %v", packKey, err)
	}

	tamperedResult, err := server.VerifyVolume(ctx, &pb.VerifyVolumeRequest{VolumeId: volumeID})
	if err != nil {
		t.Fatalf("VerifyVolume(encrypted tampered): %v", err)
	}
	if len(tamperedResult.GetIssues()) == 0 {
		t.Fatalf("expected decryption/authentication issue for tampered encrypted pack %s", packKey)
	}
	foundDecryptFailure := false
	for _, issue := range tamperedResult.GetIssues() {
		if issue.GetInode() == created.GetAttr().GetInode().GetIno() && issue.GetPackKey() == packKey && strings.Contains(issue.GetReason(), "decrypt") ||
			issue.GetPackKey() == packKey && strings.Contains(issue.GetReason(), "auth") {
			foundDecryptFailure = true
		}
	}
	if !foundDecryptFailure {
		t.Fatalf("expected issue citing pack %s and decrypt/auth failure, got %+v", packKey, tamperedResult.GetIssues())
	}
}

func listVolumePackKeys(t *testing.T, backend *MemoryBackend, volumeID string) []string {
	t.Helper()
	var keys []string
	for entry, err := range backend.ListObjects(t.Context(), "", "packs/"+volumeID+"/") {
		if err != nil {
			t.Fatalf("ListObjects(packs/%s/): %v", volumeID, err)
		}
		if strings.HasSuffix(entry.Key, ".pack") {
			keys = append(keys, entry.Key)
		}
	}
	slices.Sort(keys)
	return keys
}
