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
	"syscall"
	"testing"

	pb "github.com/gke-labs/in-cluster-storage/pkg/api/objectfs/v1alpha1"
	"github.com/gke-labs/in-cluster-storage/pkg/objectfs/blob"
	walclient "github.com/gke-labs/in-cluster-storage/pkg/wal/client"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func TestCreateVolumeFromSnapshot(t *testing.T) {
	ctx := t.Context()
	walDirectory := t.TempDir()
	backend := NewMemoryBackend()
	server1 := NewTestServer(t, backend, WithServerWAL(walDirectory, "", walclient.Local))

	volumeA := "volume-a"
	volumeB := "volume-b"
	volumeC := "volume-c"

	if _, err := testCreateFile(ctx, server1, volumeA, "/common.txt", 0644, []byte("shared data"), 0, 0); err != nil {
		t.Fatalf("testCreateFile on volume A failed: %v", err)
	}

	snapshotResponse, err := server1.CreateSnapshot(ctx, &pb.CreateSnapshotRequest{VolumeId: volumeA})
	if err != nil {
		t.Fatalf("CreateSnapshot on volume A failed: %v", err)
	}
	snapshotName := snapshotResponse.GetSnapshotName()

	if _, err := testCreateFile(ctx, server1, volumeC, "/existing.txt", 0644, []byte("volume c existing data"), 0, 0); err != nil {
		t.Fatalf("testCreateFile on volume C failed: %v", err)
	}

	err = server1.CreateVolumeFromSnapshot(ctx, volumeC, volumeA, snapshotName)
	if status.Code(err) != codes.AlreadyExists {
		t.Fatalf("expected AlreadyExists when creating loaded volume C, got: %v", err)
	}

	if err := server1.CreateVolumeFromSnapshot(ctx, volumeB, volumeA, snapshotName); err != nil {
		t.Fatalf("CreateVolumeFromSnapshot failed: %v", err)
	}

	readCommonFromB, err := testReadFile(ctx, server1, volumeB, "/common.txt", 0, 1024)
	if err != nil {
		t.Fatalf("ReadFile on volume B failed: %v", err)
	}
	if string(readCommonFromB.Data) != "shared data" {
		t.Fatalf("volume B read got %q, want %q", string(readCommonFromB.Data), "shared data")
	}

	volumeBInstance, err := server1.GetVolume(volumeB)
	if err != nil {
		t.Fatalf("GetVolume on volume B failed: %v", err)
	}
	pointers, err := volumeBInstance.ListSnapshots(ctx)
	if err != nil {
		t.Fatalf("ListSnapshots on volume B failed: %v", err)
	}
	if len(pointers) != 1 || pointers[0].GetClonedFrom() != volumeA+"/"+snapshotName || pointers[0].GetRestoredFrom() != "" {
		t.Fatalf("expected cloned_from %q and empty restored_from, got %+v", volumeA+"/"+snapshotName, pointers)
	}

	if _, err := testCreateFile(ctx, server1, volumeB, "/b_only.txt", 0644, []byte("b private data"), 0, 0); err != nil {
		t.Fatalf("testCreateFile on volume B failed: %v", err)
	}
	if _, err := testCreateFile(ctx, server1, volumeA, "/a_only.txt", 0644, []byte("a private data"), 0, 0); err != nil {
		t.Fatalf("testCreateFile on volume A failed: %v", err)
	}

	readBOnlyFromB, err := testReadFile(ctx, server1, volumeB, "/b_only.txt", 0, 1024)
	if err != nil {
		t.Fatalf("ReadFile /b_only.txt on volume B failed: %v", err)
	}
	if string(readBOnlyFromB.Data) != "b private data" {
		t.Fatalf("volume B got %q, want %q", string(readBOnlyFromB.Data), "b private data")
	}

	attributeAInB, err := testGetAttr(ctx, server1, volumeB, "/a_only.txt")
	if err != nil {
		t.Fatalf("GetAttr /a_only.txt on volume B failed: %v", err)
	}
	if attributeAInB.GetError() != int32(syscall.ENOENT) {
		t.Fatalf("volume B unexpectedly saw /a_only.txt; error = %d", attributeAInB.GetError())
	}

	readAOnlyFromA, err := testReadFile(ctx, server1, volumeA, "/a_only.txt", 0, 1024)
	if err != nil {
		t.Fatalf("ReadFile /a_only.txt on volume A failed: %v", err)
	}
	if string(readAOnlyFromA.Data) != "a private data" {
		t.Fatalf("volume A got %q, want %q", string(readAOnlyFromA.Data), "a private data")
	}

	attributeBInA, err := testGetAttr(ctx, server1, volumeA, "/b_only.txt")
	if err != nil {
		t.Fatalf("GetAttr /b_only.txt on volume A failed: %v", err)
	}
	if attributeBInA.GetError() != int32(syscall.ENOENT) {
		t.Fatalf("volume A unexpectedly saw /b_only.txt; error = %d", attributeBInA.GetError())
	}

	if err := server1.FlushAll(ctx); err != nil {
		t.Fatalf("FlushAll server1 failed: %v", err)
	}
	if err := server1.Close(); err != nil {
		t.Fatalf("Close server1 failed: %v", err)
	}

	server2 := NewTestServer(t, backend, WithServerWAL(walDirectory, "", walclient.Local))

	err = server2.CreateVolumeFromSnapshot(ctx, volumeC, volumeA, snapshotName)
	if status.Code(err) != codes.AlreadyExists {
		t.Fatalf("expected AlreadyExists when creating durable volume C, got: %v", err)
	}

	readCommonAfterRestart, err := testReadFile(ctx, server2, volumeB, "/common.txt", 0, 1024)
	if err != nil {
		t.Fatalf("ReadFile /common.txt on recovered volume B failed: %v", err)
	}
	if string(readCommonAfterRestart.Data) != "shared data" {
		t.Fatalf("recovered volume B read /common.txt got %q, want %q", string(readCommonAfterRestart.Data), "shared data")
	}

	readBOnlyAfterRestart, err := testReadFile(ctx, server2, volumeB, "/b_only.txt", 0, 1024)
	if err != nil {
		t.Fatalf("ReadFile /b_only.txt on recovered volume B failed: %v", err)
	}
	if string(readBOnlyAfterRestart.Data) != "b private data" {
		t.Fatalf("recovered volume B read /b_only.txt got %q, want %q", string(readBOnlyAfterRestart.Data), "b private data")
	}

	attributeAInBAfterRestart, err := testGetAttr(ctx, server2, volumeB, "/a_only.txt")
	if err != nil {
		t.Fatalf("GetAttr /a_only.txt on recovered volume B failed: %v", err)
	}
	if attributeAInBAfterRestart.GetError() != int32(syscall.ENOENT) {
		t.Fatalf("recovered volume B unexpectedly saw /a_only.txt; error = %d", attributeAInBAfterRestart.GetError())
	}
}

type snapshotCloneFileFixture struct {
	path    string
	payload []byte
}

func seedLegacyContentSHAInode(t *testing.T, server *Server, volumeID, name string, payload []byte) {
	t.Helper()
	ctx := t.Context()
	volume, err := server.GetVolume(volumeID)
	if err != nil {
		t.Fatalf("GetVolume(%s): %v", volumeID, err)
	}
	digest := sha256.Sum256(payload)
	if err := server.blobStore.PutBlobs(ctx, volumeID, server.blobStore.Now(), map[[32]byte]blob.ByteStream{
		digest: blob.NewByteStreamFromBytes(payload),
	}); err != nil {
		t.Fatalf("PutBlobs: %v", err)
	}

	volume.mu.Lock()
	defer volume.mu.Unlock()
	transaction := volume.beginTxLocked("seed-legacy-inode")
	if _, _, err := volume.getDirEntrySQLiteLocked(ctx, transaction, 1, name); err != nil {
		t.Fatalf("getDirEntrySQLiteLocked(%s): %v", name, err)
	}
	inodeID := volume.allocInode(transaction)
	if _, err := transaction.Insert(ctx, &pb.Inode{
		Ino: proto.Uint64(inodeID), Mode: 0644 | syscall.S_IFREG, Size: int64(len(payload)),
		ChunkSize: 64 * 1024, ContentSha256: digest[:], Nlink: 1,
	}); err != nil {
		t.Fatalf("insert legacy inode: %v", err)
	}
	if _, err := transaction.Insert(ctx, &pb.DirEntry{ParentIno: proto.Uint64(1), Name: proto.String(name), Ino: inodeID}); err != nil {
		t.Fatalf("insert legacy dirent: %v", err)
	}
	if _, err := volume.commitTxLocked(ctx, transaction); err != nil {
		t.Fatalf("commit legacy inode: %v", err)
	}
}

func verifyClonedVolumeReadable(t *testing.T, server *Server, volumeID string, files []snapshotCloneFileFixture, wantFileChunks int64, stage string) {
	t.Helper()
	ctx := t.Context()
	for _, file := range files {
		readResponse, err := testReadFile(ctx, server, volumeID, file.path, 0, int64(len(file.payload))+1024)
		if err != nil || readResponse.GetError() != 0 || !bytes.Equal(readResponse.GetData(), file.payload) {
			t.Fatalf("%s: ReadFile(%s) failed: err=%v code=%d len=%d want=%d", stage, file.path, err, readResponse.GetError(), len(readResponse.GetData()), len(file.payload))
		}
		if len(file.payload) <= 4096 {
			continue
		}
		attributeResponse, err := testGetAttr(ctx, server, volumeID, file.path)
		if err != nil || attributeResponse.GetError() != 0 {
			t.Fatalf("%s: GetAttr(%s): err=%v code=%d", stage, file.path, err, attributeResponse.GetError())
		}
		manifest, err := server.GetManifest(ctx, &pb.GetManifestRequest{VolumeId: volumeID, Inode: attributeResponse.GetAttr().GetInode().GetIno()})
		if err != nil || len(manifest.GetChunkSha256()) == 0 {
			t.Fatalf("%s: GetManifest(%s): err=%v chunks=%d", stage, file.path, err, len(manifest.GetChunkSha256()))
		}
		for i, chunkSHA := range manifest.GetChunkSha256() {
			packTime := manifest.GetChunkPackTimeUnixNano()[i]
			if packTime <= 0 {
				t.Fatalf("%s: GetManifest(%s) chunk %d missing pack time", stage, file.path, i)
			}
			if err := server.GetBlob(&pb.GetBlobRequest{VolumeId: volumeID, Sha256: chunkSHA, PackTimeUnixNano: packTime}, &testGetBlobServer{ctx: ctx}); err != nil {
				t.Fatalf("%s: GetBlob(%s, chunk %d): %v", stage, file.path, i, err)
			}
		}
	}
	volume, err := server.GetVolume(volumeID)
	if err != nil {
		t.Fatalf("%s: GetVolume(%s): %v", stage, volumeID, err)
	}
	if got := volume.Stats().Stats.GetFileChunks(); got != wantFileChunks {
		t.Fatalf("%s: VolumeStats.FileChunks = %d, want %d", stage, got, wantFileChunks)
	}
}

func TestCreateVolumeFromSnapshot_IndependentPackPrefix(t *testing.T) {
	ctx := t.Context()
	backend := NewMemoryBackend()
	server1 := NewTestServer(t, backend, WithServerMetadataDir(t.TempDir()))
	const volumeA, volumeB = "volume-a-independent", "volume-b-independent"

	repeatedChunk := makeIncompressiblePayload(64*1024, 303)
	files := []snapshotCloneFileFixture{
		{path: "/inline.txt", payload: []byte("inline file payload")},
		{path: "/single-chunk.bin", payload: makeIncompressiblePayload(16*1024, 101)},
		{path: "/multi-chunk.bin", payload: makeIncompressiblePayload(192*1024, 202)},
		{path: "/duplicate-chunks.bin", payload: append(append([]byte(nil), repeatedChunk...), repeatedChunk...)},
	}
	for _, file := range files {
		if response, err := testCreateFile(ctx, server1, volumeA, file.path, 0644, file.payload, 0, 0); err != nil || response.GetError() != 0 {
			t.Fatalf("testCreateFile(%s): err=%v code=%d", file.path, err, response.GetError())
		}
	}
	legacyPayload := makeIncompressiblePayload(12*1024, 404)
	seedLegacyContentSHAInode(t, server1, volumeA, "legacy.bin", legacyPayload)
	files = append(files, snapshotCloneFileFixture{path: "/legacy.bin", payload: legacyPayload})

	snapshotResponse, err := server1.CreateSnapshot(ctx, &pb.CreateSnapshotRequest{VolumeId: volumeA})
	if err != nil {
		t.Fatalf("CreateSnapshot(%s): %v", volumeA, err)
	}
	if err := server1.CreateVolumeFromSnapshot(ctx, volumeB, volumeA, snapshotResponse.GetSnapshotName()); err != nil {
		t.Fatalf("CreateVolumeFromSnapshot: %v", err)
	}
	if countVolumePacksInBackend(t, ctx, backend, volumeB) == 0 {
		t.Fatalf("expected cloned volume %s to have packs under its own prefix", volumeB)
	}

	volumeBInstance, err := server1.GetVolume(volumeB)
	if err != nil {
		t.Fatalf("GetVolume(%s): %v", volumeB, err)
	}
	volumeBInstance.stagingMu.Lock()
	pinnedPacks := len(volumeBInstance.packs)
	volumeBInstance.stagingMu.Unlock()
	if pinnedPacks != 0 {
		t.Fatalf("expected cloned volume %s not to pin local staging packs, got %d", volumeB, pinnedPacks)
	}

	var deletedPacks int
	for entry, err := range backend.ListObjects(ctx, "", "packs/"+volumeA+"/") {
		if err != nil {
			t.Fatalf("ListObjects(packs/%s/): %v", volumeA, err)
		}
		if err := backend.DeleteObject(ctx, "", entry.Key); err != nil {
			t.Fatalf("DeleteObject(%s): %v", entry.Key, err)
		}
		deletedPacks++
	}
	if deletedPacks == 0 {
		t.Fatalf("expected packs under packs/%s/ to delete", volumeA)
	}

	// 1 inline + 1 single-chunk + 3 multi-chunk + 2 duplicate-chunks + 1 materialized legacy chunk.
	const wantFileChunks = 8
	verifyClonedVolumeReadable(t, server1, volumeB, files, wantFileChunks, "before-restart")
	if err := server1.Close(); err != nil {
		t.Fatalf("server1.Close: %v", err)
	}
	server2 := NewTestServer(t, backend, WithServerMetadataDir(t.TempDir()))
	verifyClonedVolumeReadable(t, server2, volumeB, files, wantFileChunks, "after-restart")
}
