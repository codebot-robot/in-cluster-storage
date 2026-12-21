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

func TestCreateVolumeFromSnapshot_IndependentPackPrefix(t *testing.T) {
	ctx := t.Context()
	backend := NewMemoryBackend()
	server1 := NewTestServer(t, backend, WithServerMetadataDir(t.TempDir()))

	const (
		volumeA = "volume-a-independent"
		volumeB = "volume-b-independent"
	)

	inlinePayload := []byte("inline file payload")
	singleChunkPayload := makeIncompressiblePayload(16*1024, 101)
	multiChunkPayload := makeIncompressiblePayload(192*1024, 202)
	repeatedChunk := makeIncompressiblePayload(64*1024, 303)
	duplicateChunksPayload := append(append([]byte(nil), repeatedChunk...), repeatedChunk...)
	legacyPayload := makeIncompressiblePayload(12*1024, 404)

	files := []struct {
		path    string
		payload []byte
	}{
		{path: "/inline.txt", payload: inlinePayload},
		{path: "/single-chunk.bin", payload: singleChunkPayload},
		{path: "/multi-chunk.bin", payload: multiChunkPayload},
		{path: "/duplicate-chunks.bin", payload: duplicateChunksPayload},
	}

	for _, file := range files {
		response, err := testCreateFile(ctx, server1, volumeA, file.path, 0644, file.payload, 0, 0)
		if err != nil || response.GetError() != 0 {
			t.Fatalf("testCreateFile(%s) on volume A failed: err=%v code=%d", file.path, err, response.GetError())
		}
	}

	// Seed a legacy single-blob inode (no FileChunk rows, only Inode.ContentSha256)
	// backed by a pack under packs/<volumeA>/ to verify legacy references are also copied.
	volumeAInstance, err := server1.GetVolume(volumeA)
	if err != nil {
		t.Fatalf("GetVolume(%s) failed: %v", volumeA, err)
	}
	legacyDigest := sha256.Sum256(legacyPayload)
	if err := server1.blobStore.PutBlobs(ctx, volumeA, server1.blobStore.Now(), map[[32]byte]blob.ByteStream{
		legacyDigest: blob.NewByteStreamFromBytes(legacyPayload),
	}); err != nil {
		t.Fatalf("PutBlobs for legacy inode failed: %v", err)
	}
	func() {
		volumeAInstance.mu.Lock()
		defer volumeAInstance.mu.Unlock()
		transaction := volumeAInstance.beginTxLocked("seed-legacy-inode")
		if _, _, err := volumeAInstance.getDirEntrySQLiteLocked(ctx, transaction, 1, "legacy.bin"); err != nil {
			t.Fatalf("getDirEntrySQLiteLocked for legacy.bin failed: %v", err)
		}
		legacyInodeID := volumeAInstance.allocInode(transaction)
		if _, err := transaction.Insert(ctx, &pb.Inode{
			Ino:           proto.Uint64(legacyInodeID),
			Mode:          0644 | syscall.S_IFREG,
			Size:          int64(len(legacyPayload)),
			ChunkSize:     64 * 1024,
			ContentSha256: legacyDigest[:],
			Nlink:         1,
		}); err != nil {
			t.Fatalf("insert legacy inode failed: %v", err)
		}
		if _, err := transaction.Insert(ctx, &pb.DirEntry{
			ParentIno: proto.Uint64(1),
			Name:      proto.String("legacy.bin"),
			Ino:       legacyInodeID,
		}); err != nil {
			t.Fatalf("insert legacy dirent failed: %v", err)
		}
		if _, err := volumeAInstance.commitTxLocked(ctx, transaction); err != nil {
			t.Fatalf("commit legacy inode failed: %v", err)
		}
	}()

	files = append(files, struct {
		path    string
		payload []byte
	}{path: "/legacy.bin", payload: legacyPayload})

	snapshotResponse, err := server1.CreateSnapshot(ctx, &pb.CreateSnapshotRequest{VolumeId: volumeA})
	if err != nil {
		t.Fatalf("CreateSnapshot on volume A failed: %v", err)
	}
	snapshotName := snapshotResponse.GetSnapshotName()

	if count := countVolumePacksInBackend(t, ctx, backend, volumeA); count == 0 {
		t.Fatalf("expected source volume %s to have packs in backend before clone", volumeA)
	}
	if count := countVolumePacksInBackend(t, ctx, backend, volumeB); count != 0 {
		t.Fatalf("expected cloned volume %s to have 0 packs before clone, got %d", volumeB, count)
	}

	if err := server1.CreateVolumeFromSnapshot(ctx, volumeB, volumeA, snapshotName); err != nil {
		t.Fatalf("CreateVolumeFromSnapshot failed: %v", err)
	}

	if count := countVolumePacksInBackend(t, ctx, backend, volumeB); count == 0 {
		t.Fatalf("expected cloned volume %s to have packs under its own prefix after clone", volumeB)
	}

	// Delete every pack under packs/<volumeA>/ from the object store backend.
	var deletedKeys []string
	for entry, err := range backend.ListObjects(ctx, "", "packs/"+volumeA+"/") {
		if err != nil {
			t.Fatalf("ListObjects(packs/%s/) failed: %v", volumeA, err)
		}
		deletedKeys = append(deletedKeys, entry.Key)
	}
	if len(deletedKeys) == 0 {
		t.Fatalf("expected at least one pack under packs/%s/ to delete", volumeA)
	}
	for _, key := range deletedKeys {
		if err := backend.DeleteObject(ctx, "", key); err != nil {
			t.Fatalf("DeleteObject(%s) failed: %v", key, err)
		}
	}
	if count := countVolumePacksInBackend(t, ctx, backend, volumeA); count != 0 {
		t.Fatalf("packs/%s/ count after delete = %d, want 0", volumeA, count)
	}

	verifyCloneReadable := func(server *Server, stage string) {
		t.Helper()
		for _, file := range files {
			readResponse, err := testReadFile(ctx, server, volumeB, file.path, 0, int64(len(file.payload))+1024)
			if err != nil || readResponse.GetError() != 0 {
				t.Fatalf("%s: ReadFile(%s, %s) failed: err=%v code=%d", stage, volumeB, file.path, err, readResponse.GetError())
			}
			if !bytes.Equal(readResponse.GetData(), file.payload) {
				t.Fatalf("%s: ReadFile(%s, %s) mismatch: got %d bytes, want %d bytes", stage, volumeB, file.path, len(readResponse.GetData()), len(file.payload))
			}

			if len(file.payload) <= 4096 {
				continue
			}
			attrResponse, err := testGetAttr(ctx, server, volumeB, file.path)
			if err != nil || attrResponse.GetError() != 0 {
				t.Fatalf("%s: GetAttr(%s, %s) failed: err=%v code=%d", stage, volumeB, file.path, err, attrResponse.GetError())
			}
			manifest, err := server.GetManifest(ctx, &pb.GetManifestRequest{
				VolumeId: volumeB,
				Inode:    attrResponse.GetAttr().GetInode().GetIno(),
			})
			if err != nil {
				t.Fatalf("%s: GetManifest(%s, %s) failed: %v", stage, volumeB, file.path, err)
			}
			if len(manifest.GetChunkSha256()) == 0 {
				t.Fatalf("%s: GetManifest(%s, %s) returned no chunks", stage, volumeB, file.path)
			}
			for i, chunkSHA := range manifest.GetChunkSha256() {
				packTime := manifest.GetChunkPackTimeUnixNano()[i]
				if packTime <= 0 {
					t.Fatalf("%s: GetManifest(%s, %s) chunk %d missing pack time", stage, volumeB, file.path, i)
				}
				stream := &testGetBlobServer{ctx: ctx}
				if err := server.GetBlob(&pb.GetBlobRequest{
					VolumeId:         volumeB,
					Sha256:           chunkSHA,
					PackTimeUnixNano: packTime,
				}, stream); err != nil {
					t.Fatalf("%s: GetBlob(%s, %s, chunk %d) failed: %v", stage, volumeB, file.path, i, err)
				}
			}
		}
	}

	verifyCloneReadable(server1, "before-restart")

	if err := server1.Close(); err != nil {
		t.Fatalf("server1.Close failed: %v", err)
	}

	// Start a fresh controller with an empty local metadata directory so every
	// metadata row and blob must be read from object storage under volume B.
	server2 := NewTestServer(t, backend, WithServerMetadataDir(t.TempDir()))
	verifyCloneReadable(server2, "after-restart")
}
