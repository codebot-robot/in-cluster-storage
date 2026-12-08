// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package controller

import (
	"bytes"
	"testing"

	pb "github.com/gke-labs/in-cluster-storage/pkg/api/objectfs/v1alpha1"
	"github.com/gke-labs/in-cluster-storage/pkg/objectstore/inmemorystorage"
	"github.com/gke-labs/in-cluster-storage/pkg/sds"
	"google.golang.org/protobuf/proto"
)

func TestWriteFile_InlineFileExtendedByTruncate(t *testing.T) {
	ctx := t.Context()
	const chunkSize = lockTestChunkSize

	backend := inmemorystorage.New()
	vol := MustNewVolume(t, "inline-extended-by-truncate", backend, NewEventBroadcaster(),
		WithChunkSize(chunkSize),
		WithLocalStorageDir(t.TempDir()),
	)
	if err := vol.LoadFromBackend(ctx); err != nil {
		t.Fatalf("LoadFromBackend failed: %v", err)
	}
	t.Cleanup(func() { _ = vol.Close() })

	attr, err := vol.CreateFile(ctx, &pb.CreateFileRequest{
		ParentInode: 1,
		Name:        "inline.bin",
		Mode:        0644,
	})
	if err != nil {
		t.Fatalf("CreateFile failed: %v", err)
	}
	inodeID := attr.GetInode().GetIno()

	initialData := bytes.Repeat([]byte("A"), 100)
	if _, _, _, err := vol.WriteFile(ctx, inodeID, 0, initialData, pb.WriteMode_WRITE_MODE_UNSPECIFIED); err != nil {
		t.Fatalf("initial WriteFile failed: %v", err)
	}
	if err := vol.Fsync(ctx, inodeID); err != nil {
		t.Fatalf("initial Fsync failed: %v", err)
	}

	targetSize := int64(2 * chunkSize)
	if _, err := vol.TruncateFile(ctx, inodeID, targetSize); err != nil {
		t.Fatalf("TruncateFile failed: %v", err)
	}

	// Confirm the precondition: extending an inline file via TruncateFile
	// raises Inode.Size above maxInlineLen while keeping the inline row at chunk 0.
	vol.mu.RLock()
	chunk0Before, foundBefore, err := vol.getFileChunkLocked(ctx, nil, inodeID, 0)
	vol.mu.RUnlock()
	if err != nil {
		t.Fatalf("getFileChunkLocked(0) before write failed: %v", err)
	}
	if !foundBefore || len(chunk0Before.GetInlineData()) != len(initialData) {
		t.Fatalf("expected inline row of %d bytes after truncate, got found=%v inlineLen=%d",
			len(initialData), foundBefore, len(chunk0Before.GetInlineData()))
	}

	patchOffset := int64(chunkSize) + 500
	patch := []byte("UPDATED")
	if _, _, _, err := vol.WriteFile(ctx, inodeID, patchOffset, patch, pb.WriteMode_WRITE_MODE_UNSPECIFIED); err != nil {
		t.Fatalf("WriteFile past chunk 0 failed: %v", err)
	}
	if err := vol.Fsync(ctx, inodeID); err != nil {
		t.Fatalf("Fsync after write failed: %v", err)
	}

	data, totalSize, _, err := vol.ReadFile(ctx, inodeID, 0, targetSize)
	if err != nil {
		t.Fatalf("ReadFile failed: %v", err)
	}
	if totalSize != targetSize {
		t.Fatalf("totalSize = %d, want %d", totalSize, targetSize)
	}

	want := make([]byte, targetSize)
	copy(want[:len(initialData)], initialData)
	copy(want[patchOffset:patchOffset+int64(len(patch))], patch)
	if !bytes.Equal(data, want) {
		t.Fatalf("file content mismatch: chunk0[:100]=%q, patch=%q",
			string(data[:100]), string(data[patchOffset:patchOffset+int64(len(patch))]))
	}

	// Inspect committed FileChunk rows: the sync must have replaced the inline
	// row at index 0 with a chunk row, never leaving both inline and chunk rows.
	prefixBytes, err := sds.EncodeKeyPrefix(&pb.FileChunk{Ino: proto.Uint64(inodeID)}, 1)
	if err != nil {
		t.Fatalf("EncodeKeyPrefix failed: %v", err)
	}
	vol.mu.RLock()
	chunkMsgs, err := vol.scanSQLiteRowsLocked(ctx, nil, "objectfs.v1alpha1.FileChunk", prefixBytes)
	vol.mu.RUnlock()
	if err != nil {
		t.Fatalf("scanSQLiteRowsLocked failed: %v", err)
	}

	inlineRows := 0
	shaChunkIndices := make(map[uint32]string)
	for _, msg := range chunkMsgs {
		row := msg.(*pb.FileChunk)
		if len(row.GetInlineData()) > 0 {
			inlineRows++
		}
		if row.GetSha256() != "" {
			shaChunkIndices[row.GetIndex()] = row.GetSha256()
		}
	}
	if inlineRows > 0 {
		t.Fatalf("found %d inline FileChunk row(s) alongside %d sha chunk row(s) after sync",
			inlineRows, len(shaChunkIndices))
	}
	if len(shaChunkIndices) != 2 || shaChunkIndices[0] == "" || shaChunkIndices[1] == "" {
		t.Fatalf("expected sha chunk rows for indices 0 and 1, got %v", shaChunkIndices)
	}
}
