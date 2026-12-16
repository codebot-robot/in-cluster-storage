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

package blob

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"iter"
	"os"
	"path"
	"path/filepath"
	"sync/atomic"
	"testing"
)

type countingBackend struct {
	ObjectStorageBackend
	listCalls atomic.Int64
	getCalls  atomic.Int64
}

func (b *countingBackend) ListObjects(ctx context.Context, volumeID, prefix string) iter.Seq2[ObjectEntry, error] {
	b.listCalls.Add(1)
	return b.ObjectStorageBackend.ListObjects(ctx, volumeID, prefix)
}

func (b *countingBackend) GetObject(ctx context.Context, volumeID, key string, offset, length int64, writer io.Writer) (ObjectVersion, error) {
	b.getCalls.Add(1)
	return b.ObjectStorageBackend.GetObject(ctx, volumeID, key, offset, length, writer)
}

func refreshWithCounts(t *testing.T, backend *countingBackend, cacheDirectory string, wantLists, wantGets int64) *Store {
	t.Helper()
	backend.listCalls.Store(0)
	backend.getCalls.Store(0)
	store := NewStore(backend, 0)
	store.SetPackTableCacheDirectory(cacheDirectory)
	if err := store.RefreshIndexes(t.Context()); err != nil {
		t.Fatalf("RefreshIndexes failed: %v", err)
	}
	if gotLists, gotGets := backend.listCalls.Load(), backend.getCalls.Load(); gotLists != wantLists || gotGets != wantGets {
		t.Fatalf("refresh counts: got list=%d get=%d, want list=%d get=%d", gotLists, gotGets, wantLists, wantGets)
	}
	return store
}

func putTestPack(t *testing.T, backend ObjectStorageBackend, payload []byte) (packKey, cacheKey, blobSHA string) {
	t.Helper()
	blobSHA = fmt.Sprintf("%x", sha256.Sum256(payload))
	store := NewStore(backend, 0)
	if err := store.PutBlobs(t.Context(), "test-volume", store.Now(), map[string]ByteStream{
		blobSHA: NewByteStreamFromBytes(payload),
	}); err != nil {
		t.Fatalf("PutBlobs failed: %v", err)
	}
	for key := range store.packIndexes {
		packKey = key
	}
	if packKey == "" {
		t.Fatalf("expected pack key to be indexed")
	}
	return packKey, path.Base(packKey), blobSHA
}

func assertBlobContent(t *testing.T, store *Store, blobSHA string, expected []byte) {
	t.Helper()
	stream, err := store.GetBlob(t.Context(), blobSHA)
	if err != nil {
		t.Fatalf("GetBlob(%s) failed: %v", blobSHA, err)
	}
	actual, readErr := io.ReadAll(stream)
	closeErr := stream.Close()
	if readErr != nil || closeErr != nil {
		t.Fatalf("reading blob %s failed: read=%v close=%v", blobSHA, readErr, closeErr)
	}
	if !bytes.Equal(actual, expected) {
		t.Fatalf("blob %s content mismatch: got %q, want %q", blobSHA, actual, expected)
	}
}

func TestPackTableCache_WarmRefreshZeroTableReads(t *testing.T) {
	backend := &countingBackend{ObjectStorageBackend: newTestMemoryBackend()}
	cacheDirectory := t.TempDir()
	payload := []byte("cached-pack-blob-content")
	_, cacheKey, blobSHA := putTestPack(t, backend, payload)

	// Cold store populates the cache; entry is named after the pack object base name.
	refreshWithCounts(t, backend, cacheDirectory, 2, 1)
	if _, err := os.Stat(filepath.Join(cacheDirectory, cacheKey)); err != nil {
		t.Fatalf("expected cache entry %s: %v", cacheKey, err)
	}

	// Second store on the same directory refreshes with two listings (blobs/ and packs/) and zero table reads.
	warmStore := refreshWithCounts(t, backend, cacheDirectory, 2, 0)
	assertBlobContent(t, warmStore, blobSHA, payload)
}

func TestPackTableCache_CorruptEntryRefetchedAndRepaired(t *testing.T) {
	backend := &countingBackend{ObjectStorageBackend: newTestMemoryBackend()}
	cacheDirectory := t.TempDir()
	payload := []byte("corrupt-recovery-blob")
	_, cacheKey, blobSHA := putTestPack(t, backend, payload)
	entryPath := filepath.Join(cacheDirectory, cacheKey)

	refreshWithCounts(t, backend, cacheDirectory, 2, 1)

	// Flip a byte inside the first entry's DataOffset so DecodePackTable would
	// still accept the table and only the CRC-32 checksum catches the corruption.
	raw, err := os.ReadFile(entryPath)
	if err != nil {
		t.Fatalf("ReadFile(%s) failed: %v", entryPath, err)
	}
	raw[PackV2HeaderSize+32] ^= 0xff
	if err := os.WriteFile(entryPath, raw, 0644); err != nil {
		t.Fatalf("WriteFile(%s) failed: %v", entryPath, err)
	}

	repairedStore := refreshWithCounts(t, backend, cacheDirectory, 2, 1)
	assertBlobContent(t, repairedStore, blobSHA, payload)

	// Next store reads the repaired entry with zero table reads.
	refreshWithCounts(t, backend, cacheDirectory, 2, 0)
}

func TestPackTableCache_DeletedPackRemoved(t *testing.T) {
	backend := &countingBackend{ObjectStorageBackend: newTestMemoryBackend()}
	cacheDirectory := t.TempDir()
	_, cacheKey1, _ := putTestPack(t, backend, []byte("pack-one-data"))
	packKey2, cacheKey2, _ := putTestPack(t, backend, []byte("pack-two-data"))

	refreshWithCounts(t, backend, cacheDirectory, 2, 2)

	if err := backend.DeleteObject(t.Context(), "", packKey2); err != nil {
		t.Fatalf("DeleteObject(%s) failed: %v", packKey2, err)
	}

	refreshWithCounts(t, backend, cacheDirectory, 2, 0)
	if _, err := os.Stat(filepath.Join(cacheDirectory, cacheKey1)); err != nil {
		t.Fatalf("expected live cache entry to remain: %v", err)
	}
	if _, err := os.Stat(filepath.Join(cacheDirectory, cacheKey2)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected deleted pack cache entry to be removed, got err=%v", err)
	}
}
