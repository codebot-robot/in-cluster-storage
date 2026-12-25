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

package fuse

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	pb "github.com/gke-labs/in-cluster-storage/pkg/api/objectfs/v1alpha1"
	"google.golang.org/grpc"
)

type mockBlobControllerClient struct {
	pb.ObjectFSControllerClient
	mu       sync.Mutex
	blobs    map[[32]byte][]byte
	getCalls atomic.Int64
	packTime atomic.Int64
	volumeID string
	manifest *pb.GetManifestResponse
}

type mockBlobStream struct {
	grpc.ClientStream
	data   []byte
	offset int
}

func (s *mockBlobStream) Recv() (*pb.GetBlobResponse, error) {
	if s.offset >= len(s.data) {
		return nil, io.EOF
	}
	end := s.offset + 1024
	if end > len(s.data) {
		end = len(s.data)
	}
	chunk := s.data[s.offset:end]
	s.offset = end
	return &pb.GetBlobResponse{Data: chunk}, nil
}

func (m *mockBlobControllerClient) GetBlob(ctx context.Context, in *pb.GetBlobRequest, opts ...grpc.CallOption) (grpc.ServerStreamingClient[pb.GetBlobResponse], error) {
	m.getCalls.Add(1)
	m.packTime.Store(in.GetPackTimeUnixNano())
	m.mu.Lock()
	defer m.mu.Unlock()
	m.volumeID = in.GetVolumeId()
	if len(in.GetSha256()) != sha256.Size {
		return nil, fmt.Errorf("invalid sha256 length: %d", len(in.GetSha256()))
	}
	var digest [32]byte
	copy(digest[:], in.GetSha256())
	data, ok := m.blobs[digest]
	if !ok {
		return nil, fmt.Errorf("blob not found: %x", digest)
	}
	return &mockBlobStream{data: data}, nil
}

func (m *mockBlobControllerClient) GetManifest(ctx context.Context, in *pb.GetManifestRequest, opts ...grpc.CallOption) (*pb.GetManifestResponse, error) {
	return m.manifest, nil
}

func (m *mockBlobControllerClient) ListBlobs(ctx context.Context, in *pb.ListBlobsRequest, opts ...grpc.CallOption) (*pb.ListBlobsResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var shas [][]byte
	for digest := range m.blobs {
		d := digest
		shas = append(shas, d[:])
	}
	return &pb.ListBlobsResponse{Sha256: shas, EndOfData: true}, nil
}

func TestDiskBlobCachePutAndRead(t *testing.T) {
	ctx := t.Context()
	tempDir, err := os.MkdirTemp("", "disk-cache-put-read-*")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(tempDir)

	cache, err := NewDiskBlobCache(ctx, tempDir, 10*1024*1024)
	if err != nil {
		t.Fatalf("NewDiskBlobCache failed: %v", err)
	}
	defer cache.Close()

	data := []byte("hello world, persistent disk blob cache!")
	sha := sha256.Sum256(data)

	if cache.HasBlob(sha) {
		t.Fatalf("expected HasBlob to return false before put")
	}

	if err := cache.PutBlob(ctx, sha, data); err != nil {
		t.Fatalf("PutBlob failed: %v", err)
	}

	if !cache.HasBlob(sha) {
		t.Fatalf("expected HasBlob to return true after put")
	}

	readBytes, err := cache.ReadBlob(ctx, sha)
	if err != nil {
		t.Fatalf("ReadBlob failed: %v", err)
	}
	if !bytes.Equal(readBytes, data) {
		t.Fatalf("ReadBlob returned unexpected data: %q != %q", readBytes, data)
	}
}

func TestDiskBlobCacheVerifyIntegrity(t *testing.T) {
	ctx := t.Context()
	tempDir, err := os.MkdirTemp("", "disk-cache-verify-*")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(tempDir)

	cache, err := NewDiskBlobCache(ctx, tempDir, 10*1024*1024)
	if err != nil {
		t.Fatal(err)
	}
	defer cache.Close()

	data := []byte("legitimate data")
	wrongSha := sha256.Sum256([]byte("different data"))

	err = cache.PutBlob(ctx, wrongSha, data)
	if err == nil {
		t.Fatalf("expected PutBlob to fail on sha mismatch")
	}

	// Verify no stray files left in tmp or blobs
	blobs, _ := os.ReadDir(filepath.Join(tempDir, "blobs"))
	if len(blobs) != 0 {
		t.Fatalf("expected 0 blobs on mismatch, got %d", len(blobs))
	}
	tmps, _ := os.ReadDir(filepath.Join(tempDir, "tmp"))
	if len(tmps) != 0 {
		t.Fatalf("expected 0 tmp files on mismatch, got %d", len(tmps))
	}
}

func TestDiskBlobCachePersistenceAcrossRestart(t *testing.T) {
	ctx := t.Context()
	tempDir, err := os.MkdirTemp("", "disk-cache-restart-*")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(tempDir)

	data1 := []byte("chunk 1 data")
	sha1 := sha256.Sum256(data1)
	data2 := []byte("chunk 2 data")
	sha2 := sha256.Sum256(data2)

	// Session 1: create cache, store blobs, close
	cache1, err := NewDiskBlobCache(ctx, tempDir, 10*1024*1024)
	if err != nil {
		t.Fatal(err)
	}
	if err := cache1.PutBlob(ctx, sha1, data1); err != nil {
		t.Fatal(err)
	}
	if err := cache1.PutBlob(ctx, sha2, data2); err != nil {
		t.Fatal(err)
	}
	if err := cache1.Close(); err != nil {
		t.Fatal(err)
	}

	// Session 2: reopen same directory, verify blobs and SQLite state
	cache2, err := NewDiskBlobCache(ctx, tempDir, 10*1024*1024)
	if err != nil {
		t.Fatalf("reopening cache failed: %v", err)
	}
	defer cache2.Close()

	if !cache2.HasBlob(sha1) || !cache2.HasBlob(sha2) {
		t.Fatalf("expected reopened cache to have both blobs")
	}

	r1, err := cache2.ReadBlob(ctx, sha1)
	if err != nil || !bytes.Equal(r1, data1) {
		t.Fatalf("failed reading blob 1 after restart: %v", err)
	}
	r2, err := cache2.ReadBlob(ctx, sha2)
	if err != nil || !bytes.Equal(r2, data2) {
		t.Fatalf("failed reading blob 2 after restart: %v", err)
	}

	if cache2.CurrentBytes() != int64(len(data1)+len(data2)) {
		t.Fatalf("unexpected cached bytes after restart: got %d, want %d", cache2.CurrentBytes(), len(data1)+len(data2))
	}
}

func TestDiskBlobCacheLRUEviction(t *testing.T) {
	ctx := t.Context()
	tempDir, err := os.MkdirTemp("", "disk-cache-evict-*")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(tempDir)

	// 300 byte max capacity
	cache, err := NewDiskBlobCache(ctx, tempDir, 300)
	if err != nil {
		t.Fatal(err)
	}
	defer cache.Close()

	// Add blob 1 (100 bytes)
	data1 := bytes.Repeat([]byte("1"), 100)
	sha1 := sha256.Sum256(data1)
	if err := cache.PutBlob(ctx, sha1, data1); err != nil {
		t.Fatal(err)
	}
	time.Sleep(10 * time.Millisecond)

	// Add blob 2 (100 bytes)
	data2 := bytes.Repeat([]byte("2"), 100)
	sha2 := sha256.Sum256(data2)
	if err := cache.PutBlob(ctx, sha2, data2); err != nil {
		t.Fatal(err)
	}
	time.Sleep(10 * time.Millisecond)

	// Add blob 3 (100 bytes) -> total 300 bytes, at capacity
	data3 := bytes.Repeat([]byte("3"), 100)
	sha3 := sha256.Sum256(data3)
	if err := cache.PutBlob(ctx, sha3, data3); err != nil {
		t.Fatal(err)
	}
	time.Sleep(10 * time.Millisecond)

	// Access blob 1 so it becomes more recently accessed than blob 2
	if _, err := cache.ReadBlob(ctx, sha1); err != nil {
		t.Fatal(err)
	}
	time.Sleep(20 * time.Millisecond)

	// Add blob 4 (100 bytes) -> triggers eviction
	data4 := bytes.Repeat([]byte("4"), 100)
	sha4 := sha256.Sum256(data4)
	if err := cache.PutBlob(ctx, sha4, data4); err != nil {
		t.Fatal(err)
	}

	// Because blob 2 was accessed least recently, blob 2 must be evicted first
	if cache.HasBlob(sha2) {
		t.Fatalf("expected least recently used blob 2 to be evicted")
	}
	// Blob 1 was recently accessed, should still be present
	if !cache.HasBlob(sha1) {
		t.Fatalf("expected recently read blob 1 to remain in cache")
	}
	// Blob 4 must be present
	if !cache.HasBlob(sha4) {
		t.Fatalf("expected new blob 4 to be in cache")
	}
}

func TestDiskBlobCacheFetchAndSingleflight(t *testing.T) {
	ctx := t.Context()
	tempDir, err := os.MkdirTemp("", "disk-cache-fetch-*")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(tempDir)

	data := bytes.Repeat([]byte("A"), 65536)
	sha := sha256.Sum256(data)

	mockClient := &mockBlobControllerClient{
		blobs: map[[32]byte][]byte{
			sha: data,
		},
	}

	cache, err := NewDiskBlobCache(ctx, tempDir, 10*1024*1024)
	if err != nil {
		t.Fatal(err)
	}
	defer cache.Close()

	// Launch 10 concurrent fetches for the same blob
	const wantVolumeID = "vol-fetch-test"
	const wantPackTime int64 = 1765728000987654321
	var wg sync.WaitGroup
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			fetched, err := cache.FetchBlob(ctx, mockClient, wantVolumeID, sha, wantPackTime)
			if err != nil {
				t.Errorf("FetchBlob failed: %v", err)
			}
			if !bytes.Equal(fetched, data) {
				t.Errorf("fetched data does not match")
			}
		}()
	}
	wg.Wait()

	// Because of singleflight, GetBlob RPC should only have been called once!
	if calls := mockClient.getCalls.Load(); calls != 1 {
		t.Fatalf("expected exactly 1 GetBlob RPC call across concurrent fetches, got %d", calls)
	}
	if got := mockClient.packTime.Load(); got != wantPackTime {
		t.Fatalf("GetBlob PackTimeUnixNano = %d, want %d", got, wantPackTime)
	}
	mockClient.mu.Lock()
	gotVolumeID := mockClient.volumeID
	mockClient.mu.Unlock()
	if gotVolumeID != wantVolumeID {
		t.Fatalf("GetBlob VolumeId = %q, want %q", gotVolumeID, wantVolumeID)
	}

	// Verify on-disk presence and that the cache stays keyed by SHA-256 alone.
	if !cache.HasBlob(sha) {
		t.Fatalf("expected blob to be cached on disk")
	}
	cached, err := cache.FetchBlob(ctx, mockClient, "other-volume", sha, 0)
	if err != nil || !bytes.Equal(cached, data) {
		t.Fatalf("cached FetchBlob under another volume failed: err=%v, matched=%v", err, bytes.Equal(cached, data))
	}
	if calls := mockClient.getCalls.Load(); calls != 1 {
		t.Fatalf("expected cache hit for same sha under another volume, got %d GetBlob calls", calls)
	}
}

func TestGetOrLoadManifest_RejectsMismatchedPackTimes(t *testing.T) {
	shaA := sha256.Sum256([]byte("a"))
	shaB := sha256.Sum256([]byte("b"))
	client := &mockBlobControllerClient{manifest: &pb.GetManifestResponse{Inode: 1, ChunkSha256: [][]byte{shaA[:], shaB[:]}, ChunkPackTimeUnixNano: []int64{1}}}
	fs := &ObjectFS{client: client, manifests: make(map[uint64]*fileManifest)}
	if _, err := fs.getOrLoadManifest(t.Context(), 1); err == nil {
		t.Fatal("expected error for mismatched chunk_pack_time_unix_nano length, got nil")
	}
}

func TestGetOrLoadManifest_RejectsInvalidChunkSHALength(t *testing.T) {
	client := &mockBlobControllerClient{manifest: &pb.GetManifestResponse{Inode: 1, ChunkSha256: [][]byte{[]byte("too-short")}}}
	fs := &ObjectFS{client: client, manifests: make(map[uint64]*fileManifest)}
	if _, err := fs.getOrLoadManifest(t.Context(), 1); err == nil {
		t.Fatal("expected error for invalid chunk_sha256 length, got nil")
	}
}

type failCloseWriter struct {
	io.WriteCloser
	closeErr error
}

func (w *failCloseWriter) Close() error {
	_ = w.WriteCloser.Close()
	return w.closeErr
}

func TestDiskBlobCacheFetchCloseError(t *testing.T) {
	ctx := t.Context()
	tempDir, err := os.MkdirTemp("", "disk-cache-close-err-*")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(tempDir)

	data := []byte("test blob data for close error")
	sha := sha256.Sum256(data)

	mockClient := &mockBlobControllerClient{
		blobs: map[[32]byte][]byte{
			sha: data,
		},
	}

	cache, err := NewDiskBlobCache(ctx, tempDir, 10*1024*1024)
	if err != nil {
		t.Fatal(err)
	}
	defer cache.Close()

	injectedErr := errors.New("simulated flush/close error on writer")
	cache.wrapWriter = func(wc io.WriteCloser) io.WriteCloser {
		return &failCloseWriter{WriteCloser: wc, closeErr: injectedErr}
	}

	_, err = cache.FetchBlob(ctx, mockClient, "", sha, 0)
	if err == nil {
		t.Fatal("expected FetchBlob to return error on failing Close(), got nil")
	}
	if !errors.Is(err, injectedErr) {
		t.Fatalf("expected error to wrap injectedErr, got: %v", err)
	}

	// Verify no partial files remain in tmp or blobs
	if cache.HasBlob(sha) {
		t.Fatalf("expected HasBlob to return false after failed fetch")
	}
	blobs, err := os.ReadDir(filepath.Join(tempDir, "blobs"))
	if err != nil {
		t.Fatal(err)
	}
	if len(blobs) != 0 {
		t.Fatalf("expected 0 blobs on close failure, got %d", len(blobs))
	}
	tmps, err := os.ReadDir(filepath.Join(tempDir, "tmp"))
	if err != nil {
		t.Fatal(err)
	}
	if len(tmps) != 0 {
		t.Fatalf("expected 0 tmp files on close failure, got %d", len(tmps))
	}

	// Verify subsequent fetch without failing Close succeeds and retries
	cache.wrapWriter = nil
	fetched, err := cache.FetchBlob(ctx, mockClient, "", sha, 0)
	if err != nil {
		t.Fatalf("expected subsequent FetchBlob to succeed, got: %v", err)
	}
	if !bytes.Equal(fetched, data) {
		t.Fatalf("subsequent FetchBlob returned unexpected data")
	}
}

func TestDiskBlobCachePutBlobAsync(t *testing.T) {
	ctx := t.Context()
	openCache := func(dir string, maxItems int, maxBytes int64) *DiskBlobCache {
		t.Helper()
		cache, err := NewDiskBlobCache(ctx, dir, 10*1024*1024)
		if err != nil {
			t.Fatalf("NewDiskBlobCache: %v", err)
		}
		cache.asyncMaxItems, cache.asyncMaxBytes = maxItems, maxBytes
		return cache
	}

	// Drain on Close + copy isolation under -race + drop after Close.
	cacheDir := t.TempDir()
	cache := openCache(cacheDir, defaultAsyncPutMaxItems, defaultAsyncPutMaxBytes)
	original := []byte("async-disk-cache-original-payload")
	mutable := append([]byte(nil), original...)
	if !cache.PutBlobAsync(ctx, mutable) {
		t.Fatalf("expected PutBlobAsync to enqueue payload")
	}
	clear(mutable)
	if err := cache.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if cache.PutBlobAsync(ctx, []byte("after-close")) {
		t.Fatalf("expected PutBlobAsync after Close to drop")
	}
	reopened := openCache(cacheDir, defaultAsyncPutMaxItems, defaultAsyncPutMaxBytes)
	defer func() {
		if err := reopened.Close(); err != nil {
			t.Errorf("reopened.Close: %v", err)
		}
	}()
	if got, err := reopened.ReadBlob(ctx, sha256.Sum256(original)); err != nil || !bytes.Equal(got, original) {
		t.Fatalf("ReadBlob after async drain = (%q, %v), want (%q, nil)", got, err, original)
	}

	// Item cap and byte cap drop cleanly without blocking while worker is stalled on cache.mu.
	bounded := openCache(t.TempDir(), 2, 100)
	if bounded.PutBlobAsync(ctx, bytes.Repeat([]byte("A"), 120)) {
		t.Fatalf("expected oversized item to drop")
	}
	bounded.mu.Lock()
	dropped := 0
	for i := range 4 {
		if !bounded.PutBlobAsync(ctx, bytes.Repeat([]byte{byte('a' + i)}, 40)) {
			dropped++
		}
	}
	bounded.mu.Unlock()
	if dropped == 0 {
		t.Fatalf("expected drop when exceeding async queue bounds")
	}
	if err := bounded.Close(); err != nil {
		t.Fatalf("bounded.Close: %v", err)
	}

	// Concurrent PutBlobAsync racing with Close must not panic or race.
	raceCache := openCache(t.TempDir(), defaultAsyncPutMaxItems, defaultAsyncPutMaxBytes)
	var wg sync.WaitGroup
	for worker := range 4 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := range 32 {
				raceCache.PutBlobAsync(ctx, []byte(fmt.Sprintf("worker-%d-item-%d", id, i)))
			}
		}(worker)
	}
	if err := raceCache.Close(); err != nil {
		t.Fatalf("raceCache.Close: %v", err)
	}
	wg.Wait()
}

func TestDiskBlobCacheDuplicatePutDoesNotDoubleCountBytes(t *testing.T) {
	ctx := t.Context()
	cache, err := NewDiskBlobCache(ctx, t.TempDir(), 10*1024*1024)
	if err != nil {
		t.Fatalf("NewDiskBlobCache: %v", err)
	}
	data := bytes.Repeat([]byte("D"), 8*1024)
	digest := sha256.Sum256(data)
	cache.RecordKnownBlobs(ctx, [][32]byte{digest})

	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 8 {
				if err := cache.PutBlob(ctx, digest, data); err != nil {
					t.Errorf("PutBlob: %v", err)
				}
				cache.PutBlobAsync(ctx, data)
			}
		}()
	}
	wg.Wait()
	if err := cache.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if got := cache.CurrentBytes(); got != int64(len(data)) {
		t.Fatalf("CurrentBytes after duplicate/racing puts = %d, want %d", got, len(data))
	}
}

func TestDiskBlobCacheCoalescedAccessUpdates(t *testing.T) {
	ctx, dir := t.Context(), t.TempDir()
	readLastAccess := func(cache *DiskBlobCache, digest [32]byte) int64 {
		t.Helper()
		cache.mu.Lock()
		defer cache.mu.Unlock()
		var lastAccess int64
		if err := cache.db.QueryRow("SELECT last_access FROM blobs WHERE sha256 = ?", hex.EncodeToString(digest[:])).Scan(&lastAccess); err != nil {
			t.Fatalf("query last_access: %v", err)
		}
		return lastAccess
	}

	// Non-blocking ReadBlob while cache.mu is held, bounded pending map, and batched flush on Close.
	cache, err := NewDiskBlobCache(ctx, dir, 10*1024*1024)
	if err != nil {
		t.Fatalf("NewDiskBlobCache: %v", err)
	}
	cache.accessFlushInterval, cache.accessMaxPending = time.Hour, 2

	var digests [3][32]byte
	for i := range digests {
		data := []byte(fmt.Sprintf("coalesced-access-blob-%d", i))
		digests[i] = sha256.Sum256(data)
		if err := cache.PutBlob(ctx, digests[i], data); err != nil {
			t.Fatalf("PutBlob %d: %v", i, err)
		}
	}
	beforeAccess := readLastAccess(cache, digests[0])
	time.Sleep(10 * time.Millisecond)

	cache.mu.Lock()
	var readErr error
	for _, digest := range [][32]byte{digests[0], digests[0], digests[1], digests[2]} {
		if _, err := cache.ReadBlob(ctx, digest); err != nil {
			readErr = err
			break
		}
	}
	cache.accessMu.Lock()
	pendingCount := len(cache.pendingAccess)
	cache.accessMu.Unlock()
	cache.mu.Unlock()
	if readErr != nil {
		t.Fatalf("ReadBlob: %v", readErr)
	}
	if pendingCount != 2 {
		t.Fatalf("pendingAccess count = %d, want 2", pendingCount)
	}
	if err := cache.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Verify persisted updates, periodic flush without Close, and race-free concurrent ReadBlob/Close.
	reopened, err := NewDiskBlobCache(ctx, dir, 10*1024*1024)
	if err != nil {
		t.Fatalf("reopen NewDiskBlobCache: %v", err)
	}
	t.Cleanup(func() {
		if err := reopened.Close(); err != nil {
			t.Errorf("reopened.Close: %v", err)
		}
	})
	afterClose := readLastAccess(reopened, digests[0])
	if afterClose <= beforeAccess || readLastAccess(reopened, digests[1]) <= beforeAccess {
		t.Fatalf("expected batched last_access updates > %d after Close", beforeAccess)
	}

	reopened.accessFlushInterval = 20 * time.Millisecond
	time.Sleep(10 * time.Millisecond)
	if _, err := reopened.ReadBlob(ctx, digests[0]); err != nil {
		t.Fatalf("reopened.ReadBlob: %v", err)
	}
	for deadline := time.Now().Add(2 * time.Second); readLastAccess(reopened, digests[0]) <= afterClose; time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for periodic last_access flush")
		}
	}
	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 32 {
				if _, err := reopened.ReadBlob(ctx, digests[0]); err != nil {
					t.Errorf("ReadBlob: %v", err)
				}
			}
		}()
	}
	if err := reopened.Close(); err != nil {
		t.Fatalf("reopened.Close: %v", err)
	}
	wg.Wait()
}
