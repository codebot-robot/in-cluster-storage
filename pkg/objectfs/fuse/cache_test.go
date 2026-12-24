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
	"testing"
	"time"
)

func TestNodeCacheOperations(t *testing.T) {
	cache := NewNodeCache(100) // 100 bytes max

	// Put entry 1 (30 bytes)
	data1 := []byte("123456789012345678901234567890")
	cache.Put(10, data1, time.Now(), "sha1")

	entry1, ok := cache.Get(10)
	if !ok {
		t.Fatalf("Expected inode 10 to be in cache")
	}
	if string(entry1.Data) != string(data1) {
		t.Fatalf("Data mismatch for inode 10: %s", string(entry1.Data))
	}

	// Invalidate entry 1
	cache.Invalidate(10)
	if _, ok := cache.Get(10); ok {
		t.Fatalf("Expected inode 10 to be invalidated")
	}

	// Test eviction when capacity exceeded
	dataA := make([]byte, 60)
	dataB := make([]byte, 60)
	cache.Put(20, dataA, time.Now(), "shaA")
	time.Sleep(10 * time.Millisecond)
	cache.Put(30, dataB, time.Now(), "shaB")

	// Inode 20 should have been evicted because 60 + 60 > 100
	if _, ok := cache.Get(20); ok {
		t.Fatalf("Expected inode 20 to be evicted")
	}
	if _, ok := cache.Get(30); !ok {
		t.Fatalf("Expected inode 30 to remain in cache")
	}

	// Test Clear
	cache.Clear()
	if _, ok := cache.Get(30); ok {
		t.Fatalf("Expected inode 30 to be cleared")
	}
}

func TestNodeCacheWriteAndDirtyTracking(t *testing.T) {
	cache := NewNodeCache(1024)

	// Write locally at offset 0
	cache.WriteAt(100, 0, []byte("hello "), 0, ChunkBase{}, time.Now())
	// Write locally at offset 6
	cache.WriteAt(100, 6, []byte("world!"), 6, ChunkBase{}, time.Now())

	entry, ok := cache.Get(100)
	if !ok {
		t.Fatalf("Expected inode 100 to be in cache")
	}
	if !entry.Dirty() {
		t.Fatalf("Expected entry to be marked dirty")
	}
	if string(entry.Data) != "hello world!" {
		t.Fatalf("Expected 'hello world!', got %q", string(entry.Data))
	}
	if entry.Size != 12 {
		t.Fatalf("Expected size 12, got %d", entry.Size)
	}

	dirtyEntries := cache.GetDirtyEntries()
	if len(dirtyEntries) != 1 || dirtyEntries[0].Inode != 100 {
		t.Fatalf("Expected 1 dirty entry for inode 100, got %v", dirtyEntries)
	}

	// Mark clean
	dirty, gens, _, _, ok := cache.GetDirtyChunks(100)
	if !ok || len(dirty) == 0 {
		t.Fatalf("Expected dirty chunks for inode 100")
	}
	for idx, g := range gens {
		cache.MarkChunkClean(100, idx, g)
	}
	if _, isDirty := cache.GetDirty(100); isDirty {
		t.Fatalf("Expected inode 100 to be clean after MarkChunkClean")
	}
	if len(cache.GetDirtyEntries()) != 0 {
		t.Fatalf("Expected 0 dirty entries after MarkChunkClean")
	}

	// Truncate updates cached data/size without marking the entry dirty.
	cache.Truncate(100, 5, time.Now())
	entryTrunc, ok := cache.Get(100)
	if !ok || entryTrunc.Dirty() || string(entryTrunc.Data) != "hello" || entryTrunc.Size != 5 {
		t.Fatalf("Expected clean truncated entry 'hello' (size 5), got %q (size=%d, dirty=%v)", string(entryTrunc.Data), entryTrunc.Size, entryTrunc.Dirty())
	}
	if _, isDirty := cache.GetDirty(100); isDirty {
		t.Fatalf("Expected inode 100 to remain clean after Truncate")
	}
}

func TestNodeCacheChunkOperations(t *testing.T) {
	cache := NewNodeCache(1024)

	chunkSize := uint32(16)
	totalSize := int64(48)
	c0 := []byte("0123456789abcdef")
	c1 := []byte("ghijklmnopqrstuv")
	c2 := []byte("wxyz0123456789AB")

	cache.PutChunk(200, 0, chunkSize, totalSize, c0, time.Now(), cache.GetGeneration(200))
	cache.PutChunk(200, 1, chunkSize, totalSize, c1, time.Now(), cache.GetGeneration(200))
	cache.PutChunk(200, 2, chunkSize, totalSize, c2, time.Now(), cache.GetGeneration(200))

	// Get individual chunk
	readC1, ok := cache.GetChunk(200, 1)
	if !ok || string(readC1) != string(c1) {
		t.Fatalf("GetChunk 1 failed: ok=%v, data=%q", ok, string(readC1))
	}

	// Get range spanning across chunk 0 and chunk 1 (offset 10, length 10)
	// c0[10:16] = "abcdef" (6 bytes) + c1[0:4] = "ghij" (4 bytes) -> "abcdefghij"
	rangeData, ok := cache.GetRange(200, 10, 10)
	if !ok || string(rangeData) != "abcdefghij" {
		t.Fatalf("GetRange failed: ok=%v, data=%q", ok, string(rangeData))
	}

	// Range with missing chunk should return false (cache miss)
	cache.Invalidate(200)
	cache.PutChunk(200, 0, chunkSize, totalSize, c0, time.Now(), cache.GetGeneration(200))
	// Chunk 1 is missing
	_, ok = cache.GetRange(200, 10, 10)
	if ok {
		t.Fatalf("Expected cache miss for range requiring missing chunk 1")
	}
}

func TestNodeCacheSparseGetRangeAndWriteAt(t *testing.T) {
	cache := NewNodeCache(1024 * 1024)

	// Write at offset 10 with length 5 on an empty file -> creates hole of 10 zeroes
	cache.WriteAt(300, 10, []byte("world"), 0, ChunkBase{}, time.Now())
	data, ok := cache.GetRange(300, 0, 15)
	if !ok {
		t.Fatalf("GetRange failed on sparse write")
	}
	if len(data) != 15 {
		t.Fatalf("Expected length 15, got %d", len(data))
	}
	for i := 0; i < 10; i++ {
		if data[i] != 0 {
			t.Fatalf("Expected zero byte at %d, got %d", i, data[i])
		}
	}
	if string(data[10:]) != "world" {
		t.Fatalf("Expected 'world' at offset 10, got %q", string(data[10:]))
	}
}

func TestNodeCacheFlushRaceWriteGeneration(t *testing.T) {
	c := NewNodeCache(1024 * 1024)
	ino := uint64(10)
	now := time.Now()

	c.WriteAt(ino, 0, []byte("version-1"), 0, ChunkBase{}, now)
	dirty, gens, _, _, ok := c.GetDirtyChunks(ino)
	if !ok || len(dirty) != 1 {
		t.Fatalf("Expected 1 dirty chunk for version-1")
	}

	// Concurrent write arrives while flusher is uploading version-1
	c.WriteAt(ino, 0, []byte("version-2"), 9, ChunkBase{}, now)

	// Flusher finishes uploading version-1 and calls MarkChunkClean with version-1 generation
	for idx := range dirty {
		c.MarkChunkClean(ino, idx, gens[idx])
	}

	// Cached chunk 0 must still be dirty with "version-2" (not lost!)
	dirtyAfter, gensAfter, _, _, isDirty := c.GetDirtyChunks(ino)
	if !isDirty {
		t.Fatalf("Expected entry to remain dirty after concurrent write during flush")
	}
	if len(dirtyAfter) != 1 || string(dirtyAfter[0]) != "version-2" {
		t.Fatalf("Expected dirty chunk 0 to be 'version-2', got %v", dirtyAfter)
	}

	// Subsequent flush of version-2 should successfully clear dirty state
	c.MarkChunkClean(ino, 0, gensAfter[0])
	if _, _, _, _, isDirty := c.GetDirtyChunks(ino); isDirty {
		t.Fatalf("Expected entry to be clean after flushing version-2")
	}
}

func TestNodeCacheStaleReadSizeAfterTruncate(t *testing.T) {
	c := NewNodeCache(1 << 30)
	now := time.Now()
	ino := uint64(20)

	// Op 108: file at size 0x8110df
	cs := int64(DefaultChunkSize)
	c.PutChunk(ino, 0x5a, DefaultChunkSize, 0x8110df, make([]byte, cs), now, c.GetGeneration(ino))

	// Op 111: mapread issues an RPC, capturing generation
	readGen := c.GetGeneration(ino)

	// Op 112: truncate down to 0x71046a
	c.Truncate(ino, 0x71046a, now)

	// Late readahead completes with older generation
	c.PutChunk(ino, 0x81, DefaultChunkSize, 0x8110df, make([]byte, 0x10df), now, readGen)

	// Op 114: in-place write well inside file
	base := ChunkBase{
		Chunks: map[int][]byte{
			0x1e: make([]byte, cs),
			0x1f: make([]byte, cs),
		},
		Generation: c.GetGeneration(ino),
	}
	if _, ok := c.WriteAt(ino, 0x1e7c27, make([]byte, 0xcdf4), 0x71046a, base, now); !ok {
		t.Fatalf("Expected WriteAt to succeed with supplied base chunks")
	}

	entry, ok := c.GetDirty(ino)
	if !ok {
		t.Fatalf("Expected dirty entry after write")
	}
	if entry.Size != 0x71046a {
		t.Fatalf("Size error: got 0x%x, want 0x71046a (stale read resurrected old size)", entry.Size)
	}
}

func TestNodeCacheReadRacingTruncateRPC(t *testing.T) {
	c := NewNodeCache(1 << 30)
	ino := uint64(30)
	now := time.Now()
	cs := int64(DefaultChunkSize)

	// File on remote has 3 chunks (size 3*cs)
	c.PutChunk(ino, 0, DefaultChunkSize, 3*cs, make([]byte, cs), now, c.GetGeneration(ino))

	// Concurrent reader starts ReadFile carrying the pre-truncate generation
	readGen := c.GetGeneration(ino)

	// TruncateFile RPC completes and updates cache (advancing inode generation)
	c.Truncate(ino, cs/2, now)

	// Stale pre-truncate ReadFile answers with size 3*cs and chunk 2
	c.PutChunk(ino, 2, DefaultChunkSize, 3*cs, make([]byte, cs), now, readGen)

	// Subsequent in-place write
	c.WriteAt(ino, 0, []byte("x"), cs/2, ChunkBase{}, now)

	entry, ok := c.GetDirty(ino)
	if !ok {
		t.Fatalf("Expected dirty entry after write")
	}
	if entry.Size != cs/2 {
		t.Fatalf("Size error: got %d, want %d (stale remote size resurrected after truncate)", entry.Size, cs/2)
	}
	if _, ok := c.GetChunk(ino, 2); ok {
		t.Fatalf("Chunk 2 should have been dropped by PutChunk with stale generation")
	}
}

func TestNodeCacheGenerationsSurviveEviction(t *testing.T) {
	c := NewNodeCache(1 << 30)
	ino := uint64(40)
	now := time.Now()
	cs := int64(DefaultChunkSize)

	// Writes advance generation
	c.WriteAt(ino, 0, []byte("initial-data"), 0, ChunkBase{}, now)
	readGen := c.GetGeneration(ino)

	// Truncate updates size and advances generation
	c.Truncate(ino, 3, now)
	// Clear any dirty chunks from initial write so entry is fully clean
	_, gens, _, _, _ := c.GetDirtyChunks(ino)
	for idx, g := range gens {
		c.MarkChunkClean(ino, idx, g)
	}

	// Evict the clean entry
	c.InvalidateIfNotDirty(ino)
	if _, ok := c.Get(ino); ok {
		t.Fatalf("Expected entry to be evicted")
	}

	// Inode is recreated by a new write (advancing cache-wide generation)
	c.WriteAt(ino, 0, []byte("new"), 3, ChunkBase{Generation: c.GetGeneration(ino)}, now)

	// Stale PutChunk from before eviction arrives carrying readGen
	c.PutChunk(ino, 1, DefaultChunkSize, 2*cs, make([]byte, cs), now, readGen)

	entry, ok := c.GetDirty(ino)
	if !ok {
		t.Fatalf("Expected dirty entry")
	}
	if entry.Size != 3 {
		t.Fatalf("Expected entry size 3, got %d (stale completion survived eviction)", entry.Size)
	}
	if _, ok := c.GetChunk(ino, 1); ok {
		t.Fatalf("Chunk 1 should have been dropped due to stale generation")
	}
}

func TestNodeCachePutChunkStalenessPerInode(t *testing.T) {
	cache := NewNodeCache(1 << 30)
	now := time.Now()
	const inodeA uint64 = 50
	const inodeB uint64 = 51
	chunkSize := uint32(16)
	totalSize := int64(32)
	chunkData := []byte("0123456789abcdef")

	// Read of inode B (absent from cache) overlaps a truncate of inode A: chunk must be stored.
	readGeneration := cache.GetGeneration(inodeB)
	cache.Truncate(inodeA, 8, now)
	cache.PutChunk(inodeB, 0, chunkSize, totalSize, chunkData, now, readGeneration)

	storedChunk, ok := cache.GetChunk(inodeB, 0)
	if !ok {
		t.Fatalf("expected chunk 0 of inode %d to be stored after truncate of inode %d", inodeB, inodeA)
	}
	if string(storedChunk) != string(chunkData) {
		t.Fatalf("got chunk %q, want %q", string(storedChunk), string(chunkData))
	}
	if size, ok := cache.GetSize(inodeB); !ok || size != totalSize {
		t.Fatalf("got size (%d, %v), want (%d, true)", size, ok, totalSize)
	}

	// Read of inode B overlaps a write to inode B: chunk must be dropped.
	staleReadGeneration := cache.GetGeneration(inodeB)
	cache.WriteAt(inodeB, 0, []byte("updated"), totalSize, ChunkBase{}, now)
	cache.PutChunk(inodeB, 1, chunkSize, totalSize, chunkData, now, staleReadGeneration)

	if _, ok := cache.GetChunk(inodeB, 1); ok {
		t.Fatalf("expected stale chunk 1 of inode %d to be dropped after overlapping write", inodeB)
	}

	// Read of inode B overlaps a truncate of inode B followed by eviction: chunk must still be dropped.
	staleAfterTruncateGeneration := cache.GetGeneration(inodeB)
	cache.Truncate(inodeB, 4, now)
	_, dirtyGenerations, _, _, _ := cache.GetDirtyChunks(inodeB)
	for index, generation := range dirtyGenerations {
		cache.MarkChunkClean(inodeB, index, generation)
	}
	cache.InvalidateIfNotDirty(inodeB)
	cache.PutChunk(inodeB, 0, chunkSize, totalSize, chunkData, now, staleAfterTruncateGeneration)

	if _, ok := cache.GetChunk(inodeB, 0); ok {
		t.Fatalf("expected stale chunk 0 of inode %d to be dropped after truncate and eviction", inodeB)
	}
}

func TestNodeCacheWriteAtRequiresBase(t *testing.T) {
	cache := NewNodeCache(1 << 20)
	now := time.Now()
	const inode uint64 = 60
	const chunkSize = int64(DefaultChunkSize)
	const fileSize = 2 * chunkSize

	// Missing base for a partly written chunk inside an existing file must fail without mutating cache.
	if _, ok := cache.WriteAt(inode, 100, []byte("patch"), fileSize, ChunkBase{}, now); ok {
		t.Fatalf("expected WriteAt without base to report refetch needed")
	}
	if cache.IsInodeDirty(inode) {
		t.Fatalf("expected cache to remain unmodified when WriteAt refuses missing base")
	}

	// Stale base after InvalidateIfNotDirty must also be rejected.
	staleGeneration := cache.GetGeneration(inode)
	cache.InvalidateIfNotDirty(inode)
	chunkBase := make([]byte, chunkSize)
	for i := range chunkBase {
		chunkBase[i] = 0x33
	}
	if _, ok := cache.WriteAt(inode, 100, []byte("patch"), fileSize, ChunkBase{
		Chunks:     map[int][]byte{0: chunkBase},
		Generation: staleGeneration,
	}, now); ok {
		t.Fatalf("expected WriteAt with stale base generation to report refetch needed")
	}

	// Matching base generation applies the write on top of the supplied base without zero-filling.
	size, ok := cache.WriteAt(inode, 100, []byte("patch"), fileSize, ChunkBase{
		Chunks:     map[int][]byte{0: chunkBase},
		Generation: cache.GetGeneration(inode),
	}, now)
	if !ok || size != fileSize {
		t.Fatalf("expected WriteAt with fresh base to succeed with size %d, got (%d, %v)", fileSize, size, ok)
	}
	stored, ok := cache.GetChunk(inode, 0)
	if !ok || stored[0] != 0x33 || string(stored[100:105]) != "patch" || stored[105] != 0x33 {
		t.Fatalf("unexpected chunk 0 bytes after WriteAt with supplied base")
	}
}

func TestNodeCacheEvictIfClean(t *testing.T) {
	cache := NewNodeCache(1 << 20)
	now := time.Now()
	const (
		inodeA uint64 = 70
		inodeB uint64 = 71
		inodeC uint64 = 72
	)

	cache.Put(inodeA, []byte("clean-a"), now, "sha-a")
	cache.Put(inodeB, []byte("clean-b"), now, "sha-b")
	if _, ok := cache.WriteAt(inodeC, 0, []byte("dirty-c"), 0, ChunkBase{}, now); !ok {
		t.Fatalf("WriteAt for inodeC failed")
	}

	generationA := cache.GetGeneration(inodeA)
	generationB := cache.GetGeneration(inodeB)

	cache.EvictIfClean(inodeA)
	cache.EvictIfClean(inodeC)

	if _, ok := cache.Get(inodeA); ok {
		t.Fatalf("expected clean inode %d to be evicted", inodeA)
	}
	if got := cache.GetGeneration(inodeA); got != generationA {
		t.Fatalf("expected EvictIfClean not to advance generation for inode %d: got %d, want %d", inodeA, got, generationA)
	}

	entryB, ok := cache.Get(inodeB)
	if !ok {
		t.Fatalf("expected clean inode %d to remain cached", inodeB)
	}
	if string(entryB.Data) != "clean-b" {
		t.Fatalf("expected clean inode %d data to be %q, got %q", inodeB, "clean-b", string(entryB.Data))
	}
	if got := cache.GetGeneration(inodeB); got != generationB {
		t.Fatalf("expected generation for inode %d to remain %d, got %d", inodeB, generationB, got)
	}

	if _, ok := cache.GetDirty(inodeC); !ok {
		t.Fatalf("expected dirty inode %d to remain cached and dirty", inodeC)
	}

	// Evicting clean state for RAM reclamation must not reject a write base captured at the same generation.
	if _, ok := cache.WriteAt(inodeA, 0, []byte("X"), 7, ChunkBase{
		Chunks:     map[int][]byte{0: []byte("clean-a")},
		Generation: generationA,
	}, now); !ok {
		t.Fatalf("expected WriteAt with generation captured before EvictIfClean to succeed")
	}
}

func TestNodeCacheGetDirtyAttr(t *testing.T) {
	cache := NewNodeCache(8 * 1024 * 1024)
	cleanTime := time.Unix(1700000000, 123456789)
	dirtyTime := time.Unix(1700000100, 987654321)

	// Missing inode
	if _, _, ok := cache.GetDirtyAttr(1); ok {
		t.Fatalf("expected missing inode not to report dirty attr")
	}

	// Clean inode
	cache.Put(2, []byte("clean"), cleanTime, "sha")
	if _, _, ok := cache.GetDirtyAttr(2); ok {
		t.Fatalf("expected clean inode not to report dirty attr")
	}

	// Large dirty inode (1 MiB across multiple chunks)
	payload := make([]byte, 1024*1024)
	if _, ok := cache.WriteAt(3, 0, payload, 0, ChunkBase{}, dirtyTime); !ok {
		t.Fatalf("WriteAt failed")
	}

	size, modTime, ok := cache.GetDirtyAttr(3)
	if !ok {
		t.Fatalf("expected dirty inode 3 to report dirty attr")
	}
	if size != int64(len(payload)) {
		t.Fatalf("GetDirtyAttr size = %d, want %d", size, len(payload))
	}
	if !modTime.Equal(dirtyTime) {
		t.Fatalf("GetDirtyAttr modTime = %v, want %v", modTime, dirtyTime)
	}

	allocations := testing.AllocsPerRun(50, func() {
		dirtySize, dirtyModTime, dirty := cache.GetDirtyAttr(3)
		if !dirty || dirtySize != int64(len(payload)) || dirtyModTime.IsZero() {
			t.Fatalf("unexpected GetDirtyAttr result: (%d, %v, %v)", dirtySize, dirtyModTime, dirty)
		}
	})
	if allocations != 0 {
		t.Fatalf("GetDirtyAttr allocated %v times per call, want 0", allocations)
	}
}

func TestNodeCacheRecordWriteThrough_EvictsUnpinnedChunksWhenSiblingPinned(t *testing.T) {
	cache := NewNodeCache(1024 * 1024)
	const inode uint64 = 77
	now := time.Now()
	chunk0 := bytes.Repeat([]byte("A"), int(DefaultChunkSize))
	chunk1 := bytes.Repeat([]byte("B"), int(DefaultChunkSize))

	// Pin chunk 0 as unstable and populate chunk 1 as clean.
	cache.RecordWriteThrough(inode, 1, map[int][]byte{0: chunk0}, int64(DefaultChunkSize), now, 0, 1, 1, 0)
	generation := cache.GetGeneration(inode)
	cache.PutChunk(inode, 1, DefaultChunkSize, int64(2*DefaultChunkSize), chunk1, now, generation)

	if _, ok := cache.GetChunk(inode, 1); !ok {
		t.Fatalf("expected clean chunk 1 to be cached before eviction")
	}

	// Recording an empty chunk map must still evict unpinned chunk 1 while
	// preserving pinned chunk 0 and keeping curBytes accurate.
	cache.RecordWriteThrough(inode, 2, nil, int64(2*DefaultChunkSize), now, cache.WriteVerifierEpoch(), 1, 0, 0)

	if _, ok := cache.GetChunk(inode, 1); ok {
		t.Fatalf("expected unpinned chunk 1 to be evicted even with pinned sibling chunk 0")
	}
	got0, ok := cache.GetChunk(inode, 0)
	if !ok || !bytes.Equal(got0, chunk0) {
		t.Fatalf("expected pinned chunk 0 to remain intact")
	}
	if cache.GetUnstableBytes() != int64(len(chunk0)) {
		t.Fatalf("unstableBytes = %d, want %d", cache.GetUnstableBytes(), len(chunk0))
	}
}
