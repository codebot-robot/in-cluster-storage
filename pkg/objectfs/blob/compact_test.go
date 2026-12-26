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
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"iter"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gke-labs/in-cluster-storage/pkg/crypto/aead"
)

func putCompactTestPack(t *testing.T, backend *testMemoryBackend, key string, slots uint32, modified time.Time, payloads ...[]byte) string {
	t.Helper()
	ctx := t.Context()
	encoded := make([]*EncodedBlob, len(payloads))
	for i, payload := range payloads {
		blob, err := EncodeBlob(ctx, NewByteStreamFromBytes(payload), true)
		if err != nil {
			t.Fatalf("EncodeBlob: %v", err)
		}
		encoded[i] = blob
	}
	packBytes, _, err := writePackfileWithSlotsForTest(t, encoded, slots)
	if err != nil {
		t.Fatalf("writePackfileWithSlotsForTest: %v", err)
	}
	backend.mu.Lock()
	backend.objects[key] = testMemoryObject{data: packBytes, modTime: modified}
	backend.mu.Unlock()
	return key
}

func TestCompactPacks(t *testing.T) {
	ctx := t.Context()
	backend := newTestMemoryBackend()
	counted := &countingBackend{ObjectStorageBackend: backend}
	store := NewStore(counted, DefaultLargeBlobThreshold)
	const volumeID = "vol-a"

	for _, invalid := range []CompactPacksOptions{
		{VolumeID: "", MaxInputPackBytes: 1024, TargetPackBytes: 2048},
		{VolumeID: "bad/vol", MaxInputPackBytes: 1024, TargetPackBytes: 2048},
		{VolumeID: volumeID, MaxInputPackBytes: 0, TargetPackBytes: 1024},
		{VolumeID: volumeID, MaxInputPackBytes: 100 * 1024, TargetPackBytes: 100 * 1024},
		{VolumeID: volumeID, MaxInputPackBytes: 100 * 1024, TargetPackBytes: 50 * 1024},
		{VolumeID: volumeID, MaxInputPackBytes: 1, TargetPackBytes: math.MaxUint32},
		{VolumeID: volumeID, MaxInputPackBytes: 1 << 31, TargetPackBytes: (1 << 31) + 1},
		{VolumeID: volumeID, MaxInputPackBytes: 1024, TargetPackBytes: 2048, DeleteGracePeriod: -time.Second},
		{VolumeID: volumeID, MaxInputPackBytes: 1024, TargetPackBytes: 2048, LiveBlobs: map[[32]byte]struct{}{}},
	} {
		if _, err := store.CompactPacks(ctx, invalid); !errors.Is(err, ErrInvalidCompactOptions) {
			t.Fatalf("CompactPacks(%+v) error = %v, want ErrInvalidCompactOptions", invalid, err)
		}
	}

	payloadA := []byte("alpha-payload")
	payloadB := bytes.Repeat([]byte("compressible-bravo-"), 64)
	payloadC := []byte("charlie-payload")
	payloadD := []byte("delta-payload")
	payloadE := []byte("echo-payload")
	payloadOther := []byte("other-payload")

	putPack := func(key string, slots uint32, payloads ...[]byte) string {
		return putCompactTestPack(t, backend, key, slots, time.Time{}, payloads...)
	}

	baseTime := time.Date(2026, 12, 15, 1, 0, 0, 0, time.UTC)
	at := func(seconds int) time.Time { return baseTime.Add(time.Duration(seconds) * time.Second) }

	// Interrupted-pass duplicate (covered by [0,2]), isolated small pack, oversized
	// barrier, legacy blobs/ pack, and another volume's pack.
	coverKey := putPack(PackKey(volumeID, at(0), at(2), "oversized-cover"), DefaultPackSlots*4, payloadOther)
	duplicateKey := putPack(PackKey(volumeID, at(1), at(1), "covered-duplicate"), DefaultPackSlots, payloadOther)
	isolatedKey := putPack(PackKey(volumeID, at(3), at(3), "isolated-small"), DefaultPackSlots, payloadOther)
	barrierKey := putPack(PackKey(volumeID, at(4), at(4), "oversized-barrier"), DefaultPackSlots*4, payloadOther)
	legacyKey := putPack("blobs/legacy-1.pack", DefaultPackSlots, payloadOther)
	otherVolKey := putPack(PackKey("vol-b", at(5), at(5), "other-volume"), DefaultPackSlots, payloadOther)

	// Neighbouring run after the barrier, including overlapping ranges and a duplicate blob.
	pack1Key := putPack(PackKey(volumeID, at(5), at(7), "p1"), DefaultPackSlots, payloadA, payloadB)
	pack2Key := putPack(PackKey(volumeID, at(6), at(6), "p2"), DefaultPackSlots, payloadB, payloadC)
	pack3Key := putPack(PackKey(volumeID, at(8), at(9), "p3"), DefaultPackSlots, payloadD)

	if err := store.RefreshIndexes(ctx); err != nil {
		t.Fatalf("RefreshIndexes: %v", err)
	}

	compactOptions := CompactPacksOptions{VolumeID: volumeID, MaxInputPackBytes: 100 * 1024, TargetPackBytes: 1024 * 1024}
	result, err := store.CompactPacks(ctx, compactOptions)
	if err != nil {
		t.Fatalf("CompactPacks: %v", err)
	}

	wantInputs := []string{pack1Key, pack2Key, pack3Key}
	if !reflect.DeepEqual(result.InputPackKeys, wantInputs) {
		t.Fatalf("InputPackKeys = %v, want %v", result.InputPackKeys, wantInputs)
	}
	gotVolume, gotRange, ok := parsePackKey(result.OutputPackKey)
	if !ok || gotVolume != volumeID || gotRange.first != at(5).UnixNano() || gotRange.last != at(9).UnixNano() {
		t.Fatalf("OutputPackKey = %q (parsed volume=%q range=[%d,%d] ok=%v), want volume=%q range=[%d,%d]",
			result.OutputPackKey, gotVolume, gotRange.first, gotRange.last, ok, volumeID, at(5).UnixNano(), at(9).UnixNano())
	}
	if result.BlobsCopied != 4 {
		t.Fatalf("BlobsCopied = %d, want 4", result.BlobsCopied)
	}

	packFile, _, err := store.loadPackTable(ctx, result.OutputPackKey)
	if err != nil {
		t.Fatalf("loadPackTable(%s): %v", result.OutputPackKey, err)
	}
	if packFile.Version != VersionV2 || packFile.Slots != uint32(len(packFile.Entries)) || len(packFile.Entries) != 4 {
		t.Fatalf("output pack version=%d slots=%d entries=%d, want v2 with 4 slots and 4 entries",
			packFile.Version, packFile.Slots, len(packFile.Entries))
	}
	storedOrder := append([]BlobEntry(nil), packFile.Entries...)
	sort.Slice(storedOrder, func(i, j int) bool { return storedOrder[i].DataOffset < storedOrder[j].DataOffset })
	wantOrder := [][32]byte{
		sha256.Sum256(payloadA),
		sha256.Sum256(payloadB),
		sha256.Sum256(payloadC),
		sha256.Sum256(payloadD),
	}
	for i, wantSHA := range wantOrder {
		if storedOrder[i].SHA256 != wantSHA {
			t.Fatalf("stored entry %d SHA256 = %x, want %x", i, storedOrder[i].SHA256, wantSHA)
		}
	}

	// Covered duplicate and merged inputs are deleted; unrelated packs remain.
	backend.mu.RLock()
	for _, deletedKey := range append([]string{duplicateKey}, wantInputs...) {
		if _, exists := backend.objects[deletedKey]; exists {
			backend.mu.RUnlock()
			t.Fatalf("pack %s still exists in backend after compaction", deletedKey)
		}
	}
	for _, keptKey := range []string{coverKey, isolatedKey, barrierKey, legacyKey, otherVolKey, result.OutputPackKey} {
		if _, exists := backend.objects[keptKey]; !exists {
			backend.mu.RUnlock()
			t.Fatalf("pack %s missing from backend after compaction", keptKey)
		}
	}
	backend.mu.RUnlock()

	type expectedBlob struct {
		payload  []byte
		packTime time.Time
	}
	readCheck := func(targetStore *Store, payloads []expectedBlob) {
		t.Helper()
		for _, item := range payloads {
			sum := sha256.Sum256(item.payload)
			stream, getErr := targetStore.GetBlobByPackTime(ctx, volumeID, sum, item.packTime.UnixNano())
			if getErr != nil {
				t.Fatalf("GetBlobByPackTime: %v", getErr)
			}
			gotPayload, readErr := io.ReadAll(stream)
			closeErr := stream.Close()
			if readErr != nil || closeErr != nil {
				t.Fatalf("read/close blob: read=%v close=%v", readErr, closeErr)
			}
			if !bytes.Equal(gotPayload, item.payload) {
				t.Fatalf("blob content mismatch: got %d bytes, want %d bytes", len(gotPayload), len(item.payload))
			}
		}
	}
	initialBlobs := []expectedBlob{
		{payloadA, at(5)},
		{payloadB, at(6)},
		{payloadC, at(6)},
		{payloadD, at(9)},
	}
	counted.listCalls.Store(0)
	readCheck(store, initialBlobs)
	sumA := sha256.Sum256(payloadA)
	streamA, err := store.GetBlob(ctx, sumA)
	if err != nil {
		t.Fatalf("GetBlob: %v", err)
	}
	gotA, readErr := io.ReadAll(streamA)
	if closeErr := streamA.Close(); readErr != nil || closeErr != nil || !bytes.Equal(gotA, payloadA) {
		t.Fatalf("GetBlob payload mismatch: read=%v close=%v got=%d want=%d", readErr, closeErr, len(gotA), len(payloadA))
	}
	if lists := counted.listCalls.Load(); lists != 0 {
		t.Fatalf("reads after compaction triggered %d ListObjects calls, want 0", lists)
	}

	// Passes 2 and 3 over the same packs with nothing new must upload nothing.
	for pass := 2; pass <= 3; pass++ {
		if repeat, err := store.CompactPacks(ctx, compactOptions); err != nil || repeat.OutputPackKey != "" || repeat.BytesWritten != 0 || repeat.BytesRead != 0 {
			t.Fatalf("CompactPacks pass %d = (%+v, %v), want no-op", pass, repeat, err)
		}
	}

	// A pack not yet recorded in the store must not be taken for cleanup or
	// merging; once recorded, cleanup removes it and a small output may be
	// merged with a new neighbour on a later pass.
	unindexedDuplicateKey := putPack(PackKey(volumeID, at(1), at(1), "unindexed-duplicate"), DefaultPackSlots, payloadOther)
	pack4Key := putPack(PackKey(volumeID, at(10), at(10), "p4"), DefaultPackSlots, payloadE)
	if unindexed, err := store.CompactPacks(ctx, compactOptions); err != nil || unindexed.OutputPackKey != "" {
		t.Fatalf("CompactPacks with unindexed packs = (%+v, %v), want no-op", unindexed, err)
	}
	backend.mu.RLock()
	_, unindexedStillPresent := backend.objects[unindexedDuplicateKey]
	backend.mu.RUnlock()
	if !unindexedStillPresent {
		t.Fatalf("unindexed covered pack %s was deleted before being recorded in store", unindexedDuplicateKey)
	}
	if err := store.RefreshIndexes(ctx); err != nil {
		t.Fatalf("RefreshIndexes for pack4: %v", err)
	}
	merged, err := store.CompactPacks(ctx, compactOptions)
	if err != nil || !reflect.DeepEqual(merged.InputPackKeys, []string{result.OutputPackKey, pack4Key}) || merged.OutputPackKey == "" {
		t.Fatalf("follow-up CompactPacks = (%+v, %v), want inputs [%s %s]", merged, err, result.OutputPackKey, pack4Key)
	}
	backend.mu.RLock()
	_, cleanedStillPresent := backend.objects[unindexedDuplicateKey]
	backend.mu.RUnlock()
	if cleanedStillPresent {
		t.Fatalf("indexed covered pack %s still exists after follow-up compaction", unindexedDuplicateKey)
	}

	freshStore := NewStore(backend, DefaultLargeBlobThreshold)
	readCheck(freshStore, append(initialBlobs, expectedBlob{payloadE, at(10)}))
}

type testManualClock struct {
	now time.Time
}

func (c *testManualClock) Now() time.Time { return c.now }

func TestCompactPacks_DeleteGracePeriod(t *testing.T) {
	ctx := t.Context()
	baseTime := time.Date(2026, 12, 15, 1, 0, 0, 0, time.UTC)
	clock := &testManualClock{now: baseTime}
	backend := newTestMemoryBackend()
	backend.clock = clock
	store := NewStore(backend, DefaultLargeBlobThreshold)
	store.SetClock(clock)
	const volumeID = "vol-grace"
	const gracePeriod = 15 * time.Minute

	at := func(seconds int) time.Time { return baseTime.Add(time.Duration(seconds) * time.Second) }
	payloadA, payloadB, payloadC, payloadOther := []byte("grace-a"), []byte("grace-b"), []byte("grace-c"), []byte("grace-other")

	// A cover with zero LastModified still excludes its covered pack without deleting it.
	putCompactTestPack(t, backend, PackKey(volumeID, at(0), at(2), "zero-time-cover"), DefaultPackSlots*4, time.Time{}, payloadOther)
	zeroTimeCoveredKey := putCompactTestPack(t, backend, PackKey(volumeID, at(1), at(1), "zero-time-covered"), DefaultPackSlots, baseTime, payloadOther)

	pack1Key := putCompactTestPack(t, backend, PackKey(volumeID, at(5), at(5), "p1"), DefaultPackSlots, baseTime, payloadA)
	pack2Key := putCompactTestPack(t, backend, PackKey(volumeID, at(6), at(6), "p2"), DefaultPackSlots, baseTime, payloadB)
	pack3Key := putCompactTestPack(t, backend, PackKey(volumeID, at(7), at(7), "p3"), DefaultPackSlots, baseTime, payloadC)
	if err := store.RefreshIndexes(ctx); err != nil {
		t.Fatalf("RefreshIndexes: %v", err)
	}

	options := CompactPacksOptions{
		VolumeID:          volumeID,
		MaxInputPackBytes: 100 * 1024,
		TargetPackBytes:   1024 * 1024,
		DeleteGracePeriod: gracePeriod,
	}
	hasObject := func(key string) bool {
		backend.mu.RLock()
		defer backend.mu.RUnlock()
		_, ok := backend.objects[key]
		return ok
	}

	// Pass 1 writes output pack and leaves inputs in backend during the grace period.
	first, err := store.CompactPacks(ctx, options)
	wantInputs := []string{pack1Key, pack2Key, pack3Key}
	if err != nil || !reflect.DeepEqual(first.InputPackKeys, wantInputs) || first.OutputPackKey == "" {
		t.Fatalf("pass 1 = (%+v, %v), want inputs %v and non-empty output", first, err, wantInputs)
	}
	for _, key := range append([]string{zeroTimeCoveredKey, first.OutputPackKey}, wantInputs...) {
		if !hasObject(key) {
			t.Fatalf("pack %s missing immediately after pass 1", key)
		}
	}

	// Pass 2 just before gracePeriod elapses: covered inputs stay and are not re-compacted.
	clock.now = baseTime.Add(gracePeriod - time.Second)
	if second, err := store.CompactPacks(ctx, options); err != nil || second.OutputPackKey != "" || len(second.InputPackKeys) != 0 {
		t.Fatalf("pass 2 before grace period = (%+v, %v), want no-op", second, err)
	}
	for _, key := range append([]string{zeroTimeCoveredKey, first.OutputPackKey}, wantInputs...) {
		if !hasObject(key) {
			t.Fatalf("pack %s deleted before DeleteGracePeriod elapsed", key)
		}
	}

	// Pass 3 once gracePeriod elapses: covered inputs are deleted; output and zero-time covered pack stay.
	clock.now = baseTime.Add(gracePeriod)
	if third, err := store.CompactPacks(ctx, options); err != nil || third.OutputPackKey != "" || len(third.InputPackKeys) != 0 {
		t.Fatalf("pass 3 after grace period = (%+v, %v), want cleanup only", third, err)
	}
	for _, key := range wantInputs {
		if hasObject(key) {
			t.Fatalf("covered input pack %s still exists after DeleteGracePeriod", key)
		}
	}
	if !hasObject(first.OutputPackKey) || !hasObject(zeroTimeCoveredKey) {
		t.Fatalf("expected output %s and zero-time covered %s to remain", first.OutputPackKey, zeroTimeCoveredKey)
	}

	sumA := sha256.Sum256(payloadA)
	stream, err := NewStore(backend, DefaultLargeBlobThreshold).GetBlobByPackTime(ctx, volumeID, sumA, at(5).UnixNano())
	if err != nil {
		t.Fatalf("GetBlobByPackTime after deferred delete: %v", err)
	}
	got, readErr := io.ReadAll(stream)
	if closeErr := stream.Close(); readErr != nil || closeErr != nil || !bytes.Equal(got, payloadA) {
		t.Fatalf("read blob after deferred delete: read=%v close=%v got=%q want=%q", readErr, closeErr, got, payloadA)
	}

	// Chained compaction: compacting P1 with a new neighbour into P2 before P1
	// matures must not starve deletion of P1's inputs once P1 reaches gracePeriod.
	const chainVolume = "vol-grace-chain"
	chainStart := clock.now
	chainPack1 := putCompactTestPack(t, backend, PackKey(chainVolume, at(10), at(10), "c1"), DefaultPackSlots, chainStart, payloadA)
	chainPack2 := putCompactTestPack(t, backend, PackKey(chainVolume, at(11), at(11), "c2"), DefaultPackSlots, chainStart, payloadB)
	if err := store.RefreshIndexes(ctx); err != nil {
		t.Fatalf("RefreshIndexes for chain: %v", err)
	}
	chainOptions := CompactPacksOptions{
		VolumeID:          chainVolume,
		MaxInputPackBytes: 100 * 1024,
		TargetPackBytes:   1024 * 1024,
		DeleteGracePeriod: gracePeriod,
	}
	passP1, err := store.CompactPacks(ctx, chainOptions)
	if err != nil || passP1.OutputPackKey == "" {
		t.Fatalf("chain pass P1 = (%+v, %v), want output pack", passP1, err)
	}

	// Advance 5m (< gracePeriod), add c3, and compact [P1, c3] -> P2.
	clock.now = chainStart.Add(5 * time.Minute)
	chainPack3 := putCompactTestPack(t, backend, PackKey(chainVolume, at(12), at(12), "c3"), DefaultPackSlots, clock.now, payloadC)
	if err := store.RefreshIndexes(ctx); err != nil {
		t.Fatalf("RefreshIndexes for chain c3: %v", err)
	}
	passP2, err := store.CompactPacks(ctx, chainOptions)
	if err != nil || !reflect.DeepEqual(passP2.InputPackKeys, []string{passP1.OutputPackKey, chainPack3}) || passP2.OutputPackKey == "" {
		t.Fatalf("chain pass P2 = (%+v, %v), want inputs [%s %s]", passP2, err, passP1.OutputPackKey, chainPack3)
	}

	// Advance past P1's gracePeriod (15m) while P2 is only 10m old: c1 and c2 are deleted; P1, c3, and P2 remain.
	clock.now = chainStart.Add(gracePeriod)
	if cleanup, err := store.CompactPacks(ctx, chainOptions); err != nil || cleanup.OutputPackKey != "" {
		t.Fatalf("chain cleanup after P1 matures = (%+v, %v), want cleanup only", cleanup, err)
	}
	for _, key := range []string{chainPack1, chainPack2} {
		if hasObject(key) {
			t.Fatalf("chained input pack %s still exists after covering pack P1 matured", key)
		}
	}
	for _, key := range []string{passP1.OutputPackKey, chainPack3, passP2.OutputPackKey} {
		if !hasObject(key) {
			t.Fatalf("pack %s missing while covering pack P2 is still within grace period", key)
		}
	}

	// Advance past P2's gracePeriod (20m): P1 and c3 are deleted; only P2 remains.
	clock.now = chainStart.Add(5*time.Minute + gracePeriod)
	if cleanup, err := store.CompactPacks(ctx, chainOptions); err != nil || cleanup.OutputPackKey != "" {
		t.Fatalf("chain cleanup after P2 matures = (%+v, %v), want cleanup only", cleanup, err)
	}
	for _, key := range []string{passP1.OutputPackKey, chainPack3} {
		if hasObject(key) {
			t.Fatalf("pack %s still exists after covering pack P2 matured", key)
		}
	}
	if !hasObject(passP2.OutputPackKey) {
		t.Fatalf("final chained output pack %s missing", passP2.OutputPackKey)
	}
}

type blockingListBackend struct {
	ObjectStorageBackend
	once    sync.Once
	entered chan struct{}
	release chan struct{}
}

func (b *blockingListBackend) ListObjects(ctx context.Context, volumeID, prefix string) iter.Seq2[ObjectEntry, error] {
	b.once.Do(func() {
		close(b.entered)
		<-b.release
	})
	return b.ObjectStorageBackend.ListObjects(ctx, volumeID, prefix)
}

func TestCompactPacks_SerializesPerVolume(t *testing.T) {
	ctx := t.Context()
	memory := newTestMemoryBackend()
	const volumeID = "vol-serial"
	baseTime := time.Date(2026, 12, 21, 12, 0, 0, 0, time.UTC)
	putCompactTestPack(t, memory, PackKey(volumeID, baseTime, baseTime, "p1"), DefaultPackSlots, baseTime, []byte("first"))
	putCompactTestPack(t, memory, PackKey(volumeID, baseTime.Add(time.Second), baseTime.Add(time.Second), "p2"), DefaultPackSlots, baseTime, []byte("second"))

	backend := &blockingListBackend{
		ObjectStorageBackend: memory,
		entered:              make(chan struct{}),
		release:              make(chan struct{}),
	}
	store := NewStore(memory, DefaultLargeBlobThreshold)
	if err := store.RefreshIndexes(ctx); err != nil {
		t.Fatalf("RefreshIndexes: %v", err)
	}
	store.backend = backend

	options := CompactPacksOptions{
		VolumeID:          volumeID,
		MaxInputPackBytes: 100 * 1024,
		TargetPackBytes:   1024 * 1024,
	}

	firstDone := make(chan error, 1)
	go func() {
		_, err := store.CompactPacks(ctx, options)
		firstDone <- err
	}()
	<-backend.entered

	cancelledCtx, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := store.CompactPacks(cancelledCtx, options); !errors.Is(err, context.Canceled) {
		t.Fatalf("CompactPacks with cancelled ctx = %v, want context.Canceled", err)
	}

	secondDone := make(chan struct {
		result CompactPacksResult
		err    error
	}, 1)
	go func() {
		result, err := store.CompactPacks(ctx, options)
		secondDone <- struct {
			result CompactPacksResult
			err    error
		}{result: result, err: err}
	}()

	close(backend.release)
	if err := <-firstDone; err != nil {
		t.Fatalf("first CompactPacks failed: %v", err)
	}
	second := <-secondDone
	if second.err != nil || second.result.OutputPackKey != "" {
		t.Fatalf("second CompactPacks = (%+v, %v), want no-op without error", second.result, second.err)
	}
}

func TestCompactPacks_LiveBlobsFiltering(t *testing.T) {
	ctx := t.Context()
	baseTime := time.Date(2026, 12, 21, 13, 0, 0, 0, time.UTC)
	clock := &testManualClock{now: baseTime}
	backend := newTestMemoryBackend()
	backend.clock = clock
	store := NewStore(backend, DefaultLargeBlobThreshold)
	store.SetClock(clock)

	const volumeID = "vol-live-filter"
	const deleteGracePeriod = 15 * time.Minute
	at := func(seconds int) time.Time { return baseTime.Add(time.Duration(seconds) * time.Second) }

	liveOldA := []byte("live-old-alpha")
	deadOldA := []byte("dead-old-alpha")
	liveOldB := []byte("live-old-bravo")
	deadOldB := []byte("dead-old-bravo")
	inflightNew := []byte("inflight-after-cutoff")

	oldPack1 := putCompactTestPack(t, backend, PackKey(volumeID, at(1), at(1), "old1"), DefaultPackSlots, baseTime, liveOldA, deadOldA)
	oldPack2 := putCompactTestPack(t, backend, PackKey(volumeID, at(2), at(2), "old2"), DefaultPackSlots, baseTime, deadOldB, liveOldB)
	newPack3 := putCompactTestPack(t, backend, PackKey(volumeID, at(5), at(5), "new3"), DefaultPackSlots, baseTime, inflightNew)
	if err := store.RefreshIndexes(ctx); err != nil {
		t.Fatalf("RefreshIndexes: %v", err)
	}

	liveBlobs := map[[32]byte]struct{}{
		sha256.Sum256(liveOldA): {},
		sha256.Sum256(liveOldB): {},
	}
	options := CompactPacksOptions{
		VolumeID:          volumeID,
		MaxInputPackBytes: 100 * 1024,
		TargetPackBytes:   1024 * 1024,
		DeleteGracePeriod: deleteGracePeriod,
		LiveBlobs:         liveBlobs,
		LiveCutoff:        at(2),
	}

	result, err := store.CompactPacks(ctx, options)
	if err != nil {
		t.Fatalf("CompactPacks with LiveBlobs: %v", err)
	}
	if result.OutputPackKey == "" || result.BlobsCopied != 3 {
		t.Fatalf("CompactPacks result = %+v, want non-empty output with 3 blobs copied", result)
	}

	outputTable, _, err := store.loadPackTable(ctx, result.OutputPackKey)
	if err != nil {
		t.Fatalf("loadPackTable(%s): %v", result.OutputPackKey, err)
	}
	if _, found := outputTable.Lookup(sha256.Sum256(deadOldA)); found {
		t.Fatalf("dead blob deadOldA was copied into compacted pack %s", result.OutputPackKey)
	}
	if _, found := outputTable.Lookup(sha256.Sum256(deadOldB)); found {
		t.Fatalf("dead blob deadOldB was copied into compacted pack %s", result.OutputPackKey)
	}
	for _, kept := range [][]byte{liveOldA, liveOldB, inflightNew} {
		if _, found := outputTable.Lookup(sha256.Sum256(kept)); !found {
			t.Fatalf("expected blob %q missing from compacted pack %s", kept, result.OutputPackKey)
		}
	}

	hasObject := func(key string) bool {
		backend.mu.RLock()
		defer backend.mu.RUnlock()
		_, ok := backend.objects[key]
		return ok
	}

	// Before DeleteGracePeriod elapses, covered inputs (including packs whose dead blobs
	// were dropped) remain in backend and are not re-compacted.
	clock.now = baseTime.Add(deleteGracePeriod - time.Second)
	if second, err := store.CompactPacks(ctx, options); err != nil || second.OutputPackKey != "" {
		t.Fatalf("CompactPacks before grace period = (%+v, %v), want no-op", second, err)
	}
	for _, key := range []string{oldPack1, oldPack2, newPack3, result.OutputPackKey} {
		if !hasObject(key) {
			t.Fatalf("pack %s missing before DeleteGracePeriod elapsed", key)
		}
	}

	// Once DeleteGracePeriod elapses, deleteCoveredPacks removes all three covered inputs
	// even though dead blobs were dropped from oldPack1 and oldPack2.
	clock.now = baseTime.Add(deleteGracePeriod)
	if third, err := store.CompactPacks(ctx, options); err != nil || third.OutputPackKey != "" {
		t.Fatalf("CompactPacks after grace period = (%+v, %v), want cleanup only", third, err)
	}
	for _, key := range []string{oldPack1, oldPack2, newPack3} {
		if hasObject(key) {
			t.Fatalf("covered input pack %s still exists after DeleteGracePeriod", key)
		}
	}
	if !hasObject(result.OutputPackKey) {
		t.Fatalf("output pack %s missing after cleanup", result.OutputPackKey)
	}

	coldStore := NewStore(backend, DefaultLargeBlobThreshold)
	for _, expected := range []struct {
		payload  []byte
		packTime time.Time
	}{
		{liveOldA, at(1)},
		{liveOldB, at(2)},
		{inflightNew, at(5)},
	} {
		stream, err := coldStore.GetBlobByPackTime(ctx, volumeID, sha256.Sum256(expected.payload), expected.packTime.UnixNano())
		if err != nil {
			t.Fatalf("cold GetBlobByPackTime(%q): %v", expected.payload, err)
		}
		got, readErr := io.ReadAll(stream)
		if closeErr := stream.Close(); readErr != nil || closeErr != nil || !bytes.Equal(got, expected.payload) {
			t.Fatalf("cold read %q failed: read=%v close=%v got=%q", expected.payload, readErr, closeErr, got)
		}
	}
	if _, err := coldStore.GetBlobByPackTime(ctx, volumeID, sha256.Sum256(deadOldA), at(1).UnixNano()); !errors.Is(err, ErrNotFound) {
		t.Fatalf("dead blob deadOldA error = %v, want ErrNotFound", err)
	}
}

func TestCompactPacks_UnindexedCoverAfterRestart(t *testing.T) {
	ctx := t.Context()
	baseTime := time.Date(2026, 12, 24, 14, 30, 0, 0, time.UTC)
	clock := &testManualClock{now: baseTime}
	backend := newTestMemoryBackend()
	backend.clock = clock
	counted := &countingBackend{ObjectStorageBackend: backend}

	const volumeID = "vol-restart"
	const gracePeriod = 15 * time.Minute
	at := func(seconds int) time.Time { return baseTime.Add(time.Duration(seconds) * time.Second) }
	options := CompactPacksOptions{
		VolumeID:          volumeID,
		MaxInputPackBytes: 100 * 1024,
		TargetPackBytes:   1024 * 1024,
		DeleteGracePeriod: gracePeriod,
	}

	blobs := []struct {
		payload  []byte
		packTime time.Time
		hash     string
	}{
		{[]byte("restart-alpha"), at(1), "p1"},
		{[]byte("restart-bravo"), at(2), "p2"},
		{[]byte("restart-charlie"), at(3), "p3"},
	}
	inputKeys := make([]string, len(blobs))
	for i, item := range blobs {
		inputKeys[i] = putCompactTestPack(t, backend, PackKey(volumeID, item.packTime, item.packTime, item.hash), DefaultPackSlots, baseTime, item.payload)
	}

	initialStore := NewStore(counted, DefaultLargeBlobThreshold)
	initialStore.SetClock(clock)
	if err := initialStore.RefreshIndexes(ctx); err != nil {
		t.Fatalf("RefreshIndexes: %v", err)
	}
	firstResult, err := initialStore.CompactPacks(ctx, options)
	if err != nil || firstResult.OutputPackKey == "" || !reflect.DeepEqual(firstResult.InputPackKeys, inputKeys) {
		t.Fatalf("initial CompactPacks = (%+v, %v), want inputs %v and non-empty output", firstResult, err, inputKeys)
	}
	compactedKey := firstResult.OutputPackKey

	inputTables := make(map[string][]BlobEntry, len(inputKeys))
	for _, key := range inputKeys {
		packFile, _, loadErr := initialStore.loadPackTable(ctx, key)
		if loadErr != nil {
			t.Fatalf("loadPackTable(%s): %v", key, loadErr)
		}
		inputTables[key] = packFile.Entries
	}

	newRestartedStore := func() *Store {
		restarted := NewStore(counted, DefaultLargeBlobThreshold)
		restarted.SetClock(clock)
		// Simulate reloading warm local staging input packs without indexing compactedKey.
		for _, key := range inputKeys {
			restarted.RegisterLocalPack(key, inputTables[key], nil)
		}
		return restarted
	}
	assertRoutedReads := func(target *Store) {
		t.Helper()
		counted.listCalls.Store(0)
		for _, item := range blobs {
			digest := sha256.Sum256(item.payload)
			location, _, found := target.lookupLocation(digest)
			if !found || location.PackKey != compactedKey {
				t.Fatalf("lookupLocation(%x) = (%+v, %v), want pack %s", digest, location, found, compactedKey)
			}
			stream, getErr := target.GetBlobByPackTime(ctx, volumeID, digest, item.packTime.UnixNano())
			if getErr != nil {
				t.Fatalf("GetBlobByPackTime(%q): %v", item.payload, getErr)
			}
			got, readErr := io.ReadAll(stream)
			if closeErr := stream.Close(); readErr != nil || closeErr != nil || !bytes.Equal(got, item.payload) {
				t.Fatalf("read %q: read=%v close=%v got=%q", item.payload, readErr, closeErr, got)
			}
		}
		if lists := counted.listCalls.Load(); lists != 0 {
			t.Fatalf("reads after cover discovery triggered %d ListObjects calls, want 0", lists)
		}
	}

	backendKeys := func() []string {
		backend.mu.RLock()
		defer backend.mu.RUnlock()
		keys := make([]string, 0, len(backend.objects))
		for key := range backend.objects {
			keys = append(keys, key)
		}
		sort.Strings(keys)
		return keys
	}

	// Before DeleteGracePeriod elapses, a restarted store discovers the unindexed cover,
	// routes lookups to it, keeps inputs in backend, and does not re-compact them.
	clock.now = baseTime.Add(gracePeriod - time.Second)
	earlyRestartStore := newRestartedStore()
	if earlyResult, err := earlyRestartStore.CompactPacks(ctx, options); err != nil || earlyResult.OutputPackKey != "" || len(earlyResult.InputPackKeys) != 0 {
		t.Fatalf("CompactPacks before grace period after restart = (%+v, %v), want no-op", earlyResult, err)
	}
	wantBeforeGrace := append([]string{compactedKey}, inputKeys...)
	sort.Strings(wantBeforeGrace)
	if got := backendKeys(); !reflect.DeepEqual(got, wantBeforeGrace) {
		t.Fatalf("backend objects before grace period = %v, want %v", got, wantBeforeGrace)
	}
	assertRoutedReads(earlyRestartStore)

	// Once DeleteGracePeriod elapses, a fresh restarted store with only the small input
	// packs indexed deletes the matured inputs without creating a duplicate output pack.
	clock.now = baseTime.Add(gracePeriod)
	maturedRestartStore := newRestartedStore()
	if maturedResult, err := maturedRestartStore.CompactPacks(ctx, options); err != nil || maturedResult.OutputPackKey != "" || len(maturedResult.InputPackKeys) != 0 {
		t.Fatalf("CompactPacks after grace period on restart = (%+v, %v), want cleanup only", maturedResult, err)
	}
	if got := backendKeys(); !reflect.DeepEqual(got, []string{compactedKey}) {
		t.Fatalf("backend objects after restart cleanup = %v, want [%s]", got, compactedKey)
	}
	assertRoutedReads(maturedRestartStore)
}

type keyGetRecordingBackend struct {
	ObjectStorageBackend
	mu       sync.Mutex
	getCount map[string]int
}

func (b *keyGetRecordingBackend) GetObject(ctx context.Context, volumeID, key string, offset, length int64, writer io.Writer) (ObjectVersion, error) {
	b.mu.Lock()
	b.getCount[key]++
	b.mu.Unlock()
	return b.ObjectStorageBackend.GetObject(ctx, volumeID, key, offset, length, writer)
}

func TestCompactPacks_LocalPackCache(t *testing.T) {
	ctx := t.Context()
	memory := newTestMemoryBackend()
	recording := &keyGetRecordingBackend{ObjectStorageBackend: memory, getCount: make(map[string]int)}
	resolver := newTestPackKeyResolver()
	const volumeID = "vol-local-cache"
	resolver.setActive(volumeID, "dek-00000001-aabbccdd", [aead.KeySize]byte{0x42})

	store := NewStore(recording, DefaultLargeBlobThreshold)
	store.SetPackKeyResolver(resolver)
	stagingDirectory := t.TempDir()
	baseTime := time.Date(2026, 12, 24, 1, 0, 0, 0, time.UTC)
	at := func(seconds int) time.Time { return baseTime.Add(time.Duration(seconds) * time.Second) }
	getCount := func(key string) int {
		recording.mu.Lock()
		defer recording.mu.Unlock()
		return recording.getCount[key]
	}
	resetCounts := func() {
		recording.mu.Lock()
		recording.getCount = make(map[string]int)
		recording.mu.Unlock()
	}

	putLocalPack := func(name string, packTime time.Time, retain bool, payloads ...[]byte) (string, *IncrementalPack) {
		t.Helper()
		scratchPath := filepath.Join(stagingDirectory, name+".scratch")
		pack, err := NewIncrementalPack(ctx, scratchPath, uint32(len(payloads)))
		if err != nil {
			t.Fatalf("NewIncrementalPack(%s): %v", name, err)
		}
		for _, payload := range payloads {
			if _, err := pack.Append(ctx, payload); err != nil {
				t.Fatalf("Append(%s): %v", name, err)
			}
		}
		if err := pack.Seal(ctx); err != nil {
			t.Fatalf("Seal(%s): %v", name, err)
		}
		packBytes, err := os.ReadFile(scratchPath)
		if err != nil {
			t.Fatalf("ReadFile(%s): %v", name, err)
		}
		packDigest := sha256.Sum256(packBytes)
		packKey := PackKey(volumeID, packTime, packTime, hex.EncodeToString(packDigest[:]))
		// Rename like controller staging to confirm local reads follow the renamed pack path.
		if err := pack.Rename(filepath.Join(stagingDirectory, name+".pack")); err != nil {
			t.Fatalf("Rename(%s): %v", name, err)
		}
		var retained *IncrementalPack
		if retain {
			retained = pack
			t.Cleanup(func() {
				if closeErr := pack.Close(); closeErr != nil {
					t.Errorf("close local pack %s: %v", name, closeErr)
				}
			})
		} else if err := pack.Close(); err != nil {
			t.Fatalf("Close(%s): %v", name, err)
		}
		if err := store.PutPackFile(ctx, packKey, NewByteStreamFromBytes(packBytes), pack.Entries(), retained); err != nil {
			t.Fatalf("PutPackFile(%s): %v", name, err)
		}
		return packKey, retained
	}

	payloadA, payloadB := []byte("cached-alpha"), bytes.Repeat([]byte("cached-bravo-"), 32)
	payloadC, payloadD := []byte("closed-charlie"), []byte("absent-delta")

	pack1Key, _ := putLocalPack("p1", at(1), true, payloadA, payloadB)
	pack2Key, _ := putLocalPack("p2", at(2), true, payloadB)

	// VerifyBlobs must continue reading from the backend even when packs are locally cached.
	if verifyResult, err := store.VerifyBlobs(ctx, volumeID, map[[32]byte]struct{}{sha256.Sum256(payloadA): {}}); err != nil || verifyResult.BlobsVerified != 1 || getCount(pack1Key) == 0 {
		t.Fatalf("VerifyBlobs = (%+v, %v), gets(p1)=%d, want backend read", verifyResult, err, getCount(pack1Key))
	}

	options := CompactPacksOptions{VolumeID: volumeID, MaxInputPackBytes: 100 * 1024, TargetPackBytes: 1024 * 1024}

	// Pass 1: cached inputs avoid backend GetObject; output verification still reads backend.
	resetCounts()
	firstResult, err := store.CompactPacks(ctx, options)
	if err != nil || !reflect.DeepEqual(firstResult.InputPackKeys, []string{pack1Key, pack2Key}) || firstResult.OutputPackKey == "" {
		t.Fatalf("pass 1 = (%+v, %v), want inputs [%s %s]", firstResult, err, pack1Key, pack2Key)
	}
	if getCount(pack1Key) != 0 || getCount(pack2Key) != 0 || getCount(firstResult.OutputPackKey) == 0 {
		t.Fatalf("pass 1 gets: p1=%d p2=%d out=%d, want 0, 0, >0", getCount(pack1Key), getCount(pack2Key), getCount(firstResult.OutputPackKey))
	}

	// Pass 2: concurrent Close defers fd close until stream finishes, then closed and absent local packs fall back to backend.
	pack3Key, pack3Local := putLocalPack("p3", at(3), true, payloadC)
	rangeReader, finishRange, err := pack3Local.openRange(0, PackV2HeaderSize)
	if err != nil {
		t.Fatalf("openRange(p3): %v", err)
	}
	if err := pack3Local.Close(); err != nil {
		t.Fatalf("close pack3Local: %v", err)
	}
	if _, err := io.ReadAll(rangeReader); err != nil {
		t.Fatalf("read pack3Local after concurrent Close: %v", err)
	}
	if err := finishRange(nil); err != nil {
		t.Fatalf("finishRange(p3): %v", err)
	}
	pack4Key, _ := putLocalPack("p4", at(4), false, payloadD)

	resetCounts()
	secondResult, err := store.CompactPacks(ctx, options)
	wantPass2Inputs := []string{firstResult.OutputPackKey, pack3Key, pack4Key}
	if err != nil || !reflect.DeepEqual(secondResult.InputPackKeys, wantPass2Inputs) || secondResult.OutputPackKey == "" {
		t.Fatalf("pass 2 = (%+v, %v), want inputs %v", secondResult, err, wantPass2Inputs)
	}
	for _, key := range append(wantPass2Inputs, secondResult.OutputPackKey) {
		if getCount(key) == 0 {
			t.Fatalf("expected backend fallback GetObject for %s", key)
		}
	}

	coldStore := NewStore(memory, DefaultLargeBlobThreshold)
	coldStore.SetPackKeyResolver(resolver)
	for index, payload := range [][]byte{payloadA, payloadB, payloadC, payloadD} {
		if got := readBlobBytes(t, coldStore, volumeID, sha256.Sum256(payload), at(index+1).UnixNano()); !bytes.Equal(got, payload) {
			t.Fatalf("cold read mismatch for %q", payload)
		}
	}
}

type deleteTrackingBackend struct {
	ObjectStorageBackend
	inFlight     atomic.Int64
	maxInFlight  atomic.Int64
	totalDeletes atomic.Int64
	onDelete     func(ctx context.Context, key string) error
}

func (b *deleteTrackingBackend) DeleteObject(ctx context.Context, volumeID, key string) error {
	current := b.inFlight.Add(1)
	for previous := b.maxInFlight.Load(); current > previous && !b.maxInFlight.CompareAndSwap(previous, current); previous = b.maxInFlight.Load() {
	}
	b.totalDeletes.Add(1)
	defer b.inFlight.Add(-1)
	if b.onDelete != nil {
		if err := b.onDelete(ctx, key); err != nil {
			return err
		}
	}
	return b.ObjectStorageBackend.DeleteObject(ctx, volumeID, key)
}

func TestCompactPacks_ParallelDelete(t *testing.T) {
	ctx := t.Context()
	baseTime := time.Date(2026, 12, 24, 15, 0, 0, 0, time.UTC)
	at := func(seconds int) time.Time { return baseTime.Add(time.Duration(seconds) * time.Second) }

	clock := &testManualClock{now: baseTime}
	memory := newTestMemoryBackend()
	memory.clock = clock
	tracking := &deleteTrackingBackend{ObjectStorageBackend: memory}
	store := NewStore(tracking, DefaultLargeBlobThreshold)
	store.SetClock(clock)

	barrier := func() func(context.Context) error {
		release := make(chan struct{})
		var releaseOnce sync.Once
		return func(callCtx context.Context) error {
			if tracking.inFlight.Load() >= int64(compactDeleteConcurrency) {
				releaseOnce.Do(func() { close(release) })
			}
			select {
			case <-release:
				return nil
			case <-callCtx.Done():
				return callCtx.Err()
			}
		}
	}
	hasBackendObject := func(key string) bool {
		memory.mu.RLock()
		defer memory.mu.RUnlock()
		_, exists := memory.objects[key]
		return exists
	}
	isIndexed := func(key string) bool {
		store.mu.RLock()
		defer store.mu.RUnlock()
		_, indexed := store.packIndexes[key]
		return indexed
	}

	seedVolume := func(volumeID string, count int, withCover bool) (keys []string, coverKey string, payloads [][]byte, digests map[string][32]byte) {
		payloads = make([][]byte, count)
		keys = make([]string, count)
		digests = make(map[string][32]byte, count)
		for i := range count {
			payloads[i] = []byte(fmt.Sprintf("%s-payload-%03d", volumeID, i))
			keys[i] = putCompactTestPack(t, memory, PackKey(volumeID, at(i+1), at(i+1), fmt.Sprintf("pack-%03d", i)), DefaultPackSlots, baseTime, payloads[i])
			digests[keys[i]] = sha256.Sum256(payloads[i])
		}
		if withCover {
			coverKey = putCompactTestPack(t, memory, PackKey(volumeID, at(1), at(count), "cover"), DefaultPackSlots*4, baseTime, payloads...)
		}
		if err := store.RefreshIndexes(ctx); err != nil {
			t.Fatalf("RefreshIndexes(%s): %v", volumeID, err)
		}
		return keys, coverKey, payloads, digests
	}

	// 1. Matured covered packs delete in parallel after replacePacksInMemory and propagate DeleteObject errors.
	const coveredVolume = "vol-parallel-covered"
	const gracePeriod = 15 * time.Minute
	packCount := compactDeleteConcurrency * 2
	coveredKeys, coverKey, payloads, digestByKey := seedVolume(coveredVolume, packCount, true)

	failKey := coveredKeys[0]
	errInjected := errors.New("injected delete failure")
	waitAll := barrier()
	var routingMismatch atomic.Bool
	tracking.onDelete = func(callCtx context.Context, key string) error {
		if location, _, found := store.lookupLocation(digestByKey[key]); !found || location.PackKey != coverKey {
			routingMismatch.Store(true)
		}
		if err := waitAll(callCtx); err != nil {
			return err
		}
		if key == failKey {
			return errInjected
		}
		return nil
	}

	clock.now = baseTime.Add(gracePeriod)
	coveredOptions := CompactPacksOptions{
		VolumeID: coveredVolume, MaxInputPackBytes: 100 * 1024, TargetPackBytes: 1024 * 1024, DeleteGracePeriod: gracePeriod,
	}
	if _, err := store.CompactPacks(ctx, coveredOptions); !errors.Is(err, errInjected) {
		t.Fatalf("CompactPacks error = %v, want %v", err, errInjected)
	}
	if routingMismatch.Load() || tracking.maxInFlight.Load() != int64(compactDeleteConcurrency) {
		t.Fatalf("routingMismatch=%v maxInFlight=%d, want false and %d", routingMismatch.Load(), tracking.maxInFlight.Load(), compactDeleteConcurrency)
	}
	for _, key := range coveredKeys {
		wantPresent := key == failKey
		if hasBackendObject(key) != wantPresent || isIndexed(key) != wantPresent {
			t.Fatalf("pack %s backend=%v indexed=%v, want %v", key, hasBackendObject(key), isIndexed(key), wantPresent)
		}
	}
	tracking.onDelete = nil
	if _, err := store.CompactPacks(ctx, coveredOptions); err != nil {
		t.Fatalf("retry CompactPacks: %v", err)
	}
	if hasBackendObject(failKey) || !hasBackendObject(coverKey) {
		t.Fatalf("after retry fail=%v cover=%v, want false, true", hasBackendObject(failKey), hasBackendObject(coverKey))
	}
	if got := readBlobBytes(t, store, coveredVolume, sha256.Sum256(payloads[0]), at(1).UnixNano()); !bytes.Equal(got, payloads[0]) {
		t.Fatalf("blob read mismatch after cleanup: got %q, want %q", got, payloads[0])
	}

	// 2. Immediate deletion (DeleteGracePeriod == 0) deletes merged inputs in parallel.
	const immediateVolume = "vol-parallel-immediate"
	seedVolume(immediateVolume, packCount, false)
	tracking.maxInFlight.Store(0)
	waitImmediate := barrier()
	tracking.onDelete = func(callCtx context.Context, _ string) error { return waitImmediate(callCtx) }
	result, err := store.CompactPacks(ctx, CompactPacksOptions{
		VolumeID: immediateVolume, MaxInputPackBytes: 100 * 1024, TargetPackBytes: 16 * 1024 * 1024,
	})
	if err != nil || len(result.InputPackKeys) != packCount || tracking.maxInFlight.Load() != int64(compactDeleteConcurrency) {
		t.Fatalf("immediate CompactPacks = (inputs=%d, maxInFlight=%d, err=%v)", len(result.InputPackKeys), tracking.maxInFlight.Load(), err)
	}

	// 3. Context cancellation stops remaining covered-pack deletions.
	const cancelVolume = "vol-parallel-cancel"
	cancelCount := compactDeleteConcurrency * 3
	seedVolume(cancelVolume, cancelCount, true)
	cancelCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	tracking.totalDeletes.Store(0)
	var started atomic.Int64
	tracking.onDelete = func(callCtx context.Context, _ string) error {
		if started.Add(1) > 4 {
			cancel()
			return callCtx.Err()
		}
		return nil
	}
	_, err = store.CompactPacks(cancelCtx, CompactPacksOptions{
		VolumeID: cancelVolume, MaxInputPackBytes: 100 * 1024, TargetPackBytes: 1024 * 1024,
	})
	if !errors.Is(err, context.Canceled) || tracking.totalDeletes.Load() >= int64(cancelCount) {
		t.Fatalf("cancelled CompactPacks = (deletes=%d/%d, err=%v), want context.Canceled before all packs", tracking.totalDeletes.Load(), cancelCount, err)
	}
}

func TestCompactPacks_ColdRestartDeletesMaturedUnindexedInputs(t *testing.T) {
	ctx, baseTime := t.Context(), time.Date(2026, 12, 26, 10, 0, 0, 0, time.UTC)
	clock := &testManualClock{now: baseTime}
	backend := newTestMemoryBackend()
	backend.clock = clock
	const volumeID, gracePeriod = "vol-cold-restart", 15 * time.Minute
	at := func(seconds int) time.Time { return baseTime.Add(time.Duration(seconds) * time.Second) }
	options := CompactPacksOptions{
		VolumeID: volumeID, MaxInputPackBytes: 100 * 1024, TargetPackBytes: 1024 * 1024, DeleteGracePeriod: gracePeriod,
	}
	payloadAlpha, payloadBravo := []byte("cold-restart-alpha"), []byte("cold-restart-bravo")
	firstInput := putCompactTestPack(t, backend, PackKey(volumeID, at(1), at(1), "in1"), DefaultPackSlots, baseTime, payloadAlpha)
	secondInput := putCompactTestPack(t, backend, PackKey(volumeID, at(2), at(2), "in2"), DefaultPackSlots, baseTime, payloadBravo)

	newColdStore := func() *Store {
		store := NewStore(backend, DefaultLargeBlobThreshold)
		store.SetClock(clock)
		return store
	}
	initialStore := newColdStore()
	if err := initialStore.RefreshIndexes(ctx); err != nil {
		t.Fatalf("RefreshIndexes: %v", err)
	}
	compacted, err := initialStore.CompactPacks(ctx, options)
	if err != nil || compacted.OutputPackKey == "" {
		t.Fatalf("initial CompactPacks = (%+v, %v), want output pack", compacted, err)
	}
	hasObject := func(key string) bool {
		backend.mu.RLock()
		defer backend.mu.RUnlock()
		_, exists := backend.objects[key]
		return exists
	}

	// Before grace period elapses, a cold store (empty index) leaves all packs untouched.
	clock.now = baseTime.Add(gracePeriod - time.Second)
	if early, err := newColdStore().CompactPacks(ctx, options); err != nil || early.OutputPackKey != "" ||
		!hasObject(firstInput) || !hasObject(secondInput) || !hasObject(compacted.OutputPackKey) {
		t.Fatalf("early cold CompactPacks = (%+v, %v)", early, err)
	}

	// Once matured, a cold store deletes aged unindexed inputs while sparing a fresh upload.
	clock.now = baseTime.Add(gracePeriod)
	freshUpload := putCompactTestPack(t, backend, PackKey(volumeID, at(1), at(1), "fresh"), DefaultPackSlots, clock.now, payloadAlpha)
	if cleanup, err := newColdStore().CompactPacks(ctx, options); err != nil || cleanup.OutputPackKey != "" ||
		hasObject(firstInput) || hasObject(secondInput) || !hasObject(compacted.OutputPackKey) || !hasObject(freshUpload) {
		t.Fatalf("matured cold CompactPacks = (%+v, %v); packs first=%v second=%v out=%v fresh=%v",
			cleanup, err, hasObject(firstInput), hasObject(secondInput), hasObject(compacted.OutputPackKey), hasObject(freshUpload))
	}
	verifyStore := newColdStore()
	if !bytes.Equal(readBlobBytes(t, verifyStore, volumeID, sha256.Sum256(payloadAlpha), at(1).UnixNano()), payloadAlpha) ||
		!bytes.Equal(readBlobBytes(t, verifyStore, volumeID, sha256.Sum256(payloadBravo), at(2).UnixNano()), payloadBravo) {
		t.Fatalf("cold blob read mismatch after cleanup")
	}
}
