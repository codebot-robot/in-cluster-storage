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
	"io"
	"math"
	"reflect"
	"sort"
	"testing"
	"time"
)

func noDeleteCheck(context.Context) (time.Time, error) {
	return time.Now().Add(time.Hour), nil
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
	} {
		if _, err := store.CompactPacks(ctx, invalid, noDeleteCheck); !errors.Is(err, ErrInvalidCompactOptions) {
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
		t.Helper()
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
		backend.objects[key] = testMemoryObject{data: packBytes}
		backend.mu.Unlock()
		return key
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
	result, err := store.CompactPacks(ctx, compactOptions, noDeleteCheck)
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
			stream, getErr := targetStore.GetBlobByPackTime(ctx, volumeID, hex.EncodeToString(sum[:]), item.packTime.UnixNano())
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
	streamA, err := store.GetBlob(ctx, hex.EncodeToString(sumA[:]))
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
		if repeat, err := store.CompactPacks(ctx, compactOptions, noDeleteCheck); err != nil || repeat.OutputPackKey != "" || repeat.BytesWritten != 0 || repeat.BytesRead != 0 {
			t.Fatalf("CompactPacks pass %d = (%+v, %v), want no-op", pass, repeat, err)
		}
	}

	// A pack not yet recorded in the store must not be taken for cleanup or
	// merging; once recorded, cleanup removes it and a small output may be
	// merged with a new neighbour on a later pass.
	unindexedDuplicateKey := putPack(PackKey(volumeID, at(1), at(1), "unindexed-duplicate"), DefaultPackSlots, payloadOther)
	pack4Key := putPack(PackKey(volumeID, at(10), at(10), "p4"), DefaultPackSlots, payloadE)
	if unindexed, err := store.CompactPacks(ctx, compactOptions, noDeleteCheck); err != nil || unindexed.OutputPackKey != "" {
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
	merged, err := store.CompactPacks(ctx, compactOptions, noDeleteCheck)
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
