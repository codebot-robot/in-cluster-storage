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
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"maps"
	"math"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"
)

func TestCompactPacks(t *testing.T) {
	ctx := t.Context()
	backend := newTestMemoryBackend()
	store := NewStore(backend, DefaultLargeBlobThreshold)

	for _, invalid := range []CompactPacksOptions{
		{MaxInputPackBytes: 0, TargetPackBytes: 1024},
		{MaxInputPackBytes: 100 * 1024, TargetPackBytes: 100 * 1024},
		{MaxInputPackBytes: 100 * 1024, TargetPackBytes: 50 * 1024},
		{MaxInputPackBytes: 1, TargetPackBytes: math.MaxUint32},
		{MaxInputPackBytes: 1 << 31, TargetPackBytes: (1 << 31) + 1},
	} {
		if _, err := store.CompactPacks(ctx, invalid); !errors.Is(err, ErrInvalidCompactOptions) {
			t.Fatalf("CompactPacks(%+v) error = %v, want ErrInvalidCompactOptions", invalid, err)
		}
	}

	payloadA := []byte("alpha-payload")
	payloadB := bytes.Repeat([]byte("compressible-bravo-"), 64)
	payloadC := []byte("charlie-payload")
	payloadD := []byte("delta-payload")
	payloadLarge := bytes.Repeat([]byte("oversized-"), 256)
	payloadV1 := []byte("v1-only-payload")

	putPack := func(key string, modified time.Time, slots uint32, payloads ...[]byte) {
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
		backend.objects[key] = testMemoryObject{data: packBytes, modTime: modified}
		backend.mu.Unlock()
	}

	baseTime := time.Date(2026, 12, 13, 1, 0, 0, 0, time.UTC)
	encodedV1, err := EncodeBlob(ctx, NewByteStreamFromBytes(payloadV1), true)
	if err != nil {
		t.Fatalf("EncodeBlob v1: %v", err)
	}
	var v1Buffer bytes.Buffer
	if _, err := WritePackfileV1(&v1Buffer, []*EncodedBlob{encodedV1}); err != nil {
		t.Fatalf("WritePackfileV1: %v", err)
	}
	backend.mu.Lock()
	backend.objects["blobs/v1-oldest-1.pack"] = testMemoryObject{data: v1Buffer.Bytes(), modTime: baseTime.Add(-2 * time.Second)}
	backend.mu.Unlock()

	putPack("blobs/z-first-2.pack", baseTime, DefaultPackSlots, payloadA, payloadB)
	putPack("blobs/m-second-2.pack", baseTime.Add(time.Second), DefaultPackSlots, payloadB, payloadC)
	putPack("blobs/a-third-1.pack", baseTime.Add(time.Second), DefaultPackSlots, payloadD)
	putPack("blobs/large-1.pack", baseTime.Add(-time.Second), DefaultPackSlots*4, payloadLarge)

	if err := store.RefreshIndexes(ctx); err != nil {
		t.Fatalf("RefreshIndexes: %v", err)
	}
	store.mu.RLock()
	wantPackIndexes := maps.Clone(store.packIndexes)
	wantSHAToLocation := maps.Clone(store.shaToLocation)
	wantLocalPacks := maps.Clone(store.localPacks)
	store.mu.RUnlock()

	result, err := store.CompactPacks(ctx, CompactPacksOptions{
		MaxInputPackBytes: 100 * 1024,
		TargetPackBytes:   1024 * 1024,
	})
	if err != nil {
		t.Fatalf("CompactPacks: %v", err)
	}

	store.mu.RLock()
	gotPackIndexes := maps.Clone(store.packIndexes)
	gotSHAToLocation := maps.Clone(store.shaToLocation)
	gotLocalPacks := maps.Clone(store.localPacks)
	store.mu.RUnlock()
	if !reflect.DeepEqual(gotPackIndexes, wantPackIndexes) ||
		!reflect.DeepEqual(gotSHAToLocation, wantSHAToLocation) ||
		!reflect.DeepEqual(gotLocalPacks, wantLocalPacks) {
		t.Fatalf("CompactPacks modified Store in-memory index")
	}

	wantInputs := []string{"blobs/z-first-2.pack", "blobs/a-third-1.pack", "blobs/m-second-2.pack"}
	if !reflect.DeepEqual(result.InputPackKeys, wantInputs) {
		t.Fatalf("InputPackKeys = %v, want %v", result.InputPackKeys, wantInputs)
	}
	if !strings.HasPrefix(result.OutputPackKey, "blobs/") || !strings.HasSuffix(result.OutputPackKey, ".pack") {
		t.Fatalf("OutputPackKey = %q, want blobs/*.pack", result.OutputPackKey)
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
		sha256.Sum256(payloadD),
		sha256.Sum256(payloadC),
	}
	for i, wantSHA := range wantOrder {
		if storedOrder[i].SHA256 != wantSHA {
			t.Fatalf("stored entry %d SHA256 = %x, want %x", i, storedOrder[i].SHA256, wantSHA)
		}
	}

	for _, inputKey := range wantInputs {
		backend.mu.Lock()
		_, exists := backend.objects[inputKey]
		delete(backend.objects, inputKey)
		backend.mu.Unlock()
		if !exists {
			t.Fatalf("input pack %s was removed by compaction", inputKey)
		}
	}

	freshStore := NewStore(backend, DefaultLargeBlobThreshold)
	for _, wantPayload := range [][]byte{payloadA, payloadB, payloadC, payloadD} {
		sum := sha256.Sum256(wantPayload)
		stream, getErr := freshStore.GetBlob(ctx, hex.EncodeToString(sum[:]))
		if getErr != nil {
			t.Fatalf("freshStore.GetBlob: %v", getErr)
		}
		gotPayload, readErr := io.ReadAll(stream)
		closeErr := stream.Close()
		if readErr != nil || closeErr != nil {
			t.Fatalf("read/close blob: read=%v close=%v", readErr, closeErr)
		}
		if !bytes.Equal(gotPayload, wantPayload) {
			t.Fatalf("blob content mismatch: got %d bytes, want %d bytes", len(gotPayload), len(wantPayload))
		}
	}
}
