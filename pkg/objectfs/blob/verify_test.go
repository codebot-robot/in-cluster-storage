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
	"encoding/binary"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/gke-labs/in-cluster-storage/pkg/crypto/aead"
)

func TestVerifyBlobs_PacksEncryptedLooseAndBypassCaches(t *testing.T) {
	ctx, backend := t.Context(), newTestMemoryBackend()
	store := NewStore(backend, 32)
	store.SetPackTableCacheDirectory(t.TempDir())
	const volumeID = "vol-verify"
	baseTime := time.Date(2026, 12, 22, 1, 0, 0, 0, time.UTC)

	if _, err := store.VerifyBlobs(ctx, "bad/vol", nil); !errors.Is(err, ErrInvalidVerifyOptions) {
		t.Fatalf("invalid volume err = %v, want ErrInvalidVerifyOptions", err)
	}
	if result, err := store.VerifyBlobs(ctx, volumeID, nil); err != nil || result.PacksChecked != 0 {
		t.Fatalf("empty digests = (%+v, %v), want zero result", result, err)
	}

	rawPacked := makeIncompressiblePayload(1, 20)
	compressedPacked := bytes.Repeat([]byte("packed-z"), 20)
	looseCompressed := bytes.Repeat([]byte("loose-z-"), 16)
	localOnly := []byte("staged-local-only")
	rawDigest, compressedDigest := sha256.Sum256(rawPacked), sha256.Sum256(compressedPacked)
	looseDigest, localDigest := sha256.Sum256(looseCompressed), sha256.Sum256(localOnly)
	missingDigest := sha256.Sum256([]byte("never-stored"))

	plainKey := putCompactTestPack(t, backend, PackKey(volumeID, baseTime, baseTime, "plain"), 8, baseTime, rawPacked, compressedPacked)
	if err := store.PutBlobs(ctx, volumeID, baseTime.Add(time.Second), map[[32]byte]ByteStream{looseDigest: NewByteStreamFromBytes(looseCompressed)}); err != nil {
		t.Fatalf("PutBlobs loose: %v", err)
	}
	resolver := newTestPackKeyResolver()
	resolver.setActive(volumeID, "dek-1", [aead.KeySize]byte{7, 8, 9})
	store.SetPackKeyResolver(resolver)
	encryptedPayload := bytes.Repeat([]byte("enc-blob"), 32)
	encryptedDigest := sha256.Sum256(encryptedPayload)
	if err := store.PutBlobs(ctx, volumeID, baseTime.Add(2*time.Second), map[[32]byte]ByteStream{encryptedDigest: NewByteStreamFromBytes(encryptedPayload)}); err != nil {
		t.Fatalf("PutBlobs encrypted: %v", err)
	}

	localPack, err := NewIncrementalPack(ctx, filepath.Join(t.TempDir(), "local.pack"), 4)
	if err != nil {
		t.Fatalf("NewIncrementalPack: %v", err)
	}
	defer func() {
		if closeErr := localPack.Close(); closeErr != nil {
			t.Errorf("close localPack: %v", closeErr)
		}
	}()
	if _, err := localPack.Append(ctx, localOnly); err != nil {
		t.Fatalf("localPack.Append: %v", err)
	}
	store.RegisterOpenLocalPack(PackKey(volumeID, baseTime.Add(3*time.Second), baseTime.Add(3*time.Second), "local"), localPack)
	if err := store.RefreshIndexes(ctx); err != nil {
		t.Fatalf("RefreshIndexes: %v", err)
	}

	result, err := store.VerifyBlobs(ctx, volumeID, map[[32]byte]struct{}{
		rawDigest: {}, compressedDigest: {}, looseDigest: {}, encryptedDigest: {}, localDigest: {}, missingDigest: {},
	})
	if err != nil {
		t.Fatalf("VerifyBlobs: %v", err)
	}
	wantBytes := int64(len(rawPacked) + len(compressedPacked) + len(looseCompressed) + len(encryptedPayload))
	if result.BlobsVerified != 4 || result.BytesVerified != wantBytes || len(result.MissingBlobs) != 2 || len(result.CorruptBlobs) != 0 || len(result.PackErrors) != 0 {
		t.Fatalf("unexpected result: %+v (want 4 verified, %d bytes, 2 missing)", result, wantBytes)
	}

	// Corrupt loose blob (trailing byte) and remote plain pack table (must bypass cache), and make DEK unavailable.
	backend.mu.Lock()
	looseKey := store.blobKey(looseDigest)
	backend.objects[looseKey] = testMemoryObject{data: append(append([]byte(nil), backend.objects[looseKey].data...), 'X')}
	backend.objects[plainKey] = testMemoryObject{data: []byte("corrupt-pack-header")}
	backend.mu.Unlock()
	resolver.mu.Lock()
	resolver.unavailable[volumeID] = true
	resolver.mu.Unlock()

	corrupt, err := store.VerifyBlobs(ctx, volumeID, map[[32]byte]struct{}{rawDigest: {}, encryptedDigest: {}, looseDigest: {}})
	if err != nil {
		t.Fatalf("VerifyBlobs after corruption: %v", err)
	}
	if len(corrupt.PackErrors) != 2 || len(corrupt.CorruptBlobs) != 1 || corrupt.CorruptBlobs[0].SHA256 != looseDigest || len(corrupt.MissingBlobs) != 2 {
		t.Fatalf("corrupt result = %+v, want 2 pack errors, 1 corrupt loose blob, 2 missing", corrupt)
	}
}

func TestVerifyBlobs_DuplicatePacksAndOverlappingEntries(t *testing.T) {
	ctx, backend := t.Context(), newTestMemoryBackend()
	store := NewStore(backend, DefaultLargeBlobThreshold)
	const volumeID = "vol-edge"
	baseTime := time.Date(2026, 12, 22, 2, 0, 0, 0, time.UTC)

	payloadA, payloadB := makeIncompressiblePayload(10, 64), makeIncompressiblePayload(11, 32)
	digestA, digestB := sha256.Sum256(payloadA), sha256.Sum256(payloadB)

	corruptPackKey := putCompactTestPack(t, backend, PackKey(volumeID, baseTime, baseTime, "01-corrupt"), 4, baseTime, payloadA)
	putCompactTestPack(t, backend, PackKey(volumeID, baseTime.Add(time.Second), baseTime.Add(time.Second), "02-valid"), 4, baseTime, payloadA)
	backend.mu.Lock()
	corruptData := append([]byte(nil), backend.objects[corruptPackKey].data...)
	corruptData[len(corruptData)-1] ^= 0xff
	backend.objects[corruptPackKey] = testMemoryObject{data: corruptData}
	backend.mu.Unlock()

	result, err := store.VerifyBlobs(ctx, volumeID, map[[32]byte]struct{}{digestA: {}})
	if err != nil {
		t.Fatalf("VerifyBlobs duplicate packs: %v", err)
	}
	if result.BlobsVerified != 1 || result.BytesVerified != int64(len(payloadA)) || len(result.MissingBlobs) != 0 || len(result.CorruptBlobs) != 1 || result.CorruptBlobs[0].ObjectKey != corruptPackKey {
		t.Fatalf("duplicate pack result = %+v, want 1 verified + 1 corrupt from %s", result, corruptPackKey)
	}

	// Build a pack where slot 0 extends past slot 1 (overlapping entries, max(end) > last.end).
	overlapBackend := newTestMemoryBackend()
	overlapKey := putCompactTestPack(t, overlapBackend, PackKey(volumeID, baseTime, baseTime, "overlap"), 4, baseTime, payloadA, payloadB)
	overlapBackend.mu.Lock()
	rawPack := append([]byte(nil), overlapBackend.objects[overlapKey].data...)
	start0 := binary.BigEndian.Uint32(rawPack[PackV2HeaderSize+32 : PackV2HeaderSize+36])
	binary.BigEndian.PutUint32(rawPack[PackV2HeaderSize+PackV2SlotSize+32:PackV2HeaderSize+PackV2SlotSize+36], start0+8)
	binary.BigEndian.PutUint32(rawPack[PackV2HeaderSize+PackV2SlotSize+36:PackV2HeaderSize+PackV2SlotSize+40], 16)
	overlapBackend.objects[overlapKey] = testMemoryObject{data: rawPack}
	overlapBackend.mu.Unlock()

	overlapResult, err := NewStore(overlapBackend, DefaultLargeBlobThreshold).VerifyBlobs(ctx, volumeID, map[[32]byte]struct{}{digestA: {}, digestB: {}})
	if err != nil {
		t.Fatalf("VerifyBlobs overlap: %v", err)
	}
	if len(overlapResult.PackErrors) != 1 || overlapResult.PackErrors[0].PackKey != overlapKey {
		t.Fatalf("PackErrors = %+v, want overlap error for %s", overlapResult.PackErrors, overlapKey)
	}
}
