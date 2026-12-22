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
	"testing"
	"time"
)

func TestStoreVerifyBlobs(t *testing.T) {
	ctx := t.Context()
	backend := newTestMemoryBackend()
	store := NewStore(backend, DefaultLargeBlobThreshold)
	const volumeID = "vol-verify"
	packTime := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)

	firstPayload := bytes.Repeat([]byte("first-blob-"), 200)
	skippedPayload := bytes.Repeat([]byte("skipped-middle-"), 200)
	thirdPayload := bytes.Repeat([]byte("third-blob-"), 200)
	loosePayload := bytes.Repeat([]byte("loose-blob-"), 200)

	packKey := putCompactTestPack(t, backend, PackKey(volumeID, packTime, packTime, "p1"), 4, packTime, firstPayload, skippedPayload, thirdPayload)
	looseDigest := sha256.Sum256(loosePayload)
	encodedLoose, err := EncodeBlob(ctx, NewByteStreamFromBytes(loosePayload), true)
	if err != nil {
		t.Fatalf("EncodeBlob: %v", err)
	}
	defer func() { _ = encodedLoose.Close() }()
	looseStream, err := EncodeLooseBlob(encodedLoose)
	if err != nil {
		t.Fatalf("EncodeLooseBlob: %v", err)
	}
	defer func() { _ = looseStream.Close() }()
	if _, err := backend.PutObject(ctx, "", store.blobKey(looseDigest), looseStream); err != nil {
		t.Fatalf("PutObject(loose): %v", err)
	}

	firstDigest := sha256.Sum256(firstPayload)
	thirdDigest := sha256.Sum256(thirdPayload)
	missingDigest := sha256.Sum256([]byte("missing"))

	// Verify pack entries with an unrequested middle gap + standalone loose blob.
	clean, err := store.VerifyBlobs(ctx, volumeID, map[[32]byte]struct{}{
		firstDigest: {},
		thirdDigest: {},
		looseDigest: {},
	})
	if err != nil {
		t.Fatalf("VerifyBlobs(clean): %v", err)
	}
	wantBytes := int64(len(firstPayload) + len(thirdPayload) + len(loosePayload))
	if clean.BytesVerified != wantBytes || len(clean.DigestErrors) != 0 || len(clean.CorruptPacks) != 0 {
		t.Fatalf("VerifyBlobs(clean) = %+v, want bytes=%d and no errors", clean, wantBytes)
	}

	// Add a corrupt pack alongside the valid pack and query a missing digest too.
	corruptPackKey := PackKey(volumeID, packTime.Add(time.Minute), packTime.Add(time.Minute), "corrupt")
	if _, err := backend.PutObject(ctx, "", corruptPackKey, NewByteStreamFromBytes([]byte("not-a-valid-pack"))); err != nil {
		t.Fatalf("PutObject(corrupt pack): %v", err)
	}

	mixed, err := store.VerifyBlobs(ctx, volumeID, map[[32]byte]struct{}{
		firstDigest:   {},
		missingDigest: {},
	})
	if err != nil {
		t.Fatalf("VerifyBlobs(mixed): %v", err)
	}
	if mixed.BytesVerified != int64(len(firstPayload)) {
		t.Fatalf("BytesVerified = %d, want %d", mixed.BytesVerified, len(firstPayload))
	}
	if len(mixed.CorruptPacks) != 1 || mixed.CorruptPacks[0].PackKey != corruptPackKey {
		t.Fatalf("CorruptPacks = %+v, want [%s]", mixed.CorruptPacks, corruptPackKey)
	}
	if _, ok := mixed.DigestErrors[missingDigest]; !ok {
		t.Fatalf("expected missingDigest in DigestErrors, got %+v", mixed.DigestErrors)
	}

	// Corrupt one byte of the third entry inside packKey; first entry must still verify cleanly.
	packTable, _, err := store.loadPackTable(ctx, packKey)
	if err != nil {
		t.Fatalf("loadPackTable(%s): %v", packKey, err)
	}
	thirdEntry, found := packTable.Lookup(thirdDigest)
	if !found {
		t.Fatalf("thirdDigest not found in %s", packKey)
	}
	mutated := append([]byte(nil), backend.objects[packKey].data...)
	mutated[thirdEntry.DataOffset+thirdEntry.StoredLength-1] ^= 0xff
	if _, err := backend.PutObject(ctx, "", packKey, NewByteStreamFromBytes(mutated)); err != nil {
		t.Fatalf("PutObject(mutated %s): %v", packKey, err)
	}

	corruptEntryResult, err := store.VerifyBlobs(ctx, volumeID, map[[32]byte]struct{}{
		firstDigest: {},
		thirdDigest: {},
	})
	if err != nil {
		t.Fatalf("VerifyBlobs(corrupt entry): %v", err)
	}
	if corruptEntryResult.BytesVerified != int64(len(firstPayload)) {
		t.Fatalf("BytesVerified = %d, want %d (first entry intact)", corruptEntryResult.BytesVerified, len(firstPayload))
	}
	if entryErr, failed := corruptEntryResult.DigestErrors[thirdDigest]; !failed || entryErr.PackKey != packKey {
		t.Fatalf("DigestErrors[third] = (%+v, %v), want pack %s", entryErr, failed, packKey)
	}
}
