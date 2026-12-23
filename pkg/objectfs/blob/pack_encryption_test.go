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
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/gke-labs/in-cluster-storage/pkg/crypto/aead"
)

type testPackKeyResolver struct {
	mu             sync.Mutex
	activeByVolume map[string]string
	keysByVolume   map[string]map[string][aead.KeySize]byte
	bytesByVolume  map[string]int64
	unavailable    map[string]bool
}

func newTestPackKeyResolver() *testPackKeyResolver {
	return &testPackKeyResolver{
		activeByVolume: make(map[string]string),
		keysByVolume:   make(map[string]map[string][aead.KeySize]byte),
		bytesByVolume:  make(map[string]int64),
		unavailable:    make(map[string]bool),
	}
}

func (r *testPackKeyResolver) setActive(volumeID, keyID string, key [aead.KeySize]byte) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.activeByVolume[volumeID] = keyID
	if r.keysByVolume[volumeID] == nil {
		r.keysByVolume[volumeID] = make(map[string][aead.KeySize]byte)
	}
	r.keysByVolume[volumeID][keyID] = key
}

func (r *testPackKeyResolver) ActiveDEK(_ context.Context, volumeID string) (string, [aead.KeySize]byte, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.unavailable[volumeID] {
		return "", [aead.KeySize]byte{}, ErrKeyUnavailable
	}
	keyID := r.activeByVolume[volumeID]
	if keyID == "" {
		return "", [aead.KeySize]byte{}, nil
	}
	return keyID, r.keysByVolume[volumeID][keyID], nil
}

func (r *testPackKeyResolver) ResolveDEK(_ context.Context, volumeID, keyID string) ([aead.KeySize]byte, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.unavailable[volumeID] {
		return [aead.KeySize]byte{}, ErrKeyUnavailable
	}
	key, ok := r.keysByVolume[volumeID][keyID]
	if !ok {
		return [aead.KeySize]byte{}, fmt.Errorf("unknown dek %q for volume %q", keyID, volumeID)
	}
	return key, nil
}

func (r *testPackKeyResolver) RecordDEKBytes(_ context.Context, volumeID string, written int64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.bytesByVolume[volumeID] += written
}

type recordedGetRange struct {
	offset int64
	length int64
}

type rangeRecordingBackend struct {
	ObjectStorageBackend
	mu   sync.Mutex
	gets []recordedGetRange
}

func (b *rangeRecordingBackend) GetObject(ctx context.Context, volumeID, key string, offset, length int64, writer io.Writer) (ObjectVersion, error) {
	b.mu.Lock()
	b.gets = append(b.gets, recordedGetRange{offset: offset, length: length})
	b.mu.Unlock()
	return b.ObjectStorageBackend.GetObject(ctx, volumeID, key, offset, length, writer)
}

func makeIncompressiblePayload(seed uint64, length int) []byte {
	output := make([]byte, length)
	var block [sha256.Size]byte
	for offset := 0; offset < length; offset += sha256.Size {
		binary.BigEndian.PutUint64(block[:8], seed)
		binary.BigEndian.PutUint64(block[8:16], uint64(offset))
		sum := sha256.Sum256(block[:])
		copy(output[offset:], sum[:])
	}
	return output
}

func readBackendObject(t *testing.T, backend ObjectStorageBackend, key string) []byte {
	t.Helper()
	var buffer bytes.Buffer
	if _, err := backend.GetObject(t.Context(), "", key, 0, 0, &buffer); err != nil {
		t.Fatalf("GetObject(%s): %v", key, err)
	}
	return buffer.Bytes()
}

func readBlobBytes(t *testing.T, store *Store, volumeID string, digest [32]byte, packTimeNano int64) []byte {
	t.Helper()
	stream, err := store.GetBlobByPackTime(t.Context(), volumeID, digest, packTimeNano)
	if err != nil {
		t.Fatalf("GetBlobByPackTime(%s, %x): %v", volumeID, digest, err)
	}
	data, readErr := io.ReadAll(stream)
	if closeErr := stream.Close(); readErr != nil || closeErr != nil {
		t.Fatalf("read blob: read=%v close=%v", readErr, closeErr)
	}
	return data
}

func TestStore_EncryptedPackUploadRangedReadAndFailClosed(t *testing.T) {
	ctx := t.Context()
	rawBackend := newTestMemoryBackend()
	recordingBackend := &rangeRecordingBackend{ObjectStorageBackend: rawBackend}
	resolver := newTestPackKeyResolver()
	const volumeID = "vol-encrypted"
	resolver.setActive(volumeID, "dek-00000001-aabbccdd", [aead.KeySize]byte{0x11, 0x22, 0x33})

	// Low largeThreshold verifies blobs larger than largeThreshold still go into the encrypted pack.
	store := NewStore(recordingBackend, 32*1024)
	store.SetPackKeyResolver(resolver)
	cacheDirectory := t.TempDir()
	store.SetPackTableCacheDirectory(cacheDirectory)

	const blobCount = 6
	payloads := make(map[[32]byte][]byte, blobCount)
	inputs := make(map[[32]byte]ByteStream, blobCount)
	var orderedDigests [][32]byte
	for index := range blobCount {
		payload := makeIncompressiblePayload(uint64(index+1), 60*1024)
		marker := fmt.Sprintf("SECRET-BLOB-MARKER-%02d", index)
		copy(payload[:len(marker)], marker)
		digest := sha256.Sum256(payload)
		payloads[digest] = payload
		inputs[digest] = NewByteStreamFromBytes(payload)
		orderedDigests = append(orderedDigests, digest)
	}

	packTime := time.Date(2026, 12, 21, 10, 0, 0, 0, time.UTC)
	if err := store.PutBlobs(ctx, volumeID, packTime, inputs); err != nil {
		t.Fatalf("PutBlobs: %v", err)
	}
	for entry, err := range rawBackend.ListObjects(ctx, "", "blobs/") {
		t.Fatalf("expected no plaintext loose blobs for encrypted volume, found %s (err=%v)", entry.Key, err)
	}

	var packKey string
	var packCipherSize int64
	for entry, err := range rawBackend.ListObjects(ctx, "", "packs/"+volumeID+"/") {
		if err != nil {
			t.Fatalf("ListObjects: %v", err)
		}
		packKey, packCipherSize = entry.Key, entry.Size
	}
	rawBytes := readBackendObject(t, rawBackend, packKey)
	header, err := aead.ParseHeader(rawBytes[:aead.HeaderSize])
	if err != nil || header.KeyID != "dek-00000001-aabbccdd" {
		t.Fatalf("ParseHeader = (%+v, %v), want key_id dek-00000001-aabbccdd", header, err)
	}
	for index := range blobCount {
		if bytes.Contains(rawBytes, fmt.Appendf(nil, "SECRET-BLOB-MARKER-%02d", index)) {
			t.Fatalf("raw packfile leaked plaintext marker %d", index)
		}
	}
	if plaintextSize, err := aead.PlaintextSize(packCipherSize, header.ChunkSize); err != nil || plaintextSize != resolver.bytesByVolume[volumeID] {
		t.Fatalf("PlaintextSize(%d) = (%d, %v), want %d", packCipherSize, plaintextSize, err, resolver.bytesByVolume[volumeID])
	}

	// Cold store reads one blob via bounded range reads and does not cache the encrypted table on disk.
	coldStore := NewStore(recordingBackend, 32*1024)
	coldStore.SetPackKeyResolver(resolver)
	coldStore.SetPackTableCacheDirectory(cacheDirectory)
	recordingBackend.mu.Lock()
	recordingBackend.gets = nil
	recordingBackend.mu.Unlock()

	targetDigest := orderedDigests[4]
	if got := readBlobBytes(t, coldStore, volumeID, targetDigest, packTime.UnixNano()); !bytes.Equal(got, payloads[targetDigest]) {
		t.Fatal("decrypted blob mismatch")
	}
	if entries, err := os.ReadDir(cacheDirectory); err == nil && len(entries) != 0 {
		t.Fatalf("expected encrypted pack table not cached on disk, found %d entries", len(entries))
	}
	recordingBackend.mu.Lock()
	gets := append([]recordedGetRange(nil), recordingBackend.gets...)
	recordingBackend.mu.Unlock()
	if len(gets) != 2 {
		t.Fatalf("expected 2 ranged GetObject calls (table + blob slice), got %d: %+v", len(gets), gets)
	}
	for _, get := range gets {
		if get.length <= 0 || get.length >= packCipherSize {
			t.Fatalf("expected bounded ranged GetObject (< %d bytes), got %+v", packCipherSize, get)
		}
	}

	// Missing resolver (even with shared cache dir), wrong DEK, wrong AAD, and tampered ciphertext fail.
	unconfiguredStore := NewStore(rawBackend, 32*1024)
	unconfiguredStore.SetPackTableCacheDirectory(cacheDirectory)
	if _, err := unconfiguredStore.GetBlobByPackTime(ctx, volumeID, targetDigest, packTime.UnixNano()); err == nil {
		t.Fatal("expected error reading encrypted pack without PackKeyResolver")
	}

	wrongResolver := newTestPackKeyResolver()
	wrongResolver.setActive(volumeID, "dek-00000001-aabbccdd", [aead.KeySize]byte{0x99})
	wrongStore := NewStore(rawBackend, 32*1024)
	wrongStore.SetPackKeyResolver(wrongResolver)
	if _, err := wrongStore.GetBlobByPackTime(ctx, volumeID, targetDigest, packTime.UnixNano()); err == nil {
		t.Fatal("expected error reading encrypted pack with wrong DEK")
	}

	swappedKey := PackKey(volumeID, packTime.Add(time.Second), packTime.Add(time.Second), "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
	if _, err := rawBackend.PutObject(ctx, "", swappedKey, NewByteStreamFromBytes(rawBytes)); err != nil {
		t.Fatalf("copy ciphertext under swapped key: %v", err)
	}
	if _, _, err := coldStore.loadPackTable(ctx, swappedKey); err == nil {
		t.Fatal("expected AAD authentication failure under swapped packKey")
	}

	tampered := append([]byte(nil), rawBytes...)
	tampered[len(tampered)-1] ^= 0xff
	if _, err := rawBackend.PutObject(ctx, "", packKey, NewByteStreamFromBytes(tampered)); err != nil {
		t.Fatalf("write tampered pack: %v", err)
	}
	tamperedStore := NewStore(rawBackend, 32*1024)
	tamperedStore.SetPackKeyResolver(resolver)
	tamperDetected := false
	for _, digest := range orderedDigests {
		stream, err := tamperedStore.GetBlobByPackTime(ctx, volumeID, digest, packTime.UnixNano())
		if err != nil {
			tamperDetected = true
			break
		}
		_ = stream.Close()
	}
	if !tamperDetected {
		t.Fatal("expected GCM authentication failure on tampered ciphertext")
	}
}

func TestStore_EncryptedPackLargeTableAndCoexistence(t *testing.T) {
	ctx := t.Context()
	rawBackend := newTestMemoryBackend()
	resolver := newTestPackKeyResolver()
	resolver.setActive("vol-enc", "dek-00000001-11111111", [aead.KeySize]byte{0x31})

	store := NewStore(rawBackend, 4*1024*1024)
	store.SetPackKeyResolver(resolver)

	// 1500 entries produce a 72,032-byte pack v2 table (> 64 KiB single AEAD chunk).
	const entryCount = 1500
	inputs := make(map[[32]byte]ByteStream, entryCount)
	var sampleDigest [32]byte
	var samplePayload []byte
	for index := range entryCount {
		payload := fmt.Appendf(nil, "large-table-entry-%04d", index)
		digest := sha256.Sum256(payload)
		inputs[digest] = NewByteStreamFromBytes(payload)
		if index == entryCount-1 {
			sampleDigest, samplePayload = digest, payload
		}
	}
	now := time.Date(2026, 12, 21, 11, 0, 0, 0, time.UTC)
	if err := store.PutBlobs(ctx, "vol-enc", now, inputs); err != nil {
		t.Fatalf("PutBlobs(vol-enc): %v", err)
	}
	plainPayload := []byte("PLAINTEXT-VOLUME-DATA")
	plainDigest := sha256.Sum256(plainPayload)
	if err := store.PutBlobs(ctx, "vol-plain", now, map[[32]byte]ByteStream{plainDigest: NewByteStreamFromBytes(plainPayload)}); err != nil {
		t.Fatalf("PutBlobs(vol-plain): %v", err)
	}

	var encryptedPackKey string
	for entry, err := range rawBackend.ListObjects(ctx, "", "packs/vol-enc/") {
		if err != nil {
			t.Fatalf("ListObjects: %v", err)
		}
		encryptedPackKey = entry.Key
	}

	// RefreshIndexes skips volumes with ErrKeyUnavailable without failing.
	resolver.mu.Lock()
	resolver.unavailable["vol-enc"] = true
	resolver.mu.Unlock()
	coldStore := NewStore(rawBackend, 4*1024*1024)
	coldStore.SetPackKeyResolver(resolver)
	if err := coldStore.RefreshIndexes(ctx); err != nil {
		t.Fatalf("RefreshIndexes: %v", err)
	}
	if _, _, err := coldStore.loadPackTable(ctx, encryptedPackKey); !errors.Is(err, ErrKeyUnavailable) {
		t.Fatalf("loadPackTable(unavailable) = %v, want ErrKeyUnavailable", err)
	}

	resolver.mu.Lock()
	resolver.unavailable["vol-enc"] = false
	resolver.mu.Unlock()
	if got := readBlobBytes(t, coldStore, "vol-enc", sampleDigest, now.UnixNano()); !bytes.Equal(got, samplePayload) {
		t.Fatalf("large-table blob mismatch")
	}
	if got := readBlobBytes(t, coldStore, "vol-plain", plainDigest, now.UnixNano()); !bytes.Equal(got, plainPayload) {
		t.Fatalf("plaintext coexistence blob mismatch")
	}
}

func TestStore_EncryptedPackCompactionAndGC(t *testing.T) {
	ctx := t.Context()
	rawBackend := newTestMemoryBackend()
	resolver := newTestPackKeyResolver()
	const volumeID = "vol-compact-gc"
	resolver.setActive(volumeID, "dek-00000001-00000001", [aead.KeySize]byte{0x01})

	now := time.Date(2026, 12, 21, 12, 0, 0, 0, time.UTC)
	store := NewStore(rawBackend, 4*1024*1024)
	store.SetPackKeyResolver(resolver)
	store.SetClock(fixedClock{now: now.Add(time.Hour)})

	livePayload := makeIncompressiblePayload(101, 40*1024)
	deadPayload := makeIncompressiblePayload(102, 160*1024)
	liveDigest := sha256.Sum256(livePayload)
	deadDigest := sha256.Sum256(deadPayload)

	if err := store.PutBlobs(ctx, volumeID, now, map[[32]byte]ByteStream{liveDigest: NewByteStreamFromBytes(livePayload)}); err != nil {
		t.Fatalf("PutBlobs pack1: %v", err)
	}
	resolver.setActive(volumeID, "dek-00000002-00000002", [aead.KeySize]byte{0x02})
	if err := store.PutBlobs(ctx, volumeID, now.Add(time.Minute), map[[32]byte]ByteStream{deadDigest: NewByteStreamFromBytes(deadPayload)}); err != nil {
		t.Fatalf("PutBlobs pack2: %v", err)
	}

	// Compaction merges packs from dek-1 and dek-2 into a single pack encrypted under dek-3.
	resolver.setActive(volumeID, "dek-00000003-00000003", [aead.KeySize]byte{0x03})
	compactResult, err := store.CompactPacks(ctx, CompactPacksOptions{
		VolumeID:          volumeID,
		MaxInputPackBytes: 1024 * 1024,
		TargetPackBytes:   4 * 1024 * 1024,
		DeleteGracePeriod: 0,
	})
	if err != nil || len(compactResult.InputPackKeys) != 2 || compactResult.OutputPackKey == "" {
		t.Fatalf("CompactPacks = (%+v, %v)", compactResult, err)
	}
	header, err := aead.ParseHeader(readBackendObject(t, rawBackend, compactResult.OutputPackKey)[:aead.HeaderSize])
	if err != nil || header.KeyID != "dek-00000003-00000003" {
		t.Fatalf("compacted pack header = (%+v, %v), want dek-00000003-00000003", header, err)
	}

	// GC rewrites the partially dead compacted pack onto dek-4 and reclaims dead bytes.
	resolver.setActive(volumeID, "dek-00000004-00000004", [aead.KeySize]byte{0x04})
	garbageCollectResult, err := store.GarbageCollectPacks(ctx, GarbageCollectPacksOptions{
		VolumeID:         volumeID,
		LiveBlobs:        map[[32]byte]struct{}{liveDigest: {}},
		GracePeriod:      time.Minute,
		RewriteThreshold: 0.5,
	})
	if err != nil || garbageCollectResult.RewrittenPacks != 1 || garbageCollectResult.ReclaimableBytes <= 0 {
		t.Fatalf("GarbageCollectPacks = (%+v, %v)", garbageCollectResult, err)
	}

	var remainingKey string
	for entry, err := range rawBackend.ListObjects(ctx, "", "packs/"+volumeID+"/") {
		if err != nil {
			t.Fatalf("ListObjects: %v", err)
		}
		remainingKey = entry.Key
	}
	header, err = aead.ParseHeader(readBackendObject(t, rawBackend, remainingKey)[:aead.HeaderSize])
	if err != nil || header.KeyID != "dek-00000004-00000004" {
		t.Fatalf("GC rewritten pack header = (%+v, %v), want dek-00000004-00000004", header, err)
	}

	coldStore := NewStore(rawBackend, 4*1024*1024)
	coldStore.SetPackKeyResolver(resolver)
	if got := readBlobBytes(t, coldStore, volumeID, liveDigest, now.UnixNano()); !bytes.Equal(got, livePayload) {
		t.Fatal("live blob mismatch after compaction and GC")
	}

	// Empty LiveBlobs reclaims packs even when volume keys are unavailable (soft-deleted volume).
	resolver.mu.Lock()
	resolver.unavailable[volumeID] = true
	resolver.mu.Unlock()
	reclaimAll, err := store.GarbageCollectPacks(ctx, GarbageCollectPacksOptions{VolumeID: volumeID, GracePeriod: 0})
	if err != nil || len(reclaimAll.DeletedPackKeys) != 1 {
		t.Fatalf("GarbageCollectPacks(reclaim all) = (%+v, %v)", reclaimAll, err)
	}
}
