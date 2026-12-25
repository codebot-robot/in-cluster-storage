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
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestIncrementalPack(t *testing.T) {
	packPath := filepath.Join(t.TempDir(), "test.pack")
	pack, err := NewIncrementalPack(t.Context(), packPath, 2)
	if err != nil {
		t.Fatalf("NewIncrementalPack: %v", err)
	}
	defer pack.Close()

	if !pack.LastRead().IsZero() {
		t.Fatalf("expected initial LastRead to be zero, got %v", pack.LastRead())
	}
	uploadTime := time.Date(2026, 11, 21, 10, 0, 0, 0, time.UTC)
	pack.RecordRead(uploadTime)
	if !pack.LastRead().Equal(uploadTime) {
		t.Fatalf("expected LastRead %v, got %v", uploadTime, pack.LastRead())
	}

	c1, c2 := []byte("gamma"), []byte("alpha")
	for _, c := range [][]byte{c1, c2} {
		if _, err := pack.Append(t.Context(), c); err != nil {
			t.Fatalf("Append: %v", err)
		}
	}
	if entry, err := pack.Append(t.Context(), c1); err != nil || entry.SHA256 != sha256.Sum256(c1) {
		t.Fatalf("duplicate: got %v err %v", entry, err)
	}
	if _, err := pack.Append(t.Context(), []byte("overflow")); !errors.Is(err, ErrPackSlotsFull) {
		t.Fatalf("expected ErrPackSlotsFull, got: %v", err)
	}
	if pack.Count() != 2 || pack.ByteSize() == 0 || pack.Entries()[0].SHA256 != sha256.Sum256(c1) || pack.Seal(t.Context()) != nil {
		t.Fatalf("unexpected pack state or seal failed")
	}
	if err := pack.Sync(); err != nil {
		t.Fatalf("Sync: %v", err)
	}

	data, err := os.ReadFile(packPath)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	parsed, err := DecodePackTable(bytes.NewReader(data))
	if err != nil || len(parsed.Entries) != 2 || parsed.Entries[0].DataOffset < parsed.Entries[1].DataOffset {
		t.Fatalf("parsed pack: %v", err)
	}
	for _, c := range [][]byte{c1, c2} {
		entry, ok := parsed.Lookup(sha256.Sum256(c))
		s, err := parsed.DecodeBlob(t.Context(), bytes.NewReader(data[entry.DataOffset:]), entry)
		if !ok || err != nil {
			t.Fatalf("lookup/decode: ok=%v err=%v", ok, err)
		}
		got, rErr := io.ReadAll(s)
		if err := errors.Join(rErr, s.Close()); err != nil || !bytes.Equal(got, c) {
			t.Fatalf("mismatch: got %q, want %q, err: %v", got, c, err)
		}
	}
}

func TestOpenSealedIncrementalPack(t *testing.T) {
	ctx := t.Context()
	directory := t.TempDir()

	// Create an unsealed pack and verify OpenSealedIncrementalPack rejects it.
	unsealedPath := filepath.Join(directory, "unsealed.pack")
	unsealedPack, err := NewIncrementalPack(ctx, unsealedPath, 4)
	if err != nil {
		t.Fatalf("NewIncrementalPack(unsealed): %v", err)
	}
	payloadA := []byte("alpha-payload")
	payloadB := []byte("beta-payload")
	if _, err := unsealedPack.Append(ctx, payloadA); err != nil {
		t.Fatalf("Append(A): %v", err)
	}
	if _, err := unsealedPack.Append(ctx, payloadB); err != nil {
		t.Fatalf("Append(B): %v", err)
	}
	unsealedBytes, err := os.ReadFile(unsealedPath)
	if err != nil {
		t.Fatalf("ReadFile(unsealed): %v", err)
	}
	unsealedDigest := sha256.Sum256(unsealedBytes)
	if _, err := OpenSealedIncrementalPack(unsealedPath, hex.EncodeToString(unsealedDigest[:])); err == nil {
		t.Fatal("expected OpenSealedIncrementalPack to reject unsealed pack")
	}

	// Seal the pack, verify it opens cleanly and serves all blobs.
	if err := unsealedPack.Seal(ctx); err != nil {
		t.Fatalf("Seal: %v", err)
	}
	if err := unsealedPack.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	sealedBytes, err := os.ReadFile(unsealedPath)
	if err != nil {
		t.Fatalf("ReadFile(sealed): %v", err)
	}
	sealedDigest := sha256.Sum256(sealedBytes)
	expectedHash := hex.EncodeToString(sealedDigest[:])

	reopened, err := OpenSealedIncrementalPack(unsealedPath, expectedHash)
	if err != nil {
		t.Fatalf("OpenSealedIncrementalPack(valid): %v", err)
	}
	defer reopened.Close()
	if reopened.Count() != 2 || reopened.ByteSize() != int64(len(sealedBytes)) {
		t.Fatalf("reopened pack count=%d bytes=%d, want 2 and %d", reopened.Count(), reopened.ByteSize(), len(sealedBytes))
	}
	for _, want := range [][]byte{payloadA, payloadB} {
		entry, ok := reopened.Lookup(sha256.Sum256(want))
		if !ok {
			t.Fatalf("Lookup failed for %q", want)
		}
		stream, err := reopened.ReadBlob(ctx, entry)
		if err != nil {
			t.Fatalf("ReadBlob(%q): %v", want, err)
		}
		got, readErr := io.ReadAll(stream)
		if err := errors.Join(readErr, stream.Close()); err != nil || !bytes.Equal(got, want) {
			t.Fatalf("ReadBlob mismatch: got %q, want %q, err=%v", got, want, err)
		}
	}

	// Flip a byte in a copy and verify hash mismatch is rejected.
	tamperedPath := filepath.Join(directory, "tampered.pack")
	tamperedBytes := append([]byte(nil), sealedBytes...)
	tamperedBytes[len(tamperedBytes)-1] ^= 0xff
	if err := os.WriteFile(tamperedPath, tamperedBytes, 0644); err != nil {
		t.Fatalf("WriteFile(tampered): %v", err)
	}
	if _, err := OpenSealedIncrementalPack(tamperedPath, expectedHash); err == nil {
		t.Fatal("expected OpenSealedIncrementalPack to reject tampered pack")
	}
}

func TestParsePackFileName(t *testing.T) {
	timestamp := time.Unix(0, 1734567890123456789)
	hash := "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	fileName := PackFileName(timestamp, timestamp, hash)

	first, last, gotHash, ok := ParsePackFileName(fileName)
	if !ok || first != timestamp.UnixNano() || last != timestamp.UnixNano() || gotHash != hash {
		t.Fatalf("ParsePackFileName(%q) = (%d, %d, %q, %v), want (%d, %d, %q, true)",
			fileName, first, last, gotHash, ok, timestamp.UnixNano(), timestamp.UnixNano(), hash)
	}

	for _, invalid := range []string{
		"pack-0000000000000001.pack",
		"scratch.pack",
		"100-50-" + hash + ".pack",
		"100-200-.pack",
		"packs/vol/" + fileName,
		fileName + ".tmp",
	} {
		if _, _, _, ok := ParsePackFileName(invalid); ok {
			t.Fatalf("ParsePackFileName(%q) = ok, want false", invalid)
		}
	}
}

func TestRecoverUnsealedIncrementalPack(t *testing.T) {
	ctx := t.Context()

	writeUnsealed := func(t *testing.T, packPath string, slots uint32, seal bool, payloads ...[]byte) (int64, []BlobEntry) {
		t.Helper()
		pack, err := NewIncrementalPack(ctx, packPath, slots)
		if err != nil {
			t.Fatalf("NewIncrementalPack: %v", err)
		}
		entries := make([]BlobEntry, 0, len(payloads))
		for i, payload := range payloads {
			entry, err := pack.Append(ctx, payload)
			if err != nil {
				t.Fatalf("Append(%d): %v", i, err)
			}
			entries = append(entries, entry)
		}
		if seal {
			if err := pack.Seal(ctx); err != nil {
				t.Fatalf("Seal: %v", err)
			}
		}
		size := pack.ByteSize()
		if err := pack.Close(); err != nil {
			t.Fatalf("pack.Close: %v", err)
		}
		return size, entries
	}

	assertRecovered := func(t *testing.T, packPath string, wantSize int64, wantPayloads ...[]byte) {
		t.Helper()
		recovered, err := RecoverUnsealedIncrementalPack(ctx, packPath)
		if err != nil {
			t.Fatalf("RecoverUnsealedIncrementalPack: %v", err)
		}
		defer func() {
			if closeErr := recovered.Close(); closeErr != nil {
				t.Errorf("recovered.Close: %v", closeErr)
			}
		}()
		if recovered == nil || recovered.Count() != len(wantPayloads) || recovered.ByteSize() != wantSize {
			t.Fatalf("recovered = %v (count=%d size=%d), want count=%d size=%d", recovered, recovered.Count(), recovered.ByteSize(), len(wantPayloads), wantSize)
		}
		if err := recovered.Sync(); err != nil {
			t.Fatalf("Sync: %v", err)
		}
		if _, err := recovered.Append(ctx, []byte("after-seal")); err == nil {
			t.Fatal("expected Append on recovered pack to fail")
		}
		for _, want := range wantPayloads {
			entry, ok := recovered.Lookup(sha256.Sum256(want))
			if !ok {
				t.Fatalf("Lookup missing payload len=%d", len(want))
			}
			stream, err := recovered.ReadBlob(ctx, entry)
			if err != nil {
				t.Fatalf("ReadBlob: %v", err)
			}
			got, readErr := io.ReadAll(stream)
			if closeErr := stream.Close(); readErr != nil || closeErr != nil || !bytes.Equal(got, want) {
				t.Fatalf("ReadBlob mismatch: read=%v close=%v got=%d want=%d", readErr, closeErr, len(got), len(want))
			}
		}
		fileBytes, err := os.ReadFile(packPath)
		if err != nil {
			t.Fatalf("ReadFile: %v", err)
		}
		digest := sha256.Sum256(fileBytes)
		reopened, err := OpenSealedIncrementalPack(packPath, hex.EncodeToString(digest[:]))
		if err != nil {
			t.Fatalf("OpenSealedIncrementalPack: %v", err)
		}
		if err := reopened.Close(); err != nil {
			t.Fatalf("reopened.Close: %v", err)
		}
	}

	t.Run("torn payload tail", func(t *testing.T) {
		packPath := filepath.Join(t.TempDir(), "pack-torn-tail.pack")
		payloads := [][]byte{[]byte("raw-short"), bytes.Repeat([]byte("compressible-"), 256), {}}
		validSize, _ := writeUnsealed(t, packPath, 8, false, payloads...)
		file, err := os.OpenFile(packPath, os.O_WRONLY|os.O_APPEND, 0)
		if err != nil {
			t.Fatalf("OpenFile: %v", err)
		}
		if _, err := file.Write([]byte("partial-torn-tail")); err != nil {
			t.Fatalf("Write: %v", err)
		}
		if err := file.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		assertRecovered(t, packPath, validSize, payloads...)
	})

	t.Run("torn slot zeroes unused slots", func(t *testing.T) {
		packPath := filepath.Join(t.TempDir(), "pack-torn-slot.pack")
		payloadA, payloadB, payloadC := []byte("alpha"), []byte("beta"), []byte("truncated-gamma-payload")
		pack, err := NewIncrementalPack(ctx, packPath, 4)
		if err != nil {
			t.Fatalf("NewIncrementalPack: %v", err)
		}
		for _, payload := range [][]byte{payloadA, payloadB} {
			if _, err := pack.Append(ctx, payload); err != nil {
				t.Fatalf("Append: %v", err)
			}
		}
		sizeAfterB := pack.ByteSize()
		if _, err := pack.Append(ctx, payloadC); err != nil {
			t.Fatalf("Append(C): %v", err)
		}
		if err := pack.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		if err := os.Truncate(packPath, sizeAfterB+BlobItemHeaderSize+4); err != nil {
			t.Fatalf("Truncate: %v", err)
		}
		assertRecovered(t, packPath, sizeAfterB, payloadA, payloadB)

		raw, err := os.ReadFile(packPath)
		if err != nil {
			t.Fatalf("ReadFile: %v", err)
		}
		if !isAllZero(raw[PackV2HeaderSize+2*PackV2SlotSize : PackV2HeaderSize+4*PackV2SlotSize]) {
			t.Fatal("expected unused slots to be zeroed")
		}
	})

	t.Run("empty and torn-first return nil", func(t *testing.T) {
		emptyPath := filepath.Join(t.TempDir(), "empty.pack")
		writeUnsealed(t, emptyPath, 4, false)
		if recovered, err := RecoverUnsealedIncrementalPack(ctx, emptyPath); err != nil || recovered != nil {
			t.Fatalf("empty pack = (%v, %v), want (nil, nil)", recovered, err)
		}

		tornPath := filepath.Join(t.TempDir(), "torn-first.pack")
		_, entries := writeUnsealed(t, tornPath, 4, false, []byte("corrupt-only-entry"))
		raw, err := os.ReadFile(tornPath)
		if err != nil {
			t.Fatalf("ReadFile: %v", err)
		}
		raw[entries[0].DataOffset] ^= 0xff
		if err := os.WriteFile(tornPath, raw, 0644); err != nil {
			t.Fatalf("WriteFile: %v", err)
		}
		if recovered, err := RecoverUnsealedIncrementalPack(ctx, tornPath); err != nil || recovered != nil {
			t.Fatalf("torn-first pack = (%v, %v), want (nil, nil)", recovered, err)
		}
	})

	t.Run("already-sealed before rename", func(t *testing.T) {
		packPath := filepath.Join(t.TempDir(), "already-sealed.pack")
		payloads := [][]byte{[]byte("sealed-1"), []byte("sealed-2")}
		size, _ := writeUnsealed(t, packPath, 4, true, payloads...)
		assertRecovered(t, packPath, size, payloads...)
	})

	t.Run("rejects invalid headers", func(t *testing.T) {
		directory := t.TempDir()
		for name, content := range map[string][]byte{
			"zero.pack":  nil,
			"short.pack": []byte("OBJB"),
			"bad.pack":   bytes.Repeat([]byte("X"), 128),
		} {
			path := filepath.Join(directory, name)
			if err := os.WriteFile(path, content, 0644); err != nil {
				t.Fatalf("WriteFile(%s): %v", name, err)
			}
			if recovered, err := RecoverUnsealedIncrementalPack(ctx, path); err == nil {
				if recovered != nil {
					_ = recovered.Close()
				}
				t.Fatalf("RecoverUnsealedIncrementalPack(%s) succeeded, want error", name)
			}
		}
	})
}

func countOpenFDsInDir(directory string) (int, bool) {
	entries, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		return 0, false
	}
	prefix := filepath.Clean(directory) + string(filepath.Separator)
	openCount := 0
	for _, entry := range entries {
		if target, err := os.Readlink(filepath.Join("/proc/self/fd", entry.Name())); err == nil && strings.HasPrefix(target, prefix) {
			openCount++
		}
	}
	return openCount, true
}

func TestStore_BoundedOpenFDsForSealedLocalPacks(t *testing.T) {
	const (
		volumeID      = "vol-bounded-fds"
		packCount     = 520
		readerWorkers = 8
		maxAllowedFDs = 64
	)
	ctx := t.Context()
	packDirectory := t.TempDir()
	backend := &packCallCountingBackend{ObjectStorageBackend: newTestMemoryBackend()}
	store := NewStore(backend, DefaultLargeBlobThreshold)
	baseTime := time.Date(2026, 12, 25, 10, 0, 0, 0, time.UTC)

	type registeredPack struct {
		key, path string
		pack      *IncrementalPack
		digest    [32]byte
		payload   []byte
		packTime  time.Time
	}

	packs := make([]registeredPack, packCount)
	for i := range packCount {
		packTime := baseTime.Add(time.Duration(i) * time.Second)
		scratchPath := filepath.Join(packDirectory, fmt.Sprintf("pack-%04d.scratch", i))
		sealedPath := filepath.Join(packDirectory, fmt.Sprintf("pack-%04d.pack", i))
		payload := []byte(fmt.Sprintf("bounded-fd-payload-%04d", i))

		pack, err := NewIncrementalPack(ctx, scratchPath, 2)
		if err != nil {
			t.Fatalf("NewIncrementalPack(%d): %v", i, err)
		}
		entry, err := pack.Append(ctx, payload)
		if err == nil {
			err = pack.Seal(ctx)
		}
		if err == nil {
			err = pack.Rename(sealedPath)
		}
		if err != nil {
			t.Fatalf("prepare pack %d: %v", i, err)
		}
		packBytes, err := os.ReadFile(sealedPath)
		if err != nil {
			t.Fatalf("ReadFile(%d): %v", i, err)
		}
		packHash := sha256.Sum256(packBytes)
		packHashHex := hex.EncodeToString(packHash[:])
		packKey := PackKey(volumeID, packTime, packTime, packHashHex)
		if i%2 == 1 {
			// Exercise startup recovery path (OpenSealedIncrementalPack) for half the packs.
			if err := pack.Close(); err != nil {
				t.Fatalf("Close(%d): %v", i, err)
			}
			if pack, err = OpenSealedIncrementalPack(sealedPath, packHashHex); err != nil {
				t.Fatalf("OpenSealedIncrementalPack(%d): %v", i, err)
			}
		}
		if err := store.PutPackFile(ctx, packKey, NewByteStreamFromBytes(packBytes), pack.Entries(), pack); err != nil {
			t.Fatalf("PutPackFile(%d): %v", i, err)
		}
		t.Cleanup(func() {
			if closeErr := pack.Close(); closeErr != nil {
				t.Errorf("pack.Close(%d): %v", i, closeErr)
			}
		})
		packs[i] = registeredPack{key: packKey, path: sealedPath, pack: pack, digest: entry.SHA256, payload: payload, packTime: packTime}
	}

	assertOpenFDsZero := func(phase string) {
		t.Helper()
		if openFDs, supported := countOpenFDsInDir(packDirectory); supported && openFDs != 0 {
			t.Fatalf("open pack FDs %s = %d, want 0", phase, openFDs)
		}
	}
	for i, item := range packs {
		item.pack.mu.Lock()
		hasOpenFile := item.pack.file != nil
		item.pack.mu.Unlock()
		if hasOpenFile {
			t.Fatalf("sealed pack %d still holds an open *os.File", i)
		}
	}
	assertOpenFDsZero("after registering sealed packs")

	for i, item := range packs {
		stream, err := store.GetBlobByPackTime(ctx, volumeID, item.digest, item.packTime.UnixNano())
		if err != nil {
			t.Fatalf("GetBlobByPackTime(%d): %v", i, err)
		}
		data, readErr := io.ReadAll(stream)
		if closeErr := stream.Close(); readErr != nil || closeErr != nil || !bytes.Equal(data, item.payload) {
			t.Fatalf("read pack %d mismatch: readErr=%v closeErr=%v", i, readErr, closeErr)
		}
	}
	if backendGets := backend.getCalls.Load(); backendGets != 0 {
		t.Fatalf("backend GetObject calls during local reads = %d, want 0", backendGets)
	}
	assertOpenFDsZero("after sequential reads")

	stopMonitor := make(chan struct{})
	var peakOpenFDs atomic.Int64
	var monitorGroup sync.WaitGroup
	monitorGroup.Add(1)
	go func() {
		defer monitorGroup.Done()
		for {
			if openFDs, supported := countOpenFDsInDir(packDirectory); supported {
				for current := peakOpenFDs.Load(); int64(openFDs) > current && !peakOpenFDs.CompareAndSwap(current, int64(openFDs)); current = peakOpenFDs.Load() {
				}
			}
			select {
			case <-stopMonitor:
				return
			case <-time.After(time.Millisecond):
			}
		}
	}()

	readerErrors := make(chan error, readerWorkers)
	var readerGroup sync.WaitGroup
	for worker := range readerWorkers {
		readerGroup.Add(1)
		go func(workerID int) {
			defer readerGroup.Done()
			for round := range 2 {
				for offset := range packCount {
					index := (offset + workerID*73 + round*31) % packCount
					item := packs[index]
					stream, err := store.GetBlob(ctx, item.digest)
					if err != nil {
						readerErrors <- fmt.Errorf("GetBlob(%d): %w", index, err)
						return
					}
					data, readErr := io.ReadAll(stream)
					if closeErr := stream.Close(); readErr != nil || closeErr != nil || !bytes.Equal(data, item.payload) {
						readerErrors <- fmt.Errorf("GetBlob(%d) mismatch: read=%v close=%v", index, readErr, closeErr)
						return
					}
					if offset%20 == 0 {
						if _, _, ok := store.loadLocalPackTable(ctx, item.key); ok {
							if reader, finishStream, streamOK := store.openLocalPackStream(ctx, item.key, 0, PackV2HeaderSize); streamOK {
								_, copyErr := io.Copy(io.Discard, reader)
								if finishErr := finishStream(copyErr); finishErr != nil {
									readerErrors <- fmt.Errorf("openLocalPackStream(%d): %w", index, finishErr)
									return
								}
							}
						}
					}
				}
			}
		}(worker)
	}

	// Concurrently rename surviving even packs and evict odd packs.
	for i, item := range packs {
		if i%2 == 0 {
			if err := item.pack.Rename(filepath.Join(packDirectory, fmt.Sprintf("pack-%04d-renamed.pack", i))); err != nil {
				t.Errorf("concurrent Rename(%d): %v", i, err)
			}
			continue
		}
		store.UnregisterLocalPack(item.key)
		if err := errors.Join(item.pack.Close(), os.Remove(item.path)); err != nil {
			t.Errorf("concurrent evict(%d): %v", i, err)
		}
	}

	readerGroup.Wait()
	close(stopMonitor)
	monitorGroup.Wait()
	close(readerErrors)
	for readerErr := range readerErrors {
		t.Fatalf("concurrent reader failed: %v", readerErr)
	}
	if peak := peakOpenFDs.Load(); peak > maxAllowedFDs {
		t.Fatalf("peak open pack FDs during concurrent reads = %d, want <= %d", peak, maxAllowedFDs)
	}
	assertOpenFDsZero("after concurrent reads and evictions")
}

func TestIncrementalPack_AppendBlobRaw(t *testing.T) {
	ctx := t.Context()
	packPath := filepath.Join(t.TempDir(), "raw.pack")
	pack, err := NewIncrementalPack(ctx, packPath, 4)
	if err != nil {
		t.Fatalf("NewIncrementalPack: %v", err)
	}
	defer func() {
		if closeErr := pack.Close(); closeErr != nil {
			t.Errorf("pack.Close: %v", closeErr)
		}
	}()

	if _, err := pack.AppendBlob(nil); err == nil {
		t.Fatal("expected AppendBlob(nil) to fail")
	}

	payload := bytes.Repeat([]byte("A"), 64*1024)
	encoded, err := EncodeBlob(ctx, NewByteStreamFromBytes(payload), false)
	if err != nil {
		t.Fatalf("EncodeBlob: %v", err)
	}
	defer func() {
		if closeErr := encoded.Close(); closeErr != nil {
			t.Errorf("encoded.Close: %v", closeErr)
		}
	}()

	entry, err := pack.AppendBlob(encoded)
	if err != nil {
		t.Fatalf("AppendBlob: %v", err)
	}
	wantLength := uint32(len(payload))
	if entry.Encoding != EncodingRaw || entry.StoredLength != wantLength || entry.FinalLength != wantLength || entry.SHA256 != sha256.Sum256(payload) {
		t.Fatalf("unexpected raw entry: encoding=%d stored=%d final=%d", entry.Encoding, entry.StoredLength, entry.FinalLength)
	}
	duplicateEntry, err := pack.AppendBlob(encoded)
	if err != nil || duplicateEntry != entry || pack.Count() != 1 {
		t.Fatalf("duplicate AppendBlob: entry=%v count=%d err=%v", duplicateEntry, pack.Count(), err)
	}

	if err := pack.Seal(ctx); err != nil {
		t.Fatalf("Seal: %v", err)
	}
	rawPackBytes, err := os.ReadFile(packPath)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	parsed, err := DecodePackTable(bytes.NewReader(rawPackBytes))
	if err != nil || len(parsed.Entries) != 1 || parsed.Entries[0].Encoding != EncodingRaw {
		t.Fatalf("DecodePackTable: entries=%d err=%v", len(parsed.Entries), err)
	}
	stream, err := parsed.DecodeBlob(ctx, bytes.NewReader(rawPackBytes[parsed.Entries[0].DataOffset:]), parsed.Entries[0])
	if err != nil {
		t.Fatalf("DecodeBlob: %v", err)
	}
	decoded, readErr := io.ReadAll(stream)
	if closeErr := errors.Join(readErr, stream.Close()); closeErr != nil || !bytes.Equal(decoded, payload) {
		t.Fatalf("decoded mismatch: len=%d err=%v", len(decoded), closeErr)
	}
}

func TestIncrementalPack_AppendBlobs(t *testing.T) {
	ctx := t.Context()
	directory := t.TempDir()

	closeOnCleanup := func(closer io.Closer) {
		t.Cleanup(func() {
			if closeErr := closer.Close(); closeErr != nil {
				t.Errorf("close: %v", closeErr)
			}
		})
	}
	encode := func(data []byte, compress bool) *EncodedBlob {
		t.Helper()
		encoded, err := EncodeBlob(ctx, NewByteStreamFromBytes(data), compress)
		if err != nil {
			t.Fatalf("EncodeBlob: %v", err)
		}
		closeOnCleanup(encoded)
		return encoded
	}
	newPack := func(name string, slots uint32) (*IncrementalPack, string) {
		t.Helper()
		path := filepath.Join(directory, name)
		pack, err := NewIncrementalPack(ctx, path, slots)
		if err != nil {
			t.Fatalf("NewIncrementalPack(%s): %v", name, err)
		}
		closeOnCleanup(pack)
		return pack, path
	}
	readFile := func(path string) []byte {
		t.Helper()
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("ReadFile(%s): %v", path, err)
		}
		return data
	}
	assertRead := func(pack *IncrementalPack, entry BlobEntry, want []byte) {
		t.Helper()
		stream, err := pack.ReadBlob(ctx, entry)
		if err != nil {
			t.Fatalf("ReadBlob(%s): %v", entry.SHA256Hex(), err)
		}
		got, readErr := io.ReadAll(stream)
		if err := errors.Join(readErr, stream.Close()); err != nil || !bytes.Equal(got, want) {
			t.Fatalf("ReadBlob mismatch: got %d want %d err=%v", len(got), len(want), err)
		}
	}

	payloads := [][]byte{
		[]byte("existing-alpha"),
		bytes.Repeat([]byte("compressible-beta-"), 128),
		{},
		bytes.Repeat([]byte("raw-delta-"), 64),
		[]byte("overflow-epsilon"),
	}
	encoded := []*EncodedBlob{
		encode(payloads[0], false),
		encode(payloads[1], true),
		encode(payloads[2], false),
		encode(payloads[3], false),
		encode(payloads[4], false),
	}

	batchPack, batchPath := newPack("batch.pack", 4)
	if _, err := batchPack.AppendBlobs([]*EncodedBlob{nil}, 0); err == nil {
		t.Fatal("expected AppendBlobs with nil element to fail")
	}
	entry0, err := batchPack.AppendBlob(encoded[0])
	if err != nil {
		t.Fatalf("AppendBlob: %v", err)
	}
	entries, err := batchPack.AppendBlobs([]*EncodedBlob{encoded[0], encoded[1], encoded[2], encoded[1], encoded[3], encoded[4]}, 0)
	if err != nil || len(entries) != 5 || batchPack.Count() != 4 || entries[0] != entry0 || entries[1] != entries[3] {
		t.Fatalf("AppendBlobs = (%v, %v) count=%d, want 5 entries and count 4", entries, err, batchPack.Count())
	}
	if _, err := batchPack.AppendBlobs([]*EncodedBlob{encoded[4]}, 0); !errors.Is(err, ErrPackSlotsFull) {
		t.Fatalf("expected ErrPackSlotsFull, got %v", err)
	}
	if duplicateOnly, err := batchPack.AppendBlobs([]*EncodedBlob{encoded[0]}, 0); err != nil || len(duplicateOnly) != 1 || duplicateOnly[0] != entry0 {
		t.Fatalf("duplicate on full pack = (%v, %v), want [%v]", duplicateOnly, err, entry0)
	}

	singlePack, singlePath := newPack("single.pack", 4)
	for _, item := range encoded[:4] {
		if _, err := singlePack.AppendBlob(item); err != nil {
			t.Fatalf("single AppendBlob: %v", err)
		}
	}
	unsealedBatchBytes := readFile(batchPath)
	if !bytes.Equal(unsealedBatchBytes, readFile(singlePath)) {
		t.Fatal("unsealed pack bytes differ between AppendBlobs and AppendBlob")
	}

	for i, entry := range []BlobEntry{entries[0], entries[1], entries[2], entries[4]} {
		assertRead(batchPack, entry, payloads[i])
	}
	recoverPath := filepath.Join(directory, "recover.pack")
	if err := os.WriteFile(recoverPath, unsealedBatchBytes, 0644); err != nil {
		t.Fatalf("WriteFile(recover): %v", err)
	}
	recovered, err := RecoverUnsealedIncrementalPack(ctx, recoverPath)
	if err != nil || recovered == nil || recovered.Count() != 4 {
		t.Fatalf("RecoverUnsealedIncrementalPack = (%v, %v), want 4 entries", recovered, err)
	}
	closeOnCleanup(recovered)
	for i, want := range payloads[:4] {
		entry, ok := recovered.Lookup(sha256.Sum256(want))
		if !ok {
			t.Fatalf("recovered.Lookup missing payload %d", i)
		}
		assertRead(recovered, entry, want)
	}

	if err := errors.Join(batchPack.Seal(ctx), singlePack.Seal(ctx)); err != nil {
		t.Fatalf("Seal: %v", err)
	}
	if !bytes.Equal(readFile(batchPath), readFile(singlePath)) {
		t.Fatal("sealed pack bytes differ between AppendBlobs and AppendBlob")
	}

	cappedPack, _ := newPack("capped.pack", 4)
	byteLimit := cappedPack.ByteSize() + int64(BlobItemHeaderSize+len(payloads[3]))
	cappedEntries, err := cappedPack.AppendBlobs(encoded[3:], byteLimit)
	if err != nil || len(cappedEntries) != 1 || cappedEntries[0].SHA256 != encoded[3].SHA256 {
		t.Fatalf("capped AppendBlobs = (%v, %v), want 1 entry for payload 3", cappedEntries, err)
	}
}
