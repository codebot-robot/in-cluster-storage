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
	"sync"
	"sync/atomic"
	"testing"
)

type countingRefreshBackend struct {
	ObjectStorageBackend

	mu          sync.Mutex
	readsByKey  map[string]int
	listCalls   atomic.Int64
	totalReads  atomic.Int64
	inFlight    atomic.Int64
	maxInFlight atomic.Int64
	onGet       func(ctx context.Context, key string) error
}

func newCountingRefreshBackend(inner ObjectStorageBackend) *countingRefreshBackend {
	return &countingRefreshBackend{
		ObjectStorageBackend: inner,
		readsByKey:           make(map[string]int),
	}
}

func (b *countingRefreshBackend) ListObjects(ctx context.Context, volumeID, prefix string) ([]ObjectEntry, error) {
	b.listCalls.Add(1)
	return b.ObjectStorageBackend.ListObjects(ctx, volumeID, prefix)
}

func (b *countingRefreshBackend) GetObject(ctx context.Context, volumeID, key string, offset, length int64, writer io.Writer) error {
	current := b.inFlight.Add(1)
	for {
		previous := b.maxInFlight.Load()
		if current <= previous || b.maxInFlight.CompareAndSwap(previous, current) {
			break
		}
	}
	defer b.inFlight.Add(-1)

	b.totalReads.Add(1)
	b.mu.Lock()
	b.readsByKey[key]++
	hook := b.onGet
	b.mu.Unlock()

	if hook != nil {
		if err := hook(ctx, key); err != nil {
			return err
		}
	}
	return b.ObjectStorageBackend.GetObject(ctx, volumeID, key, offset, length, writer)
}

func seedPackForRefreshTest(t *testing.T, backend ObjectStorageBackend, key string, payload []byte, slots uint32) string {
	t.Helper()
	ctx := t.Context()
	encoded, err := EncodeBlob(ctx, NewByteStreamFromBytes(payload), false)
	if err != nil {
		t.Fatalf("EncodeBlob: %v", err)
	}
	packBytes, _, err := writePackfileWithSlotsForTest(t, []*EncodedBlob{encoded}, slots)
	if err != nil {
		t.Fatalf("writePackfileWithSlotsForTest: %v", err)
	}
	if _, err := backend.PutObject(ctx, "", key, NewByteStreamFromBytes(packBytes)); err != nil {
		t.Fatalf("PutObject %s: %v", key, err)
	}
	return fmt.Sprintf("%x", sha256.Sum256(payload))
}

func TestRefreshIndexes_RequestCountAndConcurrency(t *testing.T) {
	ctx := t.Context()
	memoryBackend := newTestMemoryBackend()

	defaultPackCount := refreshIndexConcurrency * 2
	defaultKeys := make([]string, defaultPackCount)
	var sampleDefaultSHA string
	sampleDefaultPayload := []byte("default-pack-payload-0")
	for i := range defaultPackCount {
		key := fmt.Sprintf("blobs/default-%03d-1.pack", i)
		payload := []byte(fmt.Sprintf("default-pack-payload-%d", i))
		sha := seedPackForRefreshTest(t, memoryBackend, key, payload, DefaultPackSlots)
		defaultKeys[i] = key
		if i == 0 {
			sampleDefaultSHA = sha
		}
	}

	oversizedKey := "blobs/oversized-1.pack"
	oversizedPayload := []byte("oversized-pack-payload")
	oversizedSHA := seedPackForRefreshTest(t, memoryBackend, oversizedKey, oversizedPayload, DefaultPackSlots+16)

	backend := newCountingRefreshBackend(memoryBackend)
	release := make(chan struct{})
	var releaseOnce sync.Once
	backend.onGet = func(ctx context.Context, _ string) error {
		if backend.inFlight.Load() >= int64(refreshIndexConcurrency) {
			releaseOnce.Do(func() { close(release) })
		}
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	store := NewStore(backend, 0)
	if err := store.RefreshIndexes(ctx); err != nil {
		t.Fatalf("RefreshIndexes: %v", err)
	}

	for _, key := range defaultKeys {
		if got := backend.readsByKey[key]; got != 1 {
			t.Errorf("default pack %s read count = %d, want 1", key, got)
		}
	}
	if got := backend.readsByKey[oversizedKey]; got != 2 {
		t.Errorf("oversized pack %s read count = %d, want 2", oversizedKey, got)
	}
	wantTotalReads := int64(defaultPackCount + 2)
	if got := backend.totalReads.Load(); got != wantTotalReads {
		t.Errorf("total table reads = %d, want %d", got, wantTotalReads)
	}
	if got := backend.maxInFlight.Load(); got != int64(refreshIndexConcurrency) {
		t.Errorf("max concurrent reads = %d, want %d", got, refreshIndexConcurrency)
	}

	for sha, want := range map[string][]byte{
		sampleDefaultSHA: sampleDefaultPayload,
		oversizedSHA:     oversizedPayload,
	} {
		stream, err := store.GetBlob(ctx, sha)
		if err != nil {
			t.Fatalf("GetBlob(%s): %v", sha, err)
		}
		got, readErr := io.ReadAll(stream)
		if closeErr := stream.Close(); closeErr != nil {
			t.Fatalf("stream.Close: %v", closeErr)
		}
		if readErr != nil {
			t.Fatalf("ReadAll: %v", readErr)
		}
		if !bytes.Equal(got, want) {
			t.Errorf("GetBlob(%s) = %q, want %q", sha, got, want)
		}
	}
}

func TestRefreshIndexes_ContextCancellation(t *testing.T) {
	memoryBackend := newTestMemoryBackend()

	packCount := refreshIndexConcurrency * 3
	keyToSHA := make(map[string]string, packCount)
	keyToPayload := make(map[string][]byte, packCount)
	for i := range packCount {
		key := fmt.Sprintf("blobs/cancel-%03d-1.pack", i)
		payload := []byte(fmt.Sprintf("cancel-pack-payload-%d", i))
		keyToSHA[key] = seedPackForRefreshTest(t, memoryBackend, key, payload, DefaultPackSlots)
		keyToPayload[key] = payload
	}

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	backend := newCountingRefreshBackend(memoryBackend)
	const allowedReads = 4
	var started atomic.Int64
	var allowedMu sync.Mutex
	var allowedKeys []string
	backend.onGet = func(callCtx context.Context, key string) error {
		if started.Add(1) > allowedReads {
			cancel()
			return callCtx.Err()
		}
		allowedMu.Lock()
		allowedKeys = append(allowedKeys, key)
		allowedMu.Unlock()
		return nil
	}

	store := NewStore(backend, 0)
	// Test the inner refresh worker pool directly: RefreshIndexes detaches its
	// context so one cancelling waiter does not abort a shared refresh.
	err := store.refreshIndexes(ctx)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("refreshIndexes error = %v, want context.Canceled", err)
	}
	if got := backend.totalReads.Load(); got >= int64(packCount) {
		t.Errorf("total reads = %d, expected refresh to stop before reading all %d packs", got, packCount)
	}
	if len(allowedKeys) != allowedReads {
		t.Fatalf("completed packs before cancellation = %d, want %d", len(allowedKeys), allowedReads)
	}

	backend.mu.Lock()
	backend.onGet = nil
	backend.mu.Unlock()
	backend.listCalls.Store(0)

	for _, key := range allowedKeys {
		stream, getErr := store.GetBlob(t.Context(), keyToSHA[key])
		if getErr != nil {
			t.Fatalf("GetBlob for completed pack %s failed: %v", key, getErr)
		}
		got, readErr := io.ReadAll(stream)
		if closeErr := stream.Close(); closeErr != nil {
			t.Fatalf("stream.Close: %v", closeErr)
		}
		if readErr != nil {
			t.Fatalf("ReadAll: %v", readErr)
		}
		if !bytes.Equal(got, keyToPayload[key]) {
			t.Errorf("GetBlob(%s) = %q, want %q", key, got, keyToPayload[key])
		}
	}
	if got := backend.listCalls.Load(); got != 0 {
		t.Errorf("ListObjects calls during reads of indexed packs = %d, want 0", got)
	}
}
