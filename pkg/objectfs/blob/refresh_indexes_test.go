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
	"iter"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gke-labs/in-cluster-storage/pkg/scoped"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	otelcodes "go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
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

func (b *countingRefreshBackend) ListObjects(ctx context.Context, volumeID, prefix string) iter.Seq2[ObjectEntry, error] {
	b.listCalls.Add(1)
	return b.ObjectStorageBackend.ListObjects(ctx, volumeID, prefix)
}

func (b *countingRefreshBackend) GetObject(ctx context.Context, volumeID, key string, offset, length int64, writer io.Writer) (ObjectVersion, error) {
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
			return ObjectVersion{}, err
		}
	}
	return b.ObjectStorageBackend.GetObject(ctx, volumeID, key, offset, length, writer)
}

func seedPackForRefreshTest(t *testing.T, backend ObjectStorageBackend, key string, payload []byte, slots uint32) [32]byte {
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
	return sha256.Sum256(payload)
}

func TestRefreshIndexes_RequestCountAndConcurrency(t *testing.T) {
	ctx := t.Context()
	memoryBackend := newTestMemoryBackend()

	defaultPackCount := refreshIndexConcurrency * 2
	defaultKeys := make([]string, defaultPackCount)
	var sampleDefaultSHA [32]byte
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

	for sha, want := range map[[32]byte][]byte{
		sampleDefaultSHA: sampleDefaultPayload,
		oversizedSHA:     oversizedPayload,
	} {
		stream, err := store.GetBlob(ctx, sha)
		if err != nil {
			t.Fatalf("GetBlob(%x): %v", sha, err)
		}
		got, readErr := io.ReadAll(stream)
		if closeErr := stream.Close(); closeErr != nil {
			t.Fatalf("stream.Close: %v", closeErr)
		}
		if readErr != nil {
			t.Fatalf("ReadAll: %v", readErr)
		}
		if !bytes.Equal(got, want) {
			t.Errorf("GetBlob(%x) = %q, want %q", sha, got, want)
		}
	}
}

func TestRefreshIndexes_ContextCancellation(t *testing.T) {
	memoryBackend := newTestMemoryBackend()

	packCount := refreshIndexConcurrency * 3
	keyToSHA := make(map[string][32]byte, packCount)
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

type failingListBackend struct {
	ObjectStorageBackend
	listErr error
}

func (b *failingListBackend) ListObjects(ctx context.Context, volumeID, prefix string) iter.Seq2[ObjectEntry, error] {
	return func(yield func(ObjectEntry, error) bool) {
		yield(ObjectEntry{}, b.listErr)
	}
}

func TestRefreshIndexes_Span(t *testing.T) {
	exporter := tracetest.NewInMemoryExporter()
	tracerProvider := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exporter))
	previousProvider := otel.GetTracerProvider()
	otel.SetTracerProvider(tracerProvider)
	t.Cleanup(func() {
		otel.SetTracerProvider(previousProvider)
		if err := tracerProvider.Shutdown(context.WithoutCancel(t.Context())); err != nil {
			t.Errorf("failed to shut down tracer provider: %v", err)
		}
	})

	ctx := t.Context()
	backend := newTestMemoryBackend()
	cacheDirectory := t.TempDir()

	// Seed pack 1 (2 blobs) and warm the local pack table cache with it.
	writerStore := NewStore(backend, 0)
	blobA := []byte("pack-one-blob-a")
	blobB := []byte("pack-one-blob-b")
	if err := writerStore.PutBlobs(ctx, "test-volume", writerStore.Now(), map[[32]byte]ByteStream{
		sha256.Sum256(blobA): NewByteStreamFromBytes(blobA),
		sha256.Sum256(blobB): NewByteStreamFromBytes(blobB),
	}); err != nil {
		t.Fatalf("PutBlobs pack 1: %v", err)
	}
	warmStore := NewStore(backend, 0)
	warmStore.SetPackTableCacheDirectory(cacheDirectory)
	if err := warmStore.RefreshIndexes(ctx); err != nil {
		t.Fatalf("warm RefreshIndexes: %v", err)
	}

	// Seed pack 2 (1 blob, uncached) and 1 standalone loose blob.
	blobC := []byte("pack-two-blob-c")
	if err := writerStore.PutBlobs(ctx, "test-volume", writerStore.Now(), map[[32]byte]ByteStream{
		sha256.Sum256(blobC): NewByteStreamFromBytes(blobC),
	}); err != nil {
		t.Fatalf("PutBlobs pack 2: %v", err)
	}
	looseStore := NewStore(backend, 1)
	loosePayload := []byte("standalone-loose-blob")
	if err := looseStore.PutBlobs(ctx, "test-volume", looseStore.Now(), map[[32]byte]ByteStream{
		sha256.Sum256(loosePayload): NewByteStreamFromBytes(loosePayload),
	}); err != nil {
		t.Fatalf("PutBlobs loose: %v", err)
	}

	exporter.Reset()

	store := NewStore(backend, 0)
	store.SetPackTableCacheDirectory(cacheDirectory)
	if err := store.RefreshIndexes(ctx); err != nil {
		t.Fatalf("RefreshIndexes: %v", err)
	}

	spans := exporter.GetSpans()
	if len(spans) != 1 {
		t.Fatalf("got %d spans, want 1", len(spans))
	}
	span := spans[0]
	if span.Name != spanRefreshIndexes {
		t.Fatalf("span name = %q, want %q", span.Name, spanRefreshIndexes)
	}
	if span.Status.Code != otelcodes.Unset {
		t.Fatalf("span status = %v (%q), want Unset", span.Status.Code, span.Status.Description)
	}

	wantAttributes := map[attribute.Key]int64{
		attributeRefreshObjectsListed:       3,
		attributeRefreshPacksListed:         2,
		attributeRefreshPackTablesFromCache: 1,
		attributeRefreshPackTablesFromStore: 1,
		attributeRefreshPacksIndexed:        2,
		attributeRefreshBlobsIndexed:        4,
	}
	attributes := attribute.NewSet(span.Attributes...)
	if attributes.Len() != len(wantAttributes) {
		t.Fatalf("attribute count = %d, want %d: %v", attributes.Len(), len(wantAttributes), span.Attributes)
	}
	for key, want := range wantAttributes {
		got, ok := attributes.Value(key)
		if !ok {
			t.Errorf("missing span attribute %q", key)
			continue
		}
		if got.AsInt64() != want {
			t.Errorf("span attribute %q = %d, want %d", key, got.AsInt64(), want)
		}
	}

	// Verify error status is recorded on failure via scoped.EndSpan.
	exporter.Reset()
	listErr := errors.New("backend list failure")
	failingStore := NewStore(&failingListBackend{ObjectStorageBackend: backend, listErr: listErr}, 0)
	err := failingStore.RefreshIndexes(ctx)
	if !errors.Is(err, listErr) {
		t.Fatalf("RefreshIndexes error = %v, want %v", err, listErr)
	}
	errorSpans := exporter.GetSpans()
	if len(errorSpans) != 1 {
		t.Fatalf("got %d error spans, want 1", len(errorSpans))
	}
	if errorSpans[0].Name != spanRefreshIndexes {
		t.Fatalf("error span name = %q, want %q", errorSpans[0].Name, spanRefreshIndexes)
	}
	if errorSpans[0].Status.Code != otelcodes.Error || errorSpans[0].Status.Description != err.Error() {
		t.Fatalf("error span status = %v (%q), want Error (%q)",
			errorSpans[0].Status.Code, errorSpans[0].Status.Description, err.Error())
	}
}

func TestGetBlobByPackTime(t *testing.T) {
	exporter := tracetest.NewInMemoryExporter()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exporter))
	previous := otel.GetTracerProvider()
	otel.SetTracerProvider(provider)
	t.Cleanup(func() {
		otel.SetTracerProvider(previous)
		if err := provider.Shutdown(context.WithoutCancel(t.Context())); err != nil {
			t.Errorf("shutdown tracer provider: %v", err)
		}
	})

	ctx := t.Context()
	backend := newTestMemoryBackend()
	const volumeID = "vol-range"
	shaHex := func(data []byte) string { return fmt.Sprintf("%x", sha256.Sum256(data)) }
	putPack := func(first, last time.Time, payloads ...[]byte) string {
		t.Helper()
		var encoded []*EncodedBlob
		for _, payload := range payloads {
			item, err := EncodeBlob(ctx, NewByteStreamFromBytes(payload), true)
			if err != nil {
				t.Fatalf("EncodeBlob: %v", err)
			}
			t.Cleanup(func() {
				if err := item.Close(); err != nil {
					t.Errorf("close encoded blob: %v", err)
				}
			})
			encoded = append(encoded, item)
		}
		packBytes, _, err := writePackfileForTest(t, encoded)
		if err != nil {
			t.Fatalf("writePackfileForTest: %v", err)
		}
		key := PackKey(volumeID, first, last, shaHex(packBytes))
		if _, err := backend.PutObject(ctx, "", key, NewByteStreamFromBytes(packBytes)); err != nil {
			t.Fatalf("PutObject: %v", err)
		}
		return key
	}
	assertRead := func(store *Store, digest [32]byte, packTime int64, want []byte, wantOutcome string) {
		t.Helper()
		exporter.Reset()
		spanCtx, span := scoped.StartSpan(ctx, "test.read")
		stream, err := store.GetBlobByPackTime(spanCtx, volumeID, digest, packTime)
		scoped.EndSpan(span, &err)
		if err != nil {
			t.Fatalf("GetBlobByPackTime(%x, %d): %v", digest, packTime, err)
		}
		got, readErr := io.ReadAll(stream)
		if closeErr := stream.Close(); readErr != nil || closeErr != nil || !bytes.Equal(got, want) {
			t.Fatalf("read=%v close=%v got=%q want=%q", readErr, closeErr, got, want)
		}
		var outcomes []string
		for _, event := range exporter.GetSpans()[len(exporter.GetSpans())-1].Events {
			if event.Name != eventBlobLookup {
				continue
			}
			attributes := attribute.NewSet(event.Attributes...)
			if value, ok := attributes.Value(attribute.Key(attributeLookupOutcome)); ok {
				outcomes = append(outcomes, value.AsString())
			}
		}
		if len(outcomes) != 1 || outcomes[0] != wantOutcome {
			t.Fatalf("lookup events = %v, want [%q]", outcomes, wantOutcome)
		}
	}

	t1 := time.Date(2026, 12, 14, 10, 0, 0, 0, time.UTC)
	t2, t3 := t1.Add(time.Minute), t1.Add(2*time.Minute)
	payload1, payload2, payload3 := []byte("blob-1"), []byte("blob-2"), []byte("blob-3")
	loose := bytes.Repeat([]byte("L"), 128)
	payload1Digest := sha256.Sum256(payload1)
	payload2Digest := sha256.Sum256(payload2)
	payload3Digest := sha256.Sum256(payload3)
	looseDigest := sha256.Sum256(loose)

	store := NewStore(backend, 64)
	store.SetPackTableCacheDirectory(t.TempDir())
	if err := store.PutBlobs(ctx, volumeID, t1, map[[32]byte]ByteStream{payload1Digest: NewByteStreamFromBytes(payload1)}); err != nil {
		t.Fatalf("PutBlobs t1: %v", err)
	}
	if err := store.PutBlobs(ctx, volumeID, t2, map[[32]byte]ByteStream{
		payload2Digest: NewByteStreamFromBytes(payload2),
		looseDigest:    NewByteStreamFromBytes(loose),
	}); err != nil {
		t.Fatalf("PutBlobs t2: %v", err)
	}

	// Range hit with in-memory map emptied for payload1's pack.
	store.mu.Lock()
	pack1Key := store.shaToLocation[payload1Digest].PackKey
	delete(store.shaToLocation, payload1Digest)
	delete(store.packIndexes, pack1Key)
	store.mu.Unlock()
	assertRead(store, payload1Digest, t1.UnixNano(), payload1, lookupOutcomeRange)

	// Stale time and loose blob miss the hint; zero time has no hint.
	assertRead(store, payload2Digest, t1.UnixNano(), payload2, lookupOutcomeHintMissed)
	assertRead(store, looseDigest, t2.UnixNano(), loose, lookupOutcomeHintMissed)
	assertRead(store, payload2Digest, 0, payload2, lookupOutcomeNoHint)

	// Re-list after compaction replaces pack1 with a wider range [t1-10s, t2].
	if err := store.RefreshIndexes(ctx); err != nil {
		t.Fatalf("RefreshIndexes: %v", err)
	}
	putPack(t1.Add(-10*time.Second), t2, payload1, payload2)
	if err := backend.DeleteObject(ctx, "", pack1Key); err != nil {
		t.Fatalf("DeleteObject: %v", err)
	}
	store.mu.Lock()
	clear(store.shaToLocation)
	clear(store.packIndexes)
	store.mu.Unlock()
	assertRead(store, payload1Digest, t1.UnixNano(), payload1, lookupOutcomeRelist)

	// Overlapping ranges: all packs containing t2 are checked on a cold store,
	// and tables loaded via per-volume listing stay in packIndexes.
	putPack(t2, t3, payload3)
	countingBackend := newCountingRefreshBackend(backend)
	coldStore := NewStore(countingBackend, DefaultLargeBlobThreshold)
	assertRead(coldStore, payload2Digest, t2.UnixNano(), payload2, lookupOutcomeRelist)
	assertRead(coldStore, payload3Digest, t2.UnixNano(), payload3, lookupOutcomeRange)
	readsBeforeRepeat := countingBackend.totalReads.Load()
	assertRead(coldStore, payload3Digest, t2.UnixNano(), payload3, lookupOutcomeRange)
	if got := countingBackend.totalReads.Load() - readsBeforeRepeat; got != 1 {
		t.Fatalf("repeat range read GetObject count = %d, want 1", got)
	}
	assertRead(coldStore, payload1Digest, 0, payload1, lookupOutcomeNoHint)

	// Corrupt candidate packs record span error events naming their pack keys
	// while another valid candidate serves the blob.
	badTableKey := PackKey(volumeID, t2.Add(-time.Second), t3, "badtable")
	if _, err := backend.PutObject(ctx, "", badTableKey, NewByteStreamFromBytes([]byte("not-a-pack"))); err != nil {
		t.Fatalf("PutObject bad table: %v", err)
	}
	badBlobKey := putPack(t2.Add(-time.Second), t3, payload3)
	backend.mu.Lock()
	corrupt := append([]byte(nil), backend.objects[badBlobKey].data...)
	corrupt[len(corrupt)-1] ^= 0xff
	backend.objects[badBlobKey] = testMemoryObject{data: corrupt, modTime: backend.objects[badBlobKey].modTime}
	backend.mu.Unlock()
	if err := coldStore.listVolumePacks(ctx, volumeID); err != nil {
		t.Fatalf("listVolumePacks: %v", err)
	}
	assertRead(coldStore, payload3Digest, t3.UnixNano(), payload3, lookupOutcomeRange)
	eventPacks := make(map[string]bool)
	for _, event := range exporter.GetSpans()[len(exporter.GetSpans())-1].Events {
		attributes := attribute.NewSet(event.Attributes...)
		if packValue, ok := attributes.Value(attribute.Key("pack")); ok {
			eventPacks[packValue.AsString()] = true
		}
	}
	if !eventPacks[badTableKey] || !eventPacks[badBlobKey] {
		t.Fatalf("span error events recorded packs %v, want %s and %s", eventPacks, badTableKey, badBlobKey)
	}
}
