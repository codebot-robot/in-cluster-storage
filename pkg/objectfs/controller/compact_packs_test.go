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

package controller

import (
	"bytes"
	"context"
	"iter"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	pb "github.com/gke-labs/in-cluster-storage/pkg/api/objectfs/v1alpha1"
	"github.com/gke-labs/in-cluster-storage/pkg/objectstore"
	"github.com/gke-labs/in-cluster-storage/pkg/scoped"
	walclient "github.com/gke-labs/in-cluster-storage/pkg/wal/client"
	otelcodes "go.opentelemetry.io/otel/codes"
)

func listVolumePackKeysForTest(t *testing.T, ctx context.Context, backend ObjectStorageBackend, volumeID string) []string {
	t.Helper()
	var keys []string
	for entry, err := range backend.ListObjects(ctx, "", "packs/"+volumeID+"/") {
		if err != nil {
			t.Fatalf("ListObjects packs/%s/ failed: %v", volumeID, err)
		}
		keys = append(keys, entry.Key)
	}
	return keys
}

func writeTwoSmallPacksForTest(t *testing.T, ctx context.Context, server *Server, volume *Volume, volumeID string) (uint64, []byte) {
	t.Helper()
	const chunkSize = 64 * 1024
	firstChunk := bytes.Repeat([]byte("A"), chunkSize)
	secondChunk := bytes.Repeat([]byte("B"), chunkSize)
	createResponse, err := testCreateFile(ctx, server, volumeID, "/compact.bin", 0644, nil, 0, 0)
	if err != nil || createResponse.GetError() != 0 {
		t.Fatalf("CreateFile failed: err=%v code=%d", err, createResponse.GetError())
	}
	inodeID := createResponse.GetAttr().GetInode().GetIno()
	for index, data := range [][]byte{firstChunk, secondChunk} {
		if _, _, _, err := volume.WriteFile(ctx, inodeID, int64(index*chunkSize), data); err != nil {
			t.Fatalf("WriteFile chunk %d failed: %v", index, err)
		}
		if err := volume.Fsync(ctx, inodeID); err != nil {
			t.Fatalf("Fsync chunk %d failed: %v", index, err)
		}
	}
	return inodeID, append(firstChunk, secondChunk...)
}

type failingPackListBackend struct {
	ObjectStorageBackend
	failPackList atomic.Bool
}

func (b *failingPackListBackend) ListObjects(ctx context.Context, volumeID, prefix string) iter.Seq2[objectstore.ObjectEntry, error] {
	if b.failPackList.Load() && strings.HasPrefix(prefix, "packs/") {
		return func(yield func(objectstore.ObjectEntry, error) bool) {
			yield(objectstore.ObjectEntry{}, objectstore.ErrUnavailable)
		}
	}
	return b.ObjectStorageBackend.ListObjects(ctx, volumeID, prefix)
}

type lostLeadershipStream struct {
	recordingStream
	lost atomic.Bool
}

func (s *lostLeadershipStream) LostLeadership() *walclient.NotLeaderError {
	if s.lost.Load() {
		return &walclient.NotLeaderError{WriterEpoch: 1, AcceptedEpoch: 2}
	}
	return nil
}

func TestBackgroundCompactPacks_TickerAndClose(t *testing.T) {
	watcher := watchSpans(t)
	ctx := t.Context()
	backend := NewMemoryBackend()
	clock := &testClock{now: time.Date(2026, 12, 21, 10, 0, 0, 0, time.UTC), step: time.Second}
	server := NewTestServer(t, backend,
		WithServerClock(clock),
		WithServerCompactInterval(15*time.Millisecond),
		WithServerCompactDeleteGracePeriod(0),
	)

	const volumeID = "vol-bg-compact"
	volume, err := server.getOrCreateVolume(ctx, volumeID)
	if err != nil {
		t.Fatalf("getOrCreateVolume(%s) failed: %v", volumeID, err)
	}
	inodeID, wantData := writeTwoSmallPacksForTest(t, ctx, server, volume, volumeID)

	deadline := time.Now().Add(5 * time.Second)
	for {
		keys := listVolumePackKeysForTest(t, ctx, backend, volumeID)
		if len(keys) == 1 {
			parts := strings.SplitN(keys[0][strings.LastIndex(keys[0], "/")+1:], "-", 3)
			if len(parts) == 3 && parts[0] != parts[1] {
				break
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for background compaction; packs = %v", keys)
		}
		time.Sleep(10 * time.Millisecond)
	}

	readResponse, err := server.ReadFile(ctx, &pb.ReadFileRequest{VolumeId: volumeID, Inode: inodeID, Size: int64(len(wantData))})
	if err != nil || readResponse.GetError() != 0 || !bytes.Equal(readResponse.GetData(), wantData) {
		t.Fatalf("ReadFile after compaction failed: err=%v code=%d len=%d", err, readResponse.GetError(), len(readResponse.GetData()))
	}

	if err := server.Close(); err != nil {
		t.Fatalf("server.Close failed: %v", err)
	}

	var sawSuccessSpan bool
	for _, span := range watcher.spansNamed(spanCompactPacks) {
		volumeAttribute, ok := findSpanAttribute(span.Attributes(), scoped.VolumeIDKey)
		if !ok || volumeAttribute.AsString() != volumeID {
			t.Fatalf("%s span volume = (%v, %v), want %q", spanCompactPacks, volumeAttribute, ok, volumeID)
		}
		if span.Status().Code == otelcodes.Unset {
			sawSuccessSpan = true
		} else if !strings.Contains(span.Status().Description, context.Canceled.Error()) {
			t.Fatalf("%s span unexpected error status: %q", spanCompactPacks, span.Status().Description)
		}
	}
	if !sawSuccessSpan {
		t.Fatalf("expected at least one successful %s span", spanCompactPacks)
	}

	stackBuffer := make([]byte, 1<<20)
	stackSize := runtime.Stack(stackBuffer, true)
	if strings.Contains(string(stackBuffer[:stackSize]), "compactPacksLoop") {
		t.Fatalf("compactPacksLoop still running after Server.Close")
	}
}

func TestBackgroundCompactPacks_EligibilityAndErrorRecovery(t *testing.T) {
	watcher := watchSpans(t)
	ctx := t.Context()
	backend := &failingPackListBackend{ObjectStorageBackend: NewMemoryBackend()}
	clock := &testClock{now: time.Date(2026, 12, 21, 11, 0, 0, 0, time.UTC), step: time.Second}
	lostStream := &lostLeadershipStream{}
	server := NewTestServer(t, backend,
		WithServerClock(clock),
		WithServerCompactInterval(0),
		WithServerCompactDeleteGracePeriod(0),
		WithServerStreamFactory(func(volumeID string) (walclient.Stream, error) {
			if volumeID == "vol-bg-lost" {
				return lostStream, nil
			}
			return &recordingStream{}, nil
		}),
	)

	const (
		activeVolumeID = "vol-bg-active"
		noneVolumeID   = "vol-bg-none"
		lostVolumeID   = "vol-bg-lost"
	)
	noneVolume, err := server.getOrCreateVolume(ctx, noneVolumeID)
	if err != nil {
		t.Fatalf("getOrCreateVolume(%s) failed: %v", noneVolumeID, err)
	}
	if err := noneVolume.PersistBlobDurability(ctx, pb.BlobDurability_BLOB_DURABILITY_NONE); err != nil {
		t.Fatalf("PersistBlobDurability(NONE) failed: %v", err)
	}
	if _, err := server.getOrCreateVolume(ctx, lostVolumeID); err != nil {
		t.Fatalf("getOrCreateVolume(%s) failed: %v", lostVolumeID, err)
	}
	lostStream.lost.Store(true)

	activeVolume, err := server.getOrCreateVolume(ctx, activeVolumeID)
	if err != nil {
		t.Fatalf("getOrCreateVolume(%s) failed: %v", activeVolumeID, err)
	}
	_, _ = writeTwoSmallPacksForTest(t, ctx, server, activeVolume, activeVolumeID)

	// Unloaded volume is skipped even if requested directly.
	server.compactVolumePacks(ctx, "vol-bg-deleted")

	// Transient object-store error records an Error span without failing the pass.
	backend.failPackList.Store(true)
	server.runCompactPacksPass(ctx)

	// Next pass after recovery compacts the eligible volume and skips NONE / lost-leadership volumes.
	backend.failPackList.Store(false)
	server.runCompactPacksPass(ctx)

	spans := watcher.spansNamed(spanCompactPacks)
	if len(spans) != 2 {
		t.Fatalf("got %d %s spans, want 2", len(spans), spanCompactPacks)
	}
	for index, wantCode := range []otelcodes.Code{otelcodes.Error, otelcodes.Unset} {
		volumeAttribute, ok := findSpanAttribute(spans[index].Attributes(), scoped.VolumeIDKey)
		if !ok || volumeAttribute.AsString() != activeVolumeID || spans[index].Status().Code != wantCode {
			t.Fatalf("span[%d] = (volume=%v ok=%v status=%v), want (%s, true, %v)", index, volumeAttribute, ok, spans[index].Status().Code, activeVolumeID, wantCode)
		}
	}
	if remaining := listVolumePackKeysForTest(t, ctx, backend, activeVolumeID); len(remaining) != 1 {
		t.Fatalf("packs/%s/ after recovery = %v, want 1 compacted pack", activeVolumeID, remaining)
	}
}
