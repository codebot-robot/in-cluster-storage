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
	"fmt"
	"io"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	pb "github.com/gke-labs/in-cluster-storage/pkg/api/objectfs/v1alpha1"
	"github.com/gke-labs/in-cluster-storage/pkg/objectfs/blob"
	"github.com/gke-labs/in-cluster-storage/pkg/scoped"
	walclient "github.com/gke-labs/in-cluster-storage/pkg/wal/client"
	"go.opentelemetry.io/otel/attribute"
	otelcodes "go.opentelemetry.io/otel/codes"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func writeAndSyncFileForGCTest(t *testing.T, ctx context.Context, server *Server, volume *Volume, volumeID, filePath string, data []byte) uint64 {
	t.Helper()
	createResponse, err := testCreateFile(ctx, server, volumeID, filePath, 0644, nil, 0, 0)
	if err != nil || createResponse.GetError() != 0 {
		t.Fatalf("CreateFile(%s) failed: err=%v errno=%d", filePath, err, createResponse.GetError())
	}
	inodeID := createResponse.GetAttr().GetInode().GetIno()
	if _, _, _, err := volume.WriteFile(ctx, inodeID, 0, data); err != nil {
		t.Fatalf("WriteFile(%s) failed: %v", filePath, err)
	}
	if err := volume.Fsync(ctx, inodeID); err != nil {
		t.Fatalf("Fsync(%s) failed: %v", filePath, err)
	}
	if releaseResponse, err := server.Release(ctx, &pb.ReleaseRequest{
		VolumeId: volumeID,
		Inode:    inodeID,
		Fh:       createResponse.GetFh(),
	}); err != nil || releaseResponse.GetError() != 0 {
		t.Fatalf("Release(%s) failed: err=%v errno=%d", filePath, err, releaseResponse.GetError())
	}
	return inodeID
}

func TestGarbageCollectVolume_LiveSnapshotsGraceAndErrors(t *testing.T) {
	watcher := watchSpans(t)
	ctx := t.Context()
	backend := NewMemoryBackend()
	clock := &testClock{now: time.Date(2026, 12, 21, 10, 0, 0, 0, time.UTC), step: time.Second}
	server := NewTestServer(t, backend,
		WithServerClock(clock),
		WithServerCompactInterval(0),
	)

	const volumeID = "vol-gc-live"
	volume, err := server.getOrCreateVolume(ctx, volumeID)
	if err != nil {
		t.Fatalf("getOrCreateVolume(%s) failed: %v", volumeID, err)
	}

	// Pack 1: file that will be unlinked without any snapshot (reclaimable).
	deadData := bytes.Repeat([]byte("D"), 64*1024)
	_ = writeAndSyncFileForGCTest(t, ctx, server, volume, volumeID, "/dead.bin", deadData)
	packsAfterDead := listVolumePackKeysForTest(t, ctx, backend, volumeID)
	if len(packsAfterDead) != 1 {
		t.Fatalf("expected 1 pack after dead.bin, got %v", packsAfterDead)
	}
	deadPackKey := packsAfterDead[0]
	if unlinkResponse, err := testUnlink(ctx, server, volumeID, "/dead.bin"); err != nil || unlinkResponse.GetError() != 0 {
		t.Fatalf("Unlink(/dead.bin) failed: err=%v errno=%d", err, unlinkResponse.GetError())
	}

	// Pack 2: file captured in a retained snapshot, then unlinked (must be preserved).
	snapshotData := bytes.Repeat([]byte("S"), 64*1024)
	_ = writeAndSyncFileForGCTest(t, ctx, server, volume, volumeID, "/snap.bin", snapshotData)
	if _, err := server.CreateSnapshot(ctx, &pb.CreateSnapshotRequest{VolumeId: volumeID, Name: "retained-snap"}); err != nil {
		t.Fatalf("CreateSnapshot failed: %v", err)
	}
	if unlinkResponse, err := testUnlink(ctx, server, volumeID, "/snap.bin"); err != nil || unlinkResponse.GetError() != 0 {
		t.Fatalf("Unlink(/snap.bin) failed: err=%v errno=%d", err, unlinkResponse.GetError())
	}

	// Pack 3: live file in current metadata index (must be preserved).
	liveData := bytes.Repeat([]byte("L"), 64*1024)
	liveInode := writeAndSyncFileForGCTest(t, ctx, server, volume, volumeID, "/live.bin", liveData)

	// Advance clock by 20 minutes so packs 1-3 age past the 15-minute grace period,
	// then write Pack 4 (unlinked inside the grace period, must be skipped).
	clock.mu.Lock()
	clock.now = clock.now.Add(20 * time.Minute)
	clock.mu.Unlock()

	recentData := bytes.Repeat([]byte("R"), 64*1024)
	_ = writeAndSyncFileForGCTest(t, ctx, server, volume, volumeID, "/recent.bin", recentData)
	if unlinkResponse, err := testUnlink(ctx, server, volumeID, "/recent.bin"); err != nil || unlinkResponse.GetError() != 0 {
		t.Fatalf("Unlink(/recent.bin) failed: err=%v errno=%d", err, unlinkResponse.GetError())
	}

	allPacksBefore := listVolumePackKeysForTest(t, ctx, backend, volumeID)
	if len(allPacksBefore) != 4 {
		t.Fatalf("expected 4 packs before GC, got %v", allPacksBefore)
	}

	// 1. Default dry-run (apply=false, default 15m grace period) reports only deadPackKey.
	dryResponse, err := server.GarbageCollectVolume(ctx, &pb.GarbageCollectVolumeRequest{VolumeId: volumeID})
	if err != nil {
		t.Fatalf("GarbageCollectVolume dry-run failed: %v", err)
	}
	if dryResponse.GetApplied() {
		t.Fatalf("expected dry-run applied=false")
	}
	if dryResponse.GetPacksScanned() != 4 || dryResponse.GetPacksSkippedGrace() != 1 || dryResponse.GetPacksRetained() != 2 {
		t.Fatalf("dry-run counts = scanned:%d skipped:%d retained:%d, want 4/1/2",
			dryResponse.GetPacksScanned(), dryResponse.GetPacksSkippedGrace(), dryResponse.GetPacksRetained())
	}
	if !slices.Equal(dryResponse.GetCandidatePackKeys(), []string{deadPackKey}) || len(dryResponse.GetDeletedPackKeys()) != 0 {
		t.Fatalf("dry-run packs = candidates:%v deleted:%v, want [%s] / []",
			dryResponse.GetCandidatePackKeys(), dryResponse.GetDeletedPackKeys(), deadPackKey)
	}
	if dryResponse.GetReclaimableBytes() <= 0 || dryResponse.GetDeletedBytes() != 0 {
		t.Fatalf("dry-run bytes = reclaimable:%d deleted:%d, want >0 / 0",
			dryResponse.GetReclaimableBytes(), dryResponse.GetDeletedBytes())
	}
	if len(listVolumePackKeysForTest(t, ctx, backend, volumeID)) != 4 {
		t.Fatalf("dry-run unexpectedly deleted packs")
	}

	// Verify OTel span carries scoped.VolumeID.
	gcSpans := watcher.spansNamed(spanGarbageCollectVolume)
	if len(gcSpans) == 0 {
		t.Fatalf("expected %s span", spanGarbageCollectVolume)
	}
	volumeAttribute, ok := findSpanAttribute(gcSpans[len(gcSpans)-1].Attributes(), scoped.VolumeIDKey)
	if !ok || volumeAttribute.AsString() != volumeID {
		t.Fatalf("span volume attribute = (%v, %v), want %q", volumeAttribute, ok, volumeID)
	}

	// 2. Apply deletes only deadPackKey; live, snapshot-referenced, and grace-period packs survive.
	applyResponse, err := server.GarbageCollectVolume(ctx, &pb.GarbageCollectVolumeRequest{
		VolumeId: volumeID,
		Apply:    true,
	})
	if err != nil {
		t.Fatalf("GarbageCollectVolume apply failed: %v", err)
	}
	if !applyResponse.GetApplied() || !slices.Equal(applyResponse.GetDeletedPackKeys(), []string{deadPackKey}) {
		t.Fatalf("apply response = applied:%v deleted:%v, want true / [%s]",
			applyResponse.GetApplied(), applyResponse.GetDeletedPackKeys(), deadPackKey)
	}
	if applyResponse.GetDeletedBytes() != dryResponse.GetReclaimableBytes() {
		t.Fatalf("apply deleted bytes = %d, want %d", applyResponse.GetDeletedBytes(), dryResponse.GetReclaimableBytes())
	}
	packsAfterApply := listVolumePackKeysForTest(t, ctx, backend, volumeID)
	if len(packsAfterApply) != 3 || slices.Contains(packsAfterApply, deadPackKey) {
		t.Fatalf("packs after apply = %v, expected 3 packs without %s", packsAfterApply, deadPackKey)
	}

	// Live file remains readable after GC.
	readResponse, err := server.ReadFile(ctx, &pb.ReadFileRequest{VolumeId: volumeID, Inode: liveInode, Size: int64(len(liveData))})
	if err != nil || readResponse.GetError() != 0 || !bytes.Equal(readResponse.GetData(), liveData) {
		t.Fatalf("ReadFile(/live.bin) after GC failed: err=%v errno=%d len=%d", err, readResponse.GetError(), len(readResponse.GetData()))
	}

	// 3. Corrupting a retained snapshot must fail GC safely without deleting any remaining packs.
	snapshotPrefix := "streams/" + volume.StreamID().String() + "/snapshots/"
	var snapshotKey string
	for entry, listErr := range backend.ListObjects(ctx, "", snapshotPrefix) {
		if listErr != nil {
			t.Fatalf("ListObjects(%s) failed: %v", snapshotPrefix, listErr)
		}
		snapshotKey = entry.Key
	}
	if snapshotKey == "" {
		t.Fatalf("expected retained snapshot object under %s", snapshotPrefix)
	}
	if err := backend.DeleteObject(ctx, "", snapshotKey); err != nil {
		t.Fatalf("DeleteObject(%s) failed: %v", snapshotKey, err)
	}
	if _, err := server.GarbageCollectVolume(ctx, &pb.GarbageCollectVolumeRequest{
		VolumeId:           volumeID,
		Apply:              true,
		GracePeriodSeconds: proto.Int64(0),
	}); err == nil {
		t.Fatalf("expected GarbageCollectVolume to fail when retained snapshot is missing")
	}
	if len(listVolumePackKeysForTest(t, ctx, backend, volumeID)) != 3 {
		t.Fatalf("expected failed GC not to delete any packs")
	}
}

func TestGarbageCollectVolume_SoftDeletedVolume(t *testing.T) {
	ctx := t.Context()
	backend := NewMemoryBackend()
	clock := &testClock{now: time.Date(2026, 12, 21, 14, 0, 0, 0, time.UTC), step: time.Second}
	server := NewTestServer(t, backend,
		WithServerClock(clock),
		WithServerCompactInterval(0),
	)

	const volumeID = "vol-gc-deleted"
	volume, err := server.getOrCreateVolume(ctx, volumeID)
	if err != nil {
		t.Fatalf("getOrCreateVolume(%s) failed: %v", volumeID, err)
	}
	_ = writeAndSyncFileForGCTest(t, ctx, server, volume, volumeID, "/data.bin", bytes.Repeat([]byte("X"), 64*1024))
	if len(listVolumePackKeysForTest(t, ctx, backend, volumeID)) != 1 {
		t.Fatalf("expected 1 pack before soft delete")
	}

	if _, err := server.DeleteVolume(ctx, &pb.DeleteVolumeRequest{VolumeId: volumeID}); err != nil {
		t.Fatalf("DeleteVolume failed: %v", err)
	}

	// Within grace period: soft-deleted volume must not be reclaimed yet.
	if _, err := server.GarbageCollectVolume(ctx, &pb.GarbageCollectVolumeRequest{
		VolumeId:           volumeID,
		Apply:              true,
		GracePeriodSeconds: proto.Int64(900),
	}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("expected FailedPrecondition within grace period, got %v", err)
	}
	if len(listVolumePackKeysForTest(t, ctx, backend, volumeID)) != 1 {
		t.Fatalf("pack was deleted before grace period elapsed")
	}

	// Advance clock past grace period: all packs under packs/<volumeID>/ are reclaimed.
	clock.mu.Lock()
	clock.now = clock.now.Add(20 * time.Minute)
	clock.mu.Unlock()

	response, err := server.GarbageCollectVolume(ctx, &pb.GarbageCollectVolumeRequest{
		VolumeId:           volumeID,
		Apply:              true,
		GracePeriodSeconds: proto.Int64(900),
	})
	if err != nil {
		t.Fatalf("GarbageCollectVolume on soft-deleted volume failed: %v", err)
	}
	if len(response.GetDeletedPackKeys()) != 1 || response.GetDeletedBytes() <= 0 {
		t.Fatalf("expected 1 deleted pack with positive bytes, got keys=%v bytes=%d", response.GetDeletedPackKeys(), response.GetDeletedBytes())
	}
	if remaining := listVolumePackKeysForTest(t, ctx, backend, volumeID); len(remaining) != 0 {
		t.Fatalf("expected 0 remaining packs, got %v", remaining)
	}
}

type onSnapshotReadBackend struct {
	ObjectStorageBackend
	once   sync.Once
	onRead func()
}

func (b *onSnapshotReadBackend) GetObject(ctx context.Context, bucket, key string, offset, length int64, writer io.Writer) (blob.ObjectVersion, error) {
	if strings.Contains(key, "/snapshots/") && !strings.HasSuffix(key, ".json") && b.onRead != nil {
		b.once.Do(b.onRead)
	}
	return b.ObjectStorageBackend.GetObject(ctx, bucket, key, offset, length, writer)
}

func TestGarbageCollectVolume_CutoffAnchoredBeforeScan(t *testing.T) {
	ctx := t.Context()
	memoryBackend := NewMemoryBackend()
	clock := &testClock{now: time.Date(2026, 12, 21, 16, 0, 0, 0, time.UTC), step: time.Second}
	hookedBackend := &onSnapshotReadBackend{ObjectStorageBackend: memoryBackend}
	server := NewTestServer(t, hookedBackend, WithServerClock(clock), WithServerCompactInterval(0))

	const volumeID = "vol-gc-cutoff"
	volume, err := server.getOrCreateVolume(ctx, volumeID)
	if err != nil {
		t.Fatalf("getOrCreateVolume(%s) failed: %v", volumeID, err)
	}
	_ = writeAndSyncFileForGCTest(t, ctx, server, volume, volumeID, "/base.bin", bytes.Repeat([]byte("B"), 64*1024))
	if _, err := server.CreateSnapshot(ctx, &pb.CreateSnapshotRequest{VolumeId: volumeID, Name: "snap-1"}); err != nil {
		t.Fatalf("CreateSnapshot failed: %v", err)
	}

	// Simulate a slow snapshot scan: while downloading the snapshot (after live metadata
	// was already scanned), a new file is written and sealed, and the clock advances past
	// the 5-minute grace period before GarbageCollectPacks runs.
	var concurrentData []byte
	var concurrentInode uint64
	hookedBackend.onRead = func() {
		concurrentData = bytes.Repeat([]byte("C"), 64*1024)
		concurrentInode = writeAndSyncFileForGCTest(t, ctx, server, volume, volumeID, "/concurrent.bin", concurrentData)
		clock.mu.Lock()
		clock.now = clock.now.Add(10 * time.Minute)
		clock.mu.Unlock()
	}

	response, err := server.GarbageCollectVolume(ctx, &pb.GarbageCollectVolumeRequest{
		VolumeId:           volumeID,
		Apply:              true,
		GracePeriodSeconds: proto.Int64(300),
	})
	if err != nil {
		t.Fatalf("GarbageCollectVolume failed: %v", err)
	}
	if len(response.GetDeletedPackKeys()) != 0 {
		t.Fatalf("concurrent live pack was deleted: %v", response.GetDeletedPackKeys())
	}
	readResponse, err := server.ReadFile(ctx, &pb.ReadFileRequest{VolumeId: volumeID, Inode: concurrentInode, Size: int64(len(concurrentData))})
	if err != nil || readResponse.GetError() != 0 || !bytes.Equal(readResponse.GetData(), concurrentData) {
		t.Fatalf("concurrent file unreadable after GC: err=%v errno=%d", err, readResponse.GetError())
	}
}

func TestGarbageCollectVolume_RewritesCompactedPartiallyDeadPack(t *testing.T) {
	ctx := t.Context()
	backend := NewMemoryBackend()
	clock := &testClock{now: time.Date(2026, 12, 21, 18, 0, 0, 0, time.UTC), step: time.Second}
	server := NewTestServer(t, backend,
		WithServerClock(clock),
		WithServerCompactInterval(0),
		WithServerCompactDeleteGracePeriod(0),
	)

	const volumeID = "vol-gc-rewrite-rpc"
	volume, err := server.getOrCreateVolume(ctx, volumeID)
	if err != nil {
		t.Fatalf("getOrCreateVolume(%s) failed: %v", volumeID, err)
	}

	makePayload := func(seed byte) []byte {
		payload := make([]byte, 8192)
		for i := range payload {
			payload[i] = byte((int(seed)*31 + i*17 + (i >> 3)) & 0xff)
		}
		return payload
	}

	var keepData []byte
	var keepInode uint64
	for i := range 5 {
		data := makePayload(byte(i + 1))
		path := "/file-" + string(rune('a'+i)) + ".bin"
		inodeID := writeAndSyncFileForGCTest(t, ctx, server, volume, volumeID, path, data)
		if i == 0 {
			keepData = data
			keepInode = inodeID
		}
	}

	compactResponse, err := server.CompactPacks(ctx, &pb.CompactPacksRequest{
		VolumeId:          volumeID,
		MaxInputPackBytes: 256 * 1024,
		TargetPackBytes:   1024 * 1024,
	})
	if err != nil || compactResponse.GetOutputPackKey() == "" {
		t.Fatalf("CompactPacks failed: response=%+v err=%v", compactResponse, err)
	}
	compactedKey := compactResponse.GetOutputPackKey()

	// Unlink 4 of the 5 files (~80% dead) and advance past the 15-minute grace period.
	for i := 1; i < 5; i++ {
		path := "/file-" + string(rune('a'+i)) + ".bin"
		if unlinkResponse, err := testUnlink(ctx, server, volumeID, path); err != nil || unlinkResponse.GetError() != 0 {
			t.Fatalf("Unlink(%s) failed: err=%v errno=%d", path, err, unlinkResponse.GetError())
		}
	}
	clock.mu.Lock()
	clock.now = clock.now.Add(20 * time.Minute)
	clock.mu.Unlock()

	dryResponse, err := server.GarbageCollectVolume(ctx, &pb.GarbageCollectVolumeRequest{VolumeId: volumeID})
	if err != nil {
		t.Fatalf("GarbageCollectVolume dry-run failed: %v", err)
	}
	if dryResponse.GetRewrittenPacks() != 1 || dryResponse.GetReclaimableBytes() <= 0 {
		t.Fatalf("dry-run response = rewritten:%d reclaimable:%d, want 1 / >0",
			dryResponse.GetRewrittenPacks(), dryResponse.GetReclaimableBytes())
	}

	applyResponse, err := server.GarbageCollectVolume(ctx, &pb.GarbageCollectVolumeRequest{
		VolumeId: volumeID,
		Apply:    true,
	})
	if err != nil {
		t.Fatalf("GarbageCollectVolume apply failed: %v", err)
	}
	if applyResponse.GetRewrittenPacks() != 1 || !slices.Equal(applyResponse.GetDeletedPackKeys(), []string{compactedKey}) {
		t.Fatalf("apply response = rewritten:%d deleted:%v, want 1 / [%s]",
			applyResponse.GetRewrittenPacks(), applyResponse.GetDeletedPackKeys(), compactedKey)
	}
	if applyResponse.GetDeletedBytes() != dryResponse.GetReclaimableBytes() {
		t.Fatalf("apply deleted bytes = %d, want %d", applyResponse.GetDeletedBytes(), dryResponse.GetReclaimableBytes())
	}

	packsAfter := listVolumePackKeysForTest(t, ctx, backend, volumeID)
	if len(packsAfter) != 1 || packsAfter[0] == compactedKey {
		t.Fatalf("packs after rewrite = %v, want 1 fresh pack replacing %s", packsAfter, compactedKey)
	}
	readResponse, err := server.ReadFile(ctx, &pb.ReadFileRequest{VolumeId: volumeID, Inode: keepInode, Size: int64(len(keepData))})
	if err != nil || readResponse.GetError() != 0 || !bytes.Equal(readResponse.GetData(), keepData) {
		t.Fatalf("ReadFile(/file-a.bin) after rewrite failed: err=%v errno=%d len=%d", err, readResponse.GetError(), len(readResponse.GetData()))
	}
}

func TestGarbageCollectVolume_BoundsPackKeyLists(t *testing.T) {
	watcher := watchSpans(t)
	ctx := t.Context()
	backend := NewMemoryBackend()
	clock := &testClock{now: time.Date(2026, 12, 21, 20, 0, 0, 0, time.UTC), step: time.Second}
	server := NewTestServer(t, backend, WithServerClock(clock), WithServerCompactInterval(0))

	const volumeID = "vol-gc-bounded"
	if _, err := server.getOrCreateVolume(ctx, volumeID); err != nil {
		t.Fatalf("getOrCreateVolume(%s) failed: %v", volumeID, err)
	}

	totalPacks := maxGarbageCollectResponsePackKeys + 5
	for i := range totalPacks {
		packKey := fmt.Sprintf("packs/%s/1-1-%06d.pack", volumeID, i)
		if _, err := backend.PutObject(ctx, "", packKey, blob.NewByteStreamFromBytes([]byte("pack"))); err != nil {
			t.Fatalf("PutObject(%s) failed: %v", packKey, err)
		}
	}

	dryResponse, err := server.GarbageCollectVolume(ctx, &pb.GarbageCollectVolumeRequest{VolumeId: volumeID})
	if err != nil {
		t.Fatalf("GarbageCollectVolume dry-run failed: %v", err)
	}
	if dryResponse.GetCandidatePackCount() != int64(totalPacks) || len(dryResponse.GetCandidatePackKeys()) != maxGarbageCollectResponsePackKeys ||
		dryResponse.GetDeletedPackCount() != 0 || len(dryResponse.GetDeletedPackKeys()) != 0 {
		t.Fatalf("dry-run = (candidates=%d/%d deleted=%d/%d), want (%d/%d 0/0)",
			len(dryResponse.GetCandidatePackKeys()), dryResponse.GetCandidatePackCount(),
			len(dryResponse.GetDeletedPackKeys()), dryResponse.GetDeletedPackCount(),
			maxGarbageCollectResponsePackKeys, totalPacks)
	}

	applyResponse, err := server.GarbageCollectVolume(ctx, &pb.GarbageCollectVolumeRequest{VolumeId: volumeID, Apply: true})
	if err != nil {
		t.Fatalf("GarbageCollectVolume apply failed: %v", err)
	}
	if applyResponse.GetCandidatePackCount() != int64(totalPacks) || len(applyResponse.GetCandidatePackKeys()) != maxGarbageCollectResponsePackKeys ||
		applyResponse.GetDeletedPackCount() != int64(totalPacks) || len(applyResponse.GetDeletedPackKeys()) != maxGarbageCollectResponsePackKeys {
		t.Fatalf("apply = (candidates=%d/%d deleted=%d/%d), want (%d/%d %d/%d)",
			len(applyResponse.GetCandidatePackKeys()), applyResponse.GetCandidatePackCount(),
			len(applyResponse.GetDeletedPackKeys()), applyResponse.GetDeletedPackCount(),
			maxGarbageCollectResponsePackKeys, totalPacks, maxGarbageCollectResponsePackKeys, totalPacks)
	}
	if remaining := listVolumePackKeysForTest(t, ctx, backend, volumeID); len(remaining) != 0 {
		t.Fatalf("expected all %d packs deleted, %d remain", totalPacks, len(remaining))
	}

	gcSpans := watcher.spansNamed(spanGarbageCollectVolume)
	lastSpan := gcSpans[len(gcSpans)-1]
	for _, key := range []attribute.Key{attributeGarbageCollectCandidatePacks, attributeGarbageCollectDeletedPacks} {
		value, ok := findSpanAttribute(lastSpan.Attributes(), key)
		if !ok || value.AsInt64() != int64(totalPacks) {
			t.Fatalf("span attribute %s = (%v, %v), want %d", key, value, ok, totalPacks)
		}
	}
}

func TestBackgroundGarbageCollectPacks(t *testing.T) {
	t.Run("TickerReclaimsAfterGrace", func(t *testing.T) {
		watcher, ctx, backend := watchSpans(t), t.Context(), NewMemoryBackend()
		clock := &testClock{now: time.Date(2026, 12, 21, 10, 0, 0, 0, time.UTC), step: time.Second}
		server := NewTestServer(t, backend,
			WithServerClock(clock), WithServerCompactInterval(0),
			WithServerGarbageCollectInterval(15*time.Millisecond), WithServerVolumeIdleTimeout(0),
		)

		const volumeID = "vol-bg-gc"
		volume, err := server.getOrCreateVolume(ctx, volumeID)
		if err != nil {
			t.Fatalf("getOrCreateVolume: %v", err)
		}
		_ = writeAndSyncFileForGCTest(t, ctx, server, volume, volumeID, "/dead.bin", bytes.Repeat([]byte("D"), 64*1024))
		deadPackKey := listVolumePackKeysForTest(t, ctx, backend, volumeID)[0]
		if response, err := testUnlink(ctx, server, volumeID, "/dead.bin"); err != nil || response.GetError() != 0 {
			t.Fatalf("Unlink(/dead.bin): err=%v errno=%d", err, response.GetError())
		}
		liveData := bytes.Repeat([]byte("L"), 64*1024)
		liveInode := writeAndSyncFileForGCTest(t, ctx, server, volume, volumeID, "/live.bin", liveData)

		// Within the 15m grace period, a completed background pass must spare deadPackKey.
		watcher.waitForSpans(t, spanGarbageCollectPacks, len(watcher.spansNamed(spanGarbageCollectPacks))+1)
		if keys := listVolumePackKeysForTest(t, ctx, backend, volumeID); len(keys) != 2 {
			t.Fatalf("expected 2 packs within grace period, got %v", keys)
		}

		clock.Advance(20 * time.Minute)
		for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(10 * time.Millisecond) {
			keys := listVolumePackKeysForTest(t, ctx, backend, volumeID)
			if len(keys) == 1 && !slices.Contains(keys, deadPackKey) {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("timed out waiting for background pack GC; packs = %v", keys)
			}
		}

		if readResponse, err := server.ReadFile(ctx, &pb.ReadFileRequest{VolumeId: volumeID, Inode: liveInode, Size: int64(len(liveData))}); err != nil || readResponse.GetError() != 0 || !bytes.Equal(readResponse.GetData(), liveData) {
			t.Fatalf("ReadFile(/live.bin) after background GC: err=%v errno=%d", err, readResponse.GetError())
		}
		if err := server.Close(); err != nil {
			t.Fatalf("server.Close: %v", err)
		}

		var sawSuccess bool
		for _, span := range watcher.spansNamed(spanGarbageCollectPacks) {
			volumeAttribute, ok := findSpanAttribute(span.Attributes(), scoped.VolumeIDKey)
			if !ok || volumeAttribute.AsString() != volumeID {
				t.Fatalf("%s span volume = (%v, %v), want %q", spanGarbageCollectPacks, volumeAttribute, ok, volumeID)
			}
			if span.Status().Code == otelcodes.Unset {
				sawSuccess = true
			} else if !strings.Contains(span.Status().Description, context.Canceled.Error()) {
				t.Fatalf("%s span unexpected error: %q", spanGarbageCollectPacks, span.Status().Description)
			}
		}
		if !sawSuccess {
			t.Fatalf("expected at least one successful %s span", spanGarbageCollectPacks)
		}
		stackBuffer := make([]byte, 1<<20)
		if strings.Contains(string(stackBuffer[:runtime.Stack(stackBuffer, true)]), "garbageCollectPacksLoop") {
			t.Fatalf("garbageCollectPacksLoop still running after Server.Close")
		}
	})

	t.Run("EligibilityLastAccessAndRecovery", func(t *testing.T) {
		watcher, ctx := watchSpans(t), t.Context()
		backend := &failingPackListBackend{ObjectStorageBackend: NewMemoryBackend()}
		clock := &testClock{now: time.Date(2026, 12, 21, 11, 0, 0, 0, time.UTC), step: time.Second}
		lostStream := &lostLeadershipStream{}
		server := NewTestServer(t, backend,
			WithServerClock(clock), WithServerCompactInterval(0), WithServerGarbageCollectInterval(0), WithServerVolumeIdleTimeout(0),
			WithServerStreamFactory(func(volumeID string) (walclient.Stream, error) {
				if volumeID == "vol-bg-gc-lost" {
					return lostStream, nil
				}
				return &recordingStream{}, nil
			}),
		)

		mustOpen := func(volumeID string) *Volume {
			volume, err := server.getOrCreateVolume(ctx, volumeID)
			if err != nil {
				t.Fatalf("getOrCreateVolume(%s): %v", volumeID, err)
			}
			return volume
		}
		const activeID, noneID, lostID, restoringID = "vol-bg-gc-active", "vol-bg-gc-none", "vol-bg-gc-lost", "vol-bg-gc-restoring"
		if err := mustOpen(noneID).PersistBlobDurability(ctx, pb.BlobDurability_BLOB_DURABILITY_NONE); err != nil {
			t.Fatalf("PersistBlobDurability(NONE): %v", err)
		}
		mustOpen(lostID)
		lostStream.lost.Store(true)
		mustOpen(restoringID)
		server.restoringMu.Lock()
		server.restoring[restoringID] = true
		server.restoringMu.Unlock()

		activeVolume := mustOpen(activeID)
		_ = writeAndSyncFileForGCTest(t, ctx, server, activeVolume, activeID, "/dead.bin", bytes.Repeat([]byte("X"), 64*1024))
		if response, err := testUnlink(ctx, server, activeID, "/dead.bin"); err != nil || response.GetError() != 0 {
			t.Fatalf("Unlink(/dead.bin): err=%v errno=%d", err, response.GetError())
		}

		lastAccessBefore := activeVolume.lastAccessTime()
		clock.Advance(20 * time.Minute)
		server.garbageCollectVolumePacks(ctx, "vol-bg-gc-unloaded")
		backend.failPackList.Store(true)
		server.runGarbageCollectPacksPass(ctx)
		backend.failPackList.Store(false)
		server.runGarbageCollectPacksPass(ctx)

		if !activeVolume.lastAccessTime().Equal(lastAccessBefore) {
			t.Fatalf("background GC reset lastAccess from %v to %v", lastAccessBefore, activeVolume.lastAccessTime())
		}
		spans := watcher.spansNamed(spanGarbageCollectPacks)
		if len(spans) != 2 {
			t.Fatalf("got %d %s spans, want 2", len(spans), spanGarbageCollectPacks)
		}
		for index, wantCode := range []otelcodes.Code{otelcodes.Error, otelcodes.Unset} {
			volumeAttribute, ok := findSpanAttribute(spans[index].Attributes(), scoped.VolumeIDKey)
			if !ok || volumeAttribute.AsString() != activeID || spans[index].Status().Code != wantCode {
				t.Fatalf("span[%d] = (volume=%v ok=%v status=%v), want (%s, true, %v)", index, volumeAttribute, ok, spans[index].Status().Code, activeID, wantCode)
			}
		}
		if remaining := listVolumePackKeysForTest(t, ctx, backend, activeID); len(remaining) != 0 {
			t.Fatalf("packs/%s/ after recovery = %v, want empty", activeID, remaining)
		}
	})
}
