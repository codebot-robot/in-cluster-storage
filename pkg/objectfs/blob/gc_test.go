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
	"crypto/sha256"
	"errors"
	"os"
	"path"
	"path/filepath"
	"slices"
	"testing"
	"time"
)

type fixedClock struct {
	now time.Time
}

func (c fixedClock) Now() time.Time { return c.now }

func TestGarbageCollectPacks(t *testing.T) {
	ctx := t.Context()
	backend := newTestMemoryBackend()
	store := NewStore(backend, DefaultLargeBlobThreshold)
	cacheDirectory := t.TempDir()
	store.SetPackTableCacheDirectory(cacheDirectory)

	baseTime := time.Date(2026, 12, 21, 12, 0, 0, 0, time.UTC)
	store.SetClock(fixedClock{now: baseTime})
	const volumeID = "vol-gc"

	for _, invalid := range []GarbageCollectPacksOptions{
		{VolumeID: ""},
		{VolumeID: "bad/vol"},
		{VolumeID: volumeID, GracePeriod: -time.Second},
	} {
		if _, err := store.GarbageCollectPacks(ctx, invalid); !errors.Is(err, ErrInvalidGarbageCollectOptions) {
			t.Fatalf("GarbageCollectPacks(%+v) error = %v, want ErrInvalidGarbageCollectOptions", invalid, err)
		}
	}

	deadPayload := []byte("dead-only-blob")
	livePayload := []byte("live-blob")
	mixedDeadPayload := []byte("mixed-dead-blob")
	recentDeadPayload := []byte("recent-dead-blob")
	otherVolumePayload := []byte("other-volume-blob")

	oldEnd := baseTime.Add(-30 * time.Minute)
	recentEnd := baseTime.Add(-5 * time.Minute)

	deadPackKey := putCompactTestPack(t, backend, PackKey(volumeID, oldEnd.Add(-time.Minute), oldEnd, "dead"), DefaultPackSlots, oldEnd, deadPayload)
	mixedPackKey := putCompactTestPack(t, backend, PackKey(volumeID, oldEnd.Add(-2*time.Minute), oldEnd.Add(-time.Minute), "mixed"), DefaultPackSlots, oldEnd, livePayload, mixedDeadPayload)
	recentPackKey := putCompactTestPack(t, backend, PackKey(volumeID, recentEnd.Add(-time.Minute), recentEnd, "recent"), DefaultPackSlots, recentEnd, recentDeadPayload)
	otherVolumePackKey := putCompactTestPack(t, backend, PackKey("vol-other", oldEnd.Add(-time.Minute), oldEnd, "other"), DefaultPackSlots, oldEnd, otherVolumePayload)
	legacyPackKey := putCompactTestPack(t, backend, "blobs/legacy.pack", DefaultPackSlots, oldEnd, deadPayload)

	if err := store.RefreshIndexes(ctx); err != nil {
		t.Fatalf("RefreshIndexes failed: %v", err)
	}

	backend.mu.RLock()
	deadPackSize := int64(len(backend.objects[deadPackKey].data))
	backend.mu.RUnlock()

	liveBlobs := map[[32]byte]struct{}{
		sha256.Sum256(livePayload): {},
	}

	// Dry-run identifies the unreferenced pack past grace period without deleting anything.
	dryResult, err := store.GarbageCollectPacks(ctx, GarbageCollectPacksOptions{
		VolumeID:    volumeID,
		LiveBlobs:   liveBlobs,
		GracePeriod: 15 * time.Minute,
		DryRun:      true,
	})
	if err != nil {
		t.Fatalf("GarbageCollectPacks dry-run failed: %v", err)
	}
	if dryResult.PacksScanned != 3 || dryResult.PacksSkippedGrace != 1 || dryResult.PacksRetained != 1 {
		t.Fatalf("dry-run counts = %+v, want scanned=3 skippedGrace=1 retained=1", dryResult)
	}
	if !slices.Equal(dryResult.CandidatePackKeys, []string{deadPackKey}) || len(dryResult.DeletedPackKeys) != 0 {
		t.Fatalf("dry-run packs = (candidates=%v deleted=%v), want ([%s] [])", dryResult.CandidatePackKeys, dryResult.DeletedPackKeys, deadPackKey)
	}
	if dryResult.ReclaimableBytes != deadPackSize || dryResult.DeletedBytes != 0 {
		t.Fatalf("dry-run bytes = (reclaimable=%d deleted=%d), want (%d, 0)", dryResult.ReclaimableBytes, dryResult.DeletedBytes, deadPackSize)
	}
	backend.mu.RLock()
	_, deadStillExists := backend.objects[deadPackKey]
	backend.mu.RUnlock()
	if !deadStillExists {
		t.Fatalf("dry-run deleted pack %s", deadPackKey)
	}

	// Apply deletes only the unreferenced pack past grace period and evicts it from indexes and cache.
	applyResult, err := store.GarbageCollectPacks(ctx, GarbageCollectPacksOptions{
		VolumeID:    volumeID,
		LiveBlobs:   liveBlobs,
		GracePeriod: 15 * time.Minute,
		DryRun:      false,
	})
	if err != nil {
		t.Fatalf("GarbageCollectPacks apply failed: %v", err)
	}
	if !slices.Equal(applyResult.DeletedPackKeys, []string{deadPackKey}) || applyResult.DeletedBytes != deadPackSize {
		t.Fatalf("apply result = %+v, want deleted=[%s] bytes=%d", applyResult, deadPackKey, deadPackSize)
	}

	backend.mu.RLock()
	_, deadAfterApply := backend.objects[deadPackKey]
	_, mixedAfterApply := backend.objects[mixedPackKey]
	_, recentAfterApply := backend.objects[recentPackKey]
	_, otherAfterApply := backend.objects[otherVolumePackKey]
	_, legacyAfterApply := backend.objects[legacyPackKey]
	backend.mu.RUnlock()
	if deadAfterApply || !mixedAfterApply || !recentAfterApply || !otherAfterApply || !legacyAfterApply {
		t.Fatalf("unexpected backend state: dead=%v mixed=%v recent=%v other=%v legacy=%v",
			deadAfterApply, mixedAfterApply, recentAfterApply, otherAfterApply, legacyAfterApply)
	}

	store.mu.RLock()
	_, deadIndexed := store.packIndexes[deadPackKey]
	var deadInVolumePacks bool
	for _, item := range store.volumePacks[volumeID] {
		if item.key == deadPackKey {
			deadInVolumePacks = true
		}
	}
	store.mu.RUnlock()
	if deadIndexed || deadInVolumePacks {
		t.Fatalf("deleted pack %s remained in memory: indexed=%v volumePacks=%v", deadPackKey, deadIndexed, deadInVolumePacks)
	}
	if _, err := os.Stat(filepath.Join(cacheDirectory, path.Base(deadPackKey))); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("deleted pack table cache entry still exists: err=%v", err)
	}

	// Explicit Now anchors the grace-period cutoff even when the store clock has advanced.
	store.SetClock(fixedClock{now: baseTime.Add(time.Hour)})
	anchoredResult, err := store.GarbageCollectPacks(ctx, GarbageCollectPacksOptions{
		VolumeID:    volumeID,
		LiveBlobs:   liveBlobs,
		GracePeriod: 15 * time.Minute,
		Now:         baseTime,
		DryRun:      true,
	})
	if err != nil {
		t.Fatalf("GarbageCollectPacks anchored Now failed: %v", err)
	}
	if anchoredResult.PacksSkippedGrace != 1 || len(anchoredResult.CandidatePackKeys) != 0 {
		t.Fatalf("anchored result = %+v, want recent pack skipped by anchored cutoff", anchoredResult)
	}

	// Empty LiveBlobs with zero grace period reclaims all remaining packs of the volume.
	reclaimAll, err := store.GarbageCollectPacks(ctx, GarbageCollectPacksOptions{
		VolumeID:    volumeID,
		LiveBlobs:   nil,
		GracePeriod: 0,
		DryRun:      false,
	})
	if err != nil {
		t.Fatalf("GarbageCollectPacks reclaim-all failed: %v", err)
	}
	if !slices.Equal(reclaimAll.DeletedPackKeys, []string{mixedPackKey, recentPackKey}) {
		t.Fatalf("reclaim-all deleted = %v, want [%s %s]", reclaimAll.DeletedPackKeys, mixedPackKey, recentPackKey)
	}
}
