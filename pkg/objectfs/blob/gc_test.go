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
	"math"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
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
		{VolumeID: volumeID, DeleteGracePeriod: -time.Second},
		{VolumeID: volumeID, RewriteThreshold: -0.1},
		{VolumeID: volumeID, RewriteThreshold: 1.1},
		{VolumeID: volumeID, RewriteThreshold: math.NaN()},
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

func deterministicBytes(seed uint64, length int) []byte {
	output := make([]byte, length)
	var block [8]byte
	for offset := 0; offset < length; offset += sha256.Size {
		binary.BigEndian.PutUint64(block[:], seed*10000+uint64(offset/sha256.Size))
		sum := sha256.Sum256(block[:])
		copy(output[offset:], sum[:])
	}
	return output
}

func TestGarbageCollectPacks_RewritePartiallyDead(t *testing.T) {
	ctx := t.Context()
	baseTime := time.Date(2026, 12, 21, 15, 0, 0, 0, time.UTC)
	clock := &testManualClock{now: baseTime}
	backend := newTestMemoryBackend()
	backend.clock = clock
	store := NewStore(backend, DefaultLargeBlobThreshold)
	store.SetClock(clock)
	cacheDirectory := t.TempDir()
	store.SetPackTableCacheDirectory(cacheDirectory)

	const volumeID = "vol-gc-rewrite"
	const gracePeriod = 15 * time.Minute

	// Compact 10 small packs into one merged pack spanning [oldStart, oldEnd],
	// then treat 8 of its 10 blobs (80%) as dead so live ratio is ~0.2 < 0.5.
	oldStart := baseTime.Add(-40 * time.Minute)
	var payloads [10][]byte
	var packTimes [10]time.Time
	for i := range payloads {
		payloads[i] = deterministicBytes(uint64(i+1), 4096)
		packTimes[i] = oldStart.Add(time.Duration(i) * time.Minute)
		putCompactTestPack(t, backend, PackKey(volumeID, packTimes[i], packTimes[i], "small-"+string(rune('a'+i))), DefaultPackSlots, packTimes[i], payloads[i])
	}
	if err := store.RefreshIndexes(ctx); err != nil {
		t.Fatalf("RefreshIndexes: %v", err)
	}
	compactResult, err := store.CompactPacks(ctx, CompactPacksOptions{
		VolumeID:          volumeID,
		MaxInputPackBytes: 100 * 1024,
		TargetPackBytes:   1024 * 1024,
	})
	if err != nil || compactResult.OutputPackKey == "" {
		t.Fatalf("CompactPacks = (%+v, %v), want merged pack", compactResult, err)
	}
	compactedKey := compactResult.OutputPackKey
	_, compactedRange, ok := parsePackKey(compactedKey)
	if !ok {
		t.Fatalf("parsePackKey(%s) failed", compactedKey)
	}

	// Add a mostly-live old pack (60% live >= 0.5 threshold) and a recent partially-dead
	// pack inside GracePeriod (20% live) — both must remain untouched.
	mostlyLiveA := deterministicBytes(101, 6000)
	mostlyLiveDead := deterministicBytes(102, 4000)
	mostlyLiveTime := baseTime.Add(-25 * time.Minute)
	mostlyLiveKey := putCompactTestPack(t, backend, PackKey(volumeID, mostlyLiveTime, mostlyLiveTime, "mostly-live"), 2, mostlyLiveTime, mostlyLiveA, mostlyLiveDead)

	recentLive := deterministicBytes(201, 1000)
	recentDead := deterministicBytes(202, 9000)
	recentTime := baseTime.Add(-5 * time.Minute)
	recentKey := putCompactTestPack(t, backend, PackKey(volumeID, recentTime, recentTime, "recent-mixed"), 2, recentTime, recentLive, recentDead)

	if err := store.RefreshIndexes(ctx); err != nil {
		t.Fatalf("RefreshIndexes after adding extra packs: %v", err)
	}

	liveBlobs := map[[32]byte]struct{}{
		sha256.Sum256(payloads[0]): {},
		sha256.Sum256(payloads[9]): {},
		sha256.Sum256(mostlyLiveA): {},
		sha256.Sum256(recentLive):  {},
	}

	listVolumePacks := func() map[string]int64 {
		backend.mu.RLock()
		defer backend.mu.RUnlock()
		result := make(map[string]int64)
		prefix := "packs/" + volumeID + "/"
		for key, object := range backend.objects {
			if strings.HasPrefix(key, prefix) {
				result[key] = int64(len(object.data))
			}
		}
		return result
	}
	packsBefore := listVolumePacks()
	oldCompactedSize := packsBefore[compactedKey]

	// 1. Dry-run reports the partially-dead compacted pack without mutating storage.
	dryResult, err := store.GarbageCollectPacks(ctx, GarbageCollectPacksOptions{
		VolumeID:         volumeID,
		LiveBlobs:        liveBlobs,
		GracePeriod:      gracePeriod,
		DryRun:           true,
		RewriteThreshold: DefaultGarbageCollectRewriteThreshold,
	})
	if err != nil {
		t.Fatalf("GarbageCollectPacks dry-run: %v", err)
	}
	if dryResult.PacksScanned != 3 || dryResult.PacksSkippedGrace != 1 || dryResult.PacksRetained != 1 || dryResult.RewrittenPacks != 1 {
		t.Fatalf("dry-run counts = %+v, want scanned=3 skipped=1 retained=1 rewritten=1", dryResult)
	}
	if !slices.Equal(dryResult.CandidatePackKeys, []string{compactedKey}) || len(dryResult.DeletedPackKeys) != 0 {
		t.Fatalf("dry-run keys = (candidates=%v deleted=%v), want ([%s] [])", dryResult.CandidatePackKeys, dryResult.DeletedPackKeys, compactedKey)
	}
	if dryResult.ReclaimableBytes <= 0 || dryResult.DeletedBytes != 0 {
		t.Fatalf("dry-run bytes = (reclaimable=%d deleted=%d), want (>0, 0)", dryResult.ReclaimableBytes, dryResult.DeletedBytes)
	}
	if len(listVolumePacks()) != len(packsBefore) {
		t.Fatalf("dry-run modified storage packs: got %d, want %d", len(listVolumePacks()), len(packsBefore))
	}

	// 2. Apply with DeleteGracePeriod=0 rewrites live blobs into a smaller pack preserving
	// [startTime, endTime] and deletes the old compacted pack immediately.
	applyResult, err := store.GarbageCollectPacks(ctx, GarbageCollectPacksOptions{
		VolumeID:          volumeID,
		LiveBlobs:         liveBlobs,
		GracePeriod:       gracePeriod,
		DryRun:            false,
		RewriteThreshold:  DefaultGarbageCollectRewriteThreshold,
		DeleteGracePeriod: 0,
	})
	if err != nil {
		t.Fatalf("GarbageCollectPacks apply: %v", err)
	}
	if applyResult.RewrittenPacks != 1 || !slices.Equal(applyResult.DeletedPackKeys, []string{compactedKey}) {
		t.Fatalf("apply result = %+v, want rewritten=1 deleted=[%s]", applyResult, compactedKey)
	}
	if applyResult.DeletedBytes != dryResult.ReclaimableBytes {
		t.Fatalf("apply DeletedBytes = %d, want dry-run ReclaimableBytes = %d", applyResult.DeletedBytes, dryResult.ReclaimableBytes)
	}

	packsAfter := listVolumePacks()
	if _, oldExists := packsAfter[compactedKey]; oldExists {
		t.Fatalf("old compacted pack %s still exists after immediate rewrite", compactedKey)
	}
	if _, ok := packsAfter[mostlyLiveKey]; !ok {
		t.Fatalf("mostly-live pack %s was unexpectedly removed", mostlyLiveKey)
	}
	if _, ok := packsAfter[recentKey]; !ok {
		t.Fatalf("recent grace-period pack %s was unexpectedly removed", recentKey)
	}

	var rewrittenKey string
	for key := range packsAfter {
		if key != mostlyLiveKey && key != recentKey {
			rewrittenKey = key
		}
	}
	if rewrittenKey == "" {
		t.Fatalf("rewritten pack missing from backend; packs=%v", packsAfter)
	}
	if packsAfter[rewrittenKey] >= oldCompactedSize {
		t.Fatalf("rewritten pack size %d >= old size %d", packsAfter[rewrittenKey], oldCompactedSize)
	}
	_, rewrittenRange, ok := parsePackKey(rewrittenKey)
	if !ok || rewrittenRange.first != compactedRange.first || rewrittenRange.last != compactedRange.last {
		t.Fatalf("rewritten pack range = [%d,%d], want [%d,%d]", rewrittenRange.first, rewrittenRange.last, compactedRange.first, compactedRange.last)
	}
	if _, err := os.Stat(filepath.Join(cacheDirectory, path.Base(compactedKey))); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("old compacted pack table cache entry still exists: err=%v", err)
	}

	// Surviving blobs read back cleanly via original pack times on both warm and cold stores.
	readBlob := func(target *Store, payload []byte, packTime time.Time) {
		t.Helper()
		stream, getErr := target.GetBlobByPackTime(ctx, volumeID, sha256.Sum256(payload), packTime.UnixNano())
		if getErr != nil {
			t.Fatalf("GetBlobByPackTime: %v", getErr)
		}
		got, readErr := io.ReadAll(stream)
		if closeErr := stream.Close(); readErr != nil || closeErr != nil || !bytes.Equal(got, payload) {
			t.Fatalf("blob mismatch: read=%v close=%v len=%d want=%d", readErr, closeErr, len(got), len(payload))
		}
	}
	coldStore := NewStore(backend, DefaultLargeBlobThreshold)
	for _, target := range []*Store{store, coldStore} {
		readBlob(target, payloads[0], packTimes[0])
		readBlob(target, payloads[9], packTimes[9])
		readBlob(target, mostlyLiveA, mostlyLiveTime)
	}

	// 3. Deferred DeleteGracePeriod keeps P_old until P_new matures, avoids rewriting
	// P_old again during the grace window, and deletes P_old cleanly once matured.
	const deferredVolume = "vol-gc-deferred"
	deferredStart := baseTime.Add(-45 * time.Minute)
	deferredEnd := baseTime.Add(-40 * time.Minute)
	deferredLive := deterministicBytes(301, 1024)
	deferredDead := deterministicBytes(302, 8192)
	deferredOldKey := putCompactTestPack(t, backend, PackKey(deferredVolume, deferredStart, deferredEnd, "old-deferred"), 2, deferredEnd, deferredLive, deferredDead)
	deferredLiveBlobs := map[[32]byte]struct{}{sha256.Sum256(deferredLive): {}}

	deferredOptions := GarbageCollectPacksOptions{
		VolumeID:          deferredVolume,
		LiveBlobs:         deferredLiveBlobs,
		GracePeriod:       gracePeriod,
		DryRun:            false,
		RewriteThreshold:  DefaultGarbageCollectRewriteThreshold,
		DeleteGracePeriod: gracePeriod,
	}
	pass1, err := store.GarbageCollectPacks(ctx, deferredOptions)
	if err != nil {
		t.Fatalf("deferred pass 1: %v", err)
	}
	if pass1.RewrittenPacks != 1 || len(pass1.DeletedPackKeys) != 0 {
		t.Fatalf("deferred pass 1 = %+v, want rewritten=1 deleted=0", pass1)
	}
	backend.mu.RLock()
	_, oldStillPresent := backend.objects[deferredOldKey]
	backend.mu.RUnlock()
	if !oldStillPresent {
		t.Fatalf("deferred pass 1 deleted %s before DeleteGracePeriod elapsed", deferredOldKey)
	}

	// Before DeleteGracePeriod elapses, a second pass must neither rewrite again nor delete P_old.
	clock.now = baseTime.Add(gracePeriod - time.Second)
	pass2, err := store.GarbageCollectPacks(ctx, deferredOptions)
	if err != nil {
		t.Fatalf("deferred pass 2: %v", err)
	}
	if pass2.RewrittenPacks != 0 || len(pass2.DeletedPackKeys) != 0 || pass2.PacksSkippedGrace != 1 {
		t.Fatalf("deferred pass 2 = %+v, want rewritten=0 deleted=0 skippedGrace=1", pass2)
	}

	// Once DeleteGracePeriod elapses, P_old is deleted cleanly and P_new survives.
	clock.now = baseTime.Add(gracePeriod)
	pass3, err := store.GarbageCollectPacks(ctx, deferredOptions)
	if err != nil {
		t.Fatalf("deferred pass 3: %v", err)
	}
	if pass3.RewrittenPacks != 0 || !slices.Equal(pass3.DeletedPackKeys, []string{deferredOldKey}) || pass3.PacksRetained != 1 {
		t.Fatalf("deferred pass 3 = %+v, want rewritten=0 deleted=[%s] retained=1", pass3, deferredOldKey)
	}
	stream, err := NewStore(backend, DefaultLargeBlobThreshold).GetBlobByPackTime(ctx, deferredVolume, sha256.Sum256(deferredLive), deferredStart.UnixNano())
	if err != nil {
		t.Fatalf("cold read after deferred GC delete: %v", err)
	}
	gotDeferred, readErr := io.ReadAll(stream)
	if closeErr := stream.Close(); readErr != nil || closeErr != nil || !bytes.Equal(gotDeferred, deferredLive) {
		t.Fatalf("cold deferred blob mismatch: read=%v close=%v", readErr, closeErr)
	}
}

func TestGarbageCollectPacks_DeferredRewriteSurvivesBackgroundCompaction(t *testing.T) {
	ctx := t.Context()
	baseTime := time.Date(2026, 12, 21, 16, 0, 0, 0, time.UTC)
	const gracePeriod = 15 * time.Minute

	// Cover both key-sort orderings relative to P_new's hex digest: "000-old" sorts
	// before every hex hash starting with [0-9a-f] except "000...", and "zzz-old"
	// always sorts after every hex hash.
	for _, oldSuffix := range []string{"000-old", "zzz-old"} {
		t.Run(oldSuffix, func(t *testing.T) {
			clock := &testManualClock{now: baseTime}
			backend := newTestMemoryBackend()
			backend.clock = clock
			store := NewStore(backend, DefaultLargeBlobThreshold)
			store.SetClock(clock)

			volumeID := "vol-bg-compact-" + oldSuffix
			oldStart := baseTime.Add(-45 * time.Minute)
			oldEnd := baseTime.Add(-40 * time.Minute)
			livePayload := deterministicBytes(401, 1024)
			deadPayload := deterministicBytes(402, 8192)
			oldPackKey := putCompactTestPack(t, backend, PackKey(volumeID, oldStart, oldEnd, oldSuffix), 2, oldEnd, livePayload, deadPayload)
			if err := store.RefreshIndexes(ctx); err != nil {
				t.Fatalf("RefreshIndexes: %v", err)
			}

			liveBlobs := map[[32]byte]struct{}{sha256.Sum256(livePayload): {}}
			gcOptions := GarbageCollectPacksOptions{
				VolumeID:          volumeID,
				LiveBlobs:         liveBlobs,
				GracePeriod:       gracePeriod,
				DryRun:            false,
				RewriteThreshold:  DefaultGarbageCollectRewriteThreshold,
				DeleteGracePeriod: gracePeriod,
			}

			// Step 1: Deferred GC rewrite uploads P_new and keeps P_old during DeleteGracePeriod.
			firstGC, err := store.GarbageCollectPacks(ctx, gcOptions)
			if err != nil {
				t.Fatalf("GarbageCollectPacks pass 1: %v", err)
			}
			if firstGC.RewrittenPacks != 1 || len(firstGC.DeletedPackKeys) != 0 {
				t.Fatalf("pass 1 = %+v, want rewritten=1 deleted=0", firstGC)
			}

			var newPackKey string
			backend.mu.RLock()
			for key := range backend.objects {
				if strings.HasPrefix(key, "packs/"+volumeID+"/") && key != oldPackKey {
					newPackKey = key
				}
			}
			backend.mu.RUnlock()
			if newPackKey == "" {
				t.Fatalf("rewritten pack missing after deferred GC pass 1")
			}

			// Step 2: Background CompactPacks with LiveBlobs == nil runs during the grace
			// window (even when P_old is already older than DeleteGracePeriod and smaller
			// than MaxInputPackBytes). P_new must stay intact and not be deleted or re-merged.
			clock.now = baseTime.Add(5 * time.Minute)
			compactResult, err := store.CompactPacks(ctx, CompactPacksOptions{
				VolumeID:          volumeID,
				MaxInputPackBytes: 100 * 1024,
				TargetPackBytes:   1024 * 1024,
				DeleteGracePeriod: gracePeriod,
			})
			if err != nil {
				t.Fatalf("background CompactPacks during GC grace window: %v", err)
			}
			if compactResult.OutputPackKey != "" {
				t.Fatalf("background CompactPacks unexpectedly compacted deferred rewrite pair: %+v", compactResult)
			}
			backend.mu.RLock()
			_, oldExists := backend.objects[oldPackKey]
			_, newExists := backend.objects[newPackKey]
			backend.mu.RUnlock()
			if !newExists {
				t.Fatalf("background CompactPacks deleted newly rewritten pack %s", newPackKey)
			}
			if !oldExists {
				t.Fatalf("background CompactPacks deleted %s before GC grace window elapsed", oldPackKey)
			}

			// Step 3: Once DeleteGracePeriod elapses, the next GC pass deletes P_old and retains P_new.
			clock.now = baseTime.Add(gracePeriod)
			secondGC, err := store.GarbageCollectPacks(ctx, gcOptions)
			if err != nil {
				t.Fatalf("GarbageCollectPacks pass 2: %v", err)
			}
			if secondGC.RewrittenPacks != 0 || !slices.Equal(secondGC.DeletedPackKeys, []string{oldPackKey}) || secondGC.PacksRetained != 1 {
				t.Fatalf("pass 2 = %+v, want rewritten=0 deleted=[%s] retained=1", secondGC, oldPackKey)
			}

			stream, err := NewStore(backend, DefaultLargeBlobThreshold).GetBlobByPackTime(ctx, volumeID, sha256.Sum256(livePayload), oldStart.UnixNano())
			if err != nil {
				t.Fatalf("cold GetBlobByPackTime after GC pass 2: %v", err)
			}
			got, readErr := io.ReadAll(stream)
			if closeErr := stream.Close(); readErr != nil || closeErr != nil || !bytes.Equal(got, livePayload) {
				t.Fatalf("cold read mismatch: read=%v close=%v", readErr, closeErr)
			}
		})
	}
}

func TestGarbageCollectPacks_ParallelDeleteAndCoverWindow(t *testing.T) {
	ctx := t.Context()
	baseTime := time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)
	at := func(seconds int) time.Time { return baseTime.Add(-time.Hour + time.Duration(seconds)*time.Second) }

	clock := &testManualClock{now: baseTime}
	memory := newTestMemoryBackend()
	memory.clock = clock
	tracking := &deleteTrackingBackend{ObjectStorageBackend: memory}
	store := NewStore(tracking, DefaultLargeBlobThreshold)
	store.SetClock(clock)

	barrier := func() func(context.Context) error {
		release := make(chan struct{})
		var once sync.Once
		return func(callCtx context.Context) error {
			if tracking.inFlight.Load() >= int64(compactDeleteConcurrency) {
				once.Do(func() { close(release) })
			}
			select {
			case <-release:
				return nil
			case <-callCtx.Done():
				return callCtx.Err()
			}
		}
	}
	objectState := func(key string) (exists bool, size int64, indexed bool) {
		memory.mu.RLock()
		object, exists := memory.objects[key]
		if exists {
			size = int64(len(object.data))
		}
		memory.mu.RUnlock()
		store.mu.RLock()
		_, indexed = store.packIndexes[key]
		store.mu.RUnlock()
		return exists, size, indexed
	}

	// 1. Parallel unreferenced deletes with dry-run, error propagation, partial accounting, and retry.
	const deadVolume = "vol-gc-parallel-dead"
	packCount := compactDeleteConcurrency * 2
	deadKeys := make([]string, packCount)
	var totalDeadBytes int64
	for i := range packCount {
		deadKeys[i] = putCompactTestPack(t, memory, PackKey(deadVolume, at(i+1), at(i+1), fmt.Sprintf("dead-%03d", i)), 1, at(i+1), []byte(fmt.Sprintf("dead-%03d", i)))
		_, size, _ := objectState(deadKeys[i])
		totalDeadBytes += size
	}
	retainedPayload := []byte("retained-live-blob")
	retainedKey := putCompactTestPack(t, memory, PackKey(deadVolume, at(packCount+10), at(packCount+10), "live"), 1, at(packCount+10), retainedPayload)
	if err := store.RefreshIndexes(ctx); err != nil {
		t.Fatalf("RefreshIndexes(%s): %v", deadVolume, err)
	}
	deadLive := map[[32]byte]struct{}{sha256.Sum256(retainedPayload): {}}

	if dry, err := store.GarbageCollectPacks(ctx, GarbageCollectPacksOptions{
		VolumeID: deadVolume, LiveBlobs: deadLive, GracePeriod: time.Minute, DryRun: true,
	}); err != nil || !slices.Equal(dry.CandidatePackKeys, deadKeys) || len(dry.DeletedPackKeys) != 0 || dry.ReclaimableBytes != totalDeadBytes || dry.PacksRetained != 1 {
		t.Fatalf("dry-run unreferenced = (%+v, %v)", dry, err)
	}

	failKey, errInjected, waitDead := deadKeys[0], errors.New("injected gc delete failure"), barrier()
	_, failSize, _ := objectState(failKey)
	tracking.onDelete = func(callCtx context.Context, key string) error {
		if err := waitDead(callCtx); err != nil {
			return err
		}
		if key == failKey {
			return errInjected
		}
		return nil
	}
	apply, err := store.GarbageCollectPacks(ctx, GarbageCollectPacksOptions{
		VolumeID: deadVolume, LiveBlobs: deadLive, GracePeriod: time.Minute,
	})
	if !errors.Is(err, errInjected) || tracking.maxInFlight.Load() != int64(compactDeleteConcurrency) {
		t.Fatalf("unreferenced GC = (maxInFlight=%d, err=%v), want (%d, %v)", tracking.maxInFlight.Load(), err, compactDeleteConcurrency, errInjected)
	}
	if !slices.Equal(apply.DeletedPackKeys, deadKeys[1:]) || apply.DeletedBytes != totalDeadBytes-failSize {
		t.Fatalf("partial delete = (deleted=%d bytes=%d), want (%d, %d)", len(apply.DeletedPackKeys), apply.DeletedBytes, len(deadKeys)-1, totalDeadBytes-failSize)
	}
	for _, key := range deadKeys {
		exists, _, indexed := objectState(key)
		if want := key == failKey; exists != want || indexed != want {
			t.Fatalf("pack %s backend=%v indexed=%v, want %v", key, exists, indexed, want)
		}
	}
	tracking.onDelete = nil
	if retry, err := store.GarbageCollectPacks(ctx, GarbageCollectPacksOptions{
		VolumeID: deadVolume, LiveBlobs: deadLive, GracePeriod: time.Minute,
	}); err != nil || !slices.Equal(retry.DeletedPackKeys, []string{failKey}) {
		t.Fatalf("retry GC = (%+v, %v)", retry, err)
	}
	if exists, _, _ := objectState(retainedKey); !exists {
		t.Fatalf("retained pack %s was deleted", retainedKey)
	}

	// 2. Parallel superseded deletes run replacePacksInMemory before DeleteObject and retain covering packs.
	const supersededVolume = "vol-gc-parallel-superseded"
	livePayloads, supersededKeys := make([][]byte, packCount), make([]string, packCount)
	liveBlobs, digestByKey := make(map[[32]byte]struct{}, packCount+1), make(map[string][32]byte, packCount)
	var totalSupersededBytes int64
	for i := range packCount {
		livePayloads[i] = []byte(fmt.Sprintf("superseded-live-%03d", i))
		supersededKeys[i] = putCompactTestPack(t, memory, PackKey(supersededVolume, at(i+1), at(i+1), fmt.Sprintf("old-%03d", i)), 2, at(i+1), livePayloads[i], []byte(fmt.Sprintf("superseded-dead-%03d", i)))
		digest := sha256.Sum256(livePayloads[i])
		liveBlobs[digest], digestByKey[supersededKeys[i]] = struct{}{}, digest
		_, size, _ := objectState(supersededKeys[i])
		totalSupersededBytes += size
	}
	wideCoverKey := putCompactTestPack(t, memory, PackKey(supersededVolume, at(1), at(packCount), "cover"), uint32(packCount), at(packCount), livePayloads...)
	extraLive := []byte("non-overlapping-live")
	liveBlobs[sha256.Sum256(extraLive)] = struct{}{}
	extraKey := putCompactTestPack(t, memory, PackKey(supersededVolume, at(packCount+20), at(packCount+20), "extra"), 1, at(packCount+20), extraLive)
	if err := store.RefreshIndexes(ctx); err != nil {
		t.Fatalf("RefreshIndexes(%s): %v", supersededVolume, err)
	}

	tracking.maxInFlight.Store(0)
	waitSuperseded := barrier()
	var routingMismatch atomic.Bool
	tracking.onDelete = func(callCtx context.Context, key string) error {
		if location, _, found := store.lookupLocation(digestByKey[key]); !found || location.PackKey != wideCoverKey {
			routingMismatch.Store(true)
		}
		return waitSuperseded(callCtx)
	}
	superseded, err := store.GarbageCollectPacks(ctx, GarbageCollectPacksOptions{
		VolumeID: supersededVolume, LiveBlobs: liveBlobs, GracePeriod: time.Minute,
	})
	if err != nil || routingMismatch.Load() || tracking.maxInFlight.Load() != int64(compactDeleteConcurrency) {
		t.Fatalf("superseded GC = (routingMismatch=%v maxInFlight=%d err=%v)", routingMismatch.Load(), tracking.maxInFlight.Load(), err)
	}
	if !slices.Equal(superseded.DeletedPackKeys, supersededKeys) || superseded.DeletedBytes != totalSupersededBytes || superseded.PacksRetained != 2 {
		t.Fatalf("superseded result = %+v, want deleted=%d bytes=%d retained=2", superseded, len(supersededKeys), totalSupersededBytes)
	}
	coverExists, _, _ := objectState(wideCoverKey)
	extraExists, _, _ := objectState(extraKey)
	if !coverExists || !extraExists {
		t.Fatalf("covering/extra pack missing: cover=%v extra=%v", coverExists, extraExists)
	}
	if got := readBlobBytes(t, store, supersededVolume, sha256.Sum256(livePayloads[0]), at(1).UnixNano()); !bytes.Equal(got, livePayloads[0]) {
		t.Fatalf("live blob mismatch after superseded GC: got %q, want %q", got, livePayloads[0])
	}

	// 3. Context cancellation stops remaining deletions early.
	const cancelVolume = "vol-gc-parallel-cancel"
	cancelCount := compactDeleteConcurrency * 3
	for i := range cancelCount {
		putCompactTestPack(t, memory, PackKey(cancelVolume, at(i+1), at(i+1), fmt.Sprintf("cancel-%03d", i)), 1, at(i+1), []byte(fmt.Sprintf("cancel-%03d", i)))
	}
	cancelCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	tracking.totalDeletes.Store(0)
	var started atomic.Int64
	tracking.onDelete = func(callCtx context.Context, _ string) error {
		if started.Add(1) > 4 {
			cancel()
			return callCtx.Err()
		}
		return nil
	}
	if _, err := store.GarbageCollectPacks(cancelCtx, GarbageCollectPacksOptions{VolumeID: cancelVolume, GracePeriod: time.Minute}); !errors.Is(err, context.Canceled) || tracking.totalDeletes.Load() >= int64(cancelCount) {
		t.Fatalf("cancelled GC = (deletes=%d/%d, err=%v), want context.Canceled before all packs", tracking.totalDeletes.Load(), cancelCount, err)
	}

	// 4. Active-cover window retains overlapping covers, drops expired ones, and cold GC does not populate packIndexes.
	windowPacks := []compactCandidate{{packRange: packRange{key: "wide", first: 0, last: 50}}}
	for i := 1; i <= 10; i++ {
		windowPacks = append(windowPacks, compactCandidate{packRange: packRange{key: fmt.Sprintf("pack-%02d", i), first: int64(i * 10), last: int64(i*10 + 5)}})
	}
	window := &packCoverWindow{packs: windowPacks, tables: make(map[string]*PackFile), load: func(string) (*PackFile, error) { return &PackFile{Version: VersionV2}, nil }}
	for i, candidate := range windowPacks {
		window.advance(candidate.first)
		if wantActive := 0; i > 0 && candidate.first <= 50 {
			wantActive = 1
			if len(window.tables) != wantActive {
				t.Fatalf("step %d: tables=%d, want %d (wide cover)", i, len(window.tables), wantActive)
			}
		} else if len(window.tables) != 0 {
			t.Fatalf("step %d: expired tables retained: %d", i, len(window.tables))
		}
		table, err := window.takeTable(candidate.key)
		if err != nil {
			t.Fatalf("takeTable(%s): %v", candidate.key, err)
		}
		window.add(i, table)
	}

	coldStore := NewStore(memory, DefaultLargeBlobThreshold)
	coldStore.SetClock(clock)
	tracking.onDelete = nil
	if _, err := coldStore.GarbageCollectPacks(ctx, GarbageCollectPacksOptions{
		VolumeID: supersededVolume, LiveBlobs: liveBlobs, GracePeriod: time.Minute, DryRun: true,
	}); err != nil {
		t.Fatalf("cold dry-run GC: %v", err)
	}
	coldStore.mu.RLock()
	coldIndexed := len(coldStore.packIndexes)
	coldStore.mu.RUnlock()
	if coldIndexed != 0 {
		t.Fatalf("cold GC populated %d packIndexes entries, want 0", coldIndexed)
	}
}
