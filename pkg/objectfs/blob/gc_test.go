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

func TestGarbageCollectPacks_ParallelDelete(t *testing.T) {
	ctx, baseTime := t.Context(), time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)
	at := func(seconds int) time.Time { return baseTime.Add(-time.Hour + time.Duration(seconds)*time.Second) }
	memory := newTestMemoryBackend()
	tracking := &deleteTrackingBackend{ObjectStorageBackend: memory}
	store := NewStore(tracking, DefaultLargeBlobThreshold)

	const volumeID = "vol-gc-parallel"
	half := compactDeleteConcurrency
	livePayloads, liveBlobs, supersededDigest := make([][]byte, half), make(map[[32]byte]struct{}, half), make(map[string][32]byte, half)
	expectedKeys := make([]string, 0, half*2)
	for i := range half {
		expectedKeys = append(expectedKeys, putCompactTestPack(t, memory, PackKey(volumeID, at(i+1), at(i+1), fmt.Sprintf("dead-%03d", i)), 1, at(i+1), []byte(fmt.Sprintf("dead-%03d", i))))
		livePayloads[i] = []byte(fmt.Sprintf("live-%03d", i))
		oldKey := putCompactTestPack(t, memory, PackKey(volumeID, at(half+i+1), at(half+i+1), fmt.Sprintf("old-%03d", i)), 2, at(half+i+1), livePayloads[i], []byte(fmt.Sprintf("sdead-%03d", i)))
		digest := sha256.Sum256(livePayloads[i])
		liveBlobs[digest], supersededDigest[oldKey] = struct{}{}, digest
		expectedKeys = append(expectedKeys, oldKey)
	}
	slices.Sort(expectedKeys)
	coverKey := putCompactTestPack(t, memory, PackKey(volumeID, at(half+1), at(half*2), "cover"), uint32(half), at(half*2), livePayloads...)
	if err := store.RefreshIndexes(ctx); err != nil {
		t.Fatalf("RefreshIndexes: %v", err)
	}

	failKey, release, errInjected := expectedKeys[0], make(chan struct{}), errors.New("injected gc delete failure")
	var releaseOnce sync.Once
	var routingMismatch atomic.Bool
	tracking.onDelete = func(callCtx context.Context, key string) error {
		if digest, ok := supersededDigest[key]; ok {
			if location, _, found := store.lookupLocation(digest); !found || location.PackKey != coverKey {
				routingMismatch.Store(true)
			}
		}
		if tracking.inFlight.Load() >= int64(compactDeleteConcurrency) {
			releaseOnce.Do(func() { close(release) })
		}
		select {
		case <-release:
		case <-callCtx.Done():
			return callCtx.Err()
		}
		if key == failKey {
			return errInjected
		}
		return nil
	}
	options := GarbageCollectPacksOptions{VolumeID: volumeID, LiveBlobs: liveBlobs, GracePeriod: time.Minute, Now: baseTime}
	apply, err := store.GarbageCollectPacks(ctx, options)
	if !errors.Is(err, errInjected) || routingMismatch.Load() || tracking.maxInFlight.Load() != int64(compactDeleteConcurrency) {
		t.Fatalf("apply = (routingMismatch=%v maxInFlight=%d err=%v)", routingMismatch.Load(), tracking.maxInFlight.Load(), err)
	}
	tracking.onDelete = nil
	retry, err := store.GarbageCollectPacks(ctx, options)
	if err != nil || !slices.Equal(apply.CandidatePackKeys, expectedKeys) || !slices.Equal(apply.DeletedPackKeys, expectedKeys[1:]) ||
		!slices.Equal(retry.DeletedPackKeys, []string{failKey}) || retry.DeletedBytes <= 0 || apply.DeletedBytes+retry.DeletedBytes != apply.ReclaimableBytes || apply.PacksRetained != 1 {
		t.Fatalf("accounting mismatch: apply=%+v retry=%+v err=%v", apply, retry, err)
	}
	if got := readBlobBytes(t, store, volumeID, sha256.Sum256(livePayloads[0]), at(half+1).UnixNano()); !bytes.Equal(got, livePayloads[0]) {
		t.Fatalf("live blob mismatch after GC: got %q, want %q", got, livePayloads[0])
	}
}

func TestGarbageCollectPacks_CancelAndCoverWindow(t *testing.T) {
	ctx, baseTime := t.Context(), time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)
	packTime := baseTime.Add(-time.Hour)
	memory := newTestMemoryBackend()
	tracking := &deleteTrackingBackend{ObjectStorageBackend: memory}
	store := NewStore(tracking, DefaultLargeBlobThreshold)

	const volumeID = "vol-gc-cancel"
	packCount := compactDeleteConcurrency * 3
	for i := range packCount {
		putCompactTestPack(t, memory, PackKey(volumeID, packTime, packTime, fmt.Sprintf("c-%03d", i)), 1, packTime, []byte(fmt.Sprintf("c-%03d", i)))
	}
	cancelCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	var started atomic.Int64
	tracking.onDelete = func(callCtx context.Context, _ string) error {
		if started.Add(1) > 4 {
			cancel()
			return callCtx.Err()
		}
		return nil
	}
	if result, err := store.GarbageCollectPacks(cancelCtx, GarbageCollectPacksOptions{VolumeID: volumeID, GracePeriod: time.Minute, Now: baseTime}); !errors.Is(err, context.Canceled) || tracking.totalDeletes.Load() >= int64(packCount) || int64(len(result.DeletedPackKeys)) > tracking.totalDeletes.Load() {
		t.Fatalf("cancelled GC = (deleted=%d attempts=%d/%d err=%v)", len(result.DeletedPackKeys), tracking.totalDeletes.Load(), packCount, err)
	}

	windowPacks := []compactCandidate{
		{packRange: packRange{key: "wide", first: 0, last: 20}},
		{packRange: packRange{key: "p1", first: 10, last: 15}},
		{packRange: packRange{key: "p2", first: 20, last: 25}},
		{packRange: packRange{key: "p3", first: 30, last: 35}},
	}
	window := &packCoverWindow{packs: windowPacks, tables: make(map[string]*PackFile), load: func(string) (*PackFile, error) { return &PackFile{Version: VersionV2}, nil }}
	for i, wantTables := range []int{0, 1, 1, 0} {
		window.advance(windowPacks[i].first)
		if len(window.tables) != wantTables {
			t.Fatalf("step %d: cached tables=%d, want %d", i, len(window.tables), wantTables)
		}
		table, err := window.takeTable(windowPacks[i].key)
		if err != nil {
			t.Fatalf("takeTable(%s): %v", windowPacks[i].key, err)
		}
		window.add(windowPacks[i], table)
	}

	coldStore := NewStore(memory, DefaultLargeBlobThreshold)
	if _, err := coldStore.GarbageCollectPacks(ctx, GarbageCollectPacksOptions{
		VolumeID: volumeID, LiveBlobs: map[[32]byte]struct{}{sha256.Sum256([]byte("c-000")): {}}, GracePeriod: time.Minute, Now: baseTime, DryRun: true,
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

func TestGarbageCollectPacks_SupersededInputsAcrossRewrite(t *testing.T) {
	ctx, baseTime := t.Context(), time.Date(2026, 12, 26, 11, 0, 0, 0, time.UTC)
	const compactGrace = 15 * time.Minute

	for _, deleteGrace := range []time.Duration{compactGrace, 0} {
		t.Run(fmt.Sprintf("deleteGrace=%s", deleteGrace), func(t *testing.T) {
			clock := &testManualClock{now: baseTime}
			backend := newTestMemoryBackend()
			backend.clock = clock
			volumeID := fmt.Sprintf("vol-gc-superseded-%d", deleteGrace)
			oldTime := func(seconds int) time.Time { return baseTime.Add(-30*time.Minute + time.Duration(seconds)*time.Second) }
			newColdStore := func() *Store {
				store := NewStore(backend, DefaultLargeBlobThreshold)
				store.SetClock(clock)
				return store
			}

			liveOnlyPayload, mixedLivePayload := deterministicBytes(701, 2048), deterministicBytes(702, 2048)
			liveOnlyInput := putCompactTestPack(t, backend, PackKey(volumeID, oldTime(1), oldTime(1), "live-only"), DefaultPackSlots, baseTime, liveOnlyPayload)
			mixedInput := putCompactTestPack(t, backend, PackKey(volumeID, oldTime(2), oldTime(2), "mixed"), DefaultPackSlots, baseTime, mixedLivePayload, deterministicBytes(703, 1024))
			for i := range 4 {
				putCompactTestPack(t, backend, PackKey(volumeID, oldTime(i+3), oldTime(i+3), fmt.Sprintf("dead-%d", i)), DefaultPackSlots, baseTime, deterministicBytes(uint64(710+i), 4096))
			}

			writerStore := newColdStore()
			if err := writerStore.RefreshIndexes(ctx); err != nil {
				t.Fatalf("RefreshIndexes: %v", err)
			}
			compacted, err := writerStore.CompactPacks(ctx, CompactPacksOptions{
				VolumeID: volumeID, MaxInputPackBytes: 100 * 1024, TargetPackBytes: 1024 * 1024, DeleteGracePeriod: compactGrace,
			})
			if err != nil || compacted.OutputPackKey == "" {
				t.Fatalf("CompactPacks = (%+v, %v), want output pack", compacted, err)
			}
			gcOptions := GarbageCollectPacksOptions{
				VolumeID:          volumeID,
				LiveBlobs:         map[[32]byte]struct{}{sha256.Sum256(liveOnlyPayload): {}, sha256.Sum256(mixedLivePayload): {}},
				GracePeriod:       time.Minute,
				RewriteThreshold:  DefaultGarbageCollectRewriteThreshold,
				DeleteGracePeriod: deleteGrace,
			}

			// Simulate controller restart (empty index) while compacted inputs still exist.
			clock.now = baseTime.Add(5 * time.Minute)
			if pass1, err := newColdStore().GarbageCollectPacks(ctx, gcOptions); err != nil || pass1.RewrittenPacks != 1 {
				t.Fatalf("GC pass 1 = (%+v, %v), want 1 rewritten pack", pass1, err)
			}
			if deleteGrace > 0 {
				clock.now = clock.now.Add(deleteGrace)
				pass2, err := newColdStore().GarbageCollectPacks(ctx, gcOptions)
				if err != nil || !slices.Contains(pass2.DeletedPackKeys, compacted.OutputPackKey) ||
					!slices.Contains(pass2.DeletedPackKeys, liveOnlyInput) || !slices.Contains(pass2.DeletedPackKeys, mixedInput) {
					t.Fatalf("GC pass 2 = (%+v, %v), want compacted+inputs deleted", pass2, err)
				}
			}

			backend.mu.RLock()
			remaining := make([]string, 0, len(backend.objects))
			for key := range backend.objects {
				remaining = append(remaining, key)
			}
			backend.mu.RUnlock()
			if len(remaining) != 1 || remaining[0] == compacted.OutputPackKey || remaining[0] == liveOnlyInput || remaining[0] == mixedInput {
				t.Fatalf("remaining packs = %v, want only rewritten covering pack", remaining)
			}
			verifyStore := newColdStore()
			if !bytes.Equal(readBlobBytes(t, verifyStore, volumeID, sha256.Sum256(liveOnlyPayload), oldTime(1).UnixNano()), liveOnlyPayload) ||
				!bytes.Equal(readBlobBytes(t, verifyStore, volumeID, sha256.Sum256(mixedLivePayload), oldTime(2).UnixNano()), mixedLivePayload) {
				t.Fatalf("live blob mismatch after GC")
			}
		})
	}
}
