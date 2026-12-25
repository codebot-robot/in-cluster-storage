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
	"cmp"
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"path"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/gke-labs/in-cluster-storage/pkg/scoped"
	"go.opentelemetry.io/otel/attribute"
	"golang.org/x/sync/errgroup"
)

const (
	// DefaultGarbageCollectRewriteThreshold is the default live-blob byte ratio
	// below which a partially-dead pack is rewritten to reclaim dead space.
	DefaultGarbageCollectRewriteThreshold = 0.5

	spanGarbageCollectPacks = "blob.GarbageCollectPacks"

	attributeGarbageCollectDryRun            = "blob.gc.dry_run"
	attributeGarbageCollectGracePeriod       = "blob.gc.grace_period_seconds"
	attributeGarbageCollectRewriteThreshold  = "blob.gc.rewrite_threshold"
	attributeGarbageCollectPacksScanned      = "blob.gc.packs_scanned"
	attributeGarbageCollectPacksSkippedGrace = "blob.gc.packs_skipped_grace"
	attributeGarbageCollectPacksRetained     = "blob.gc.packs_retained"
	attributeGarbageCollectRewrittenPacks    = "blob.gc.rewritten_packs"
	attributeGarbageCollectCandidatePacks    = "blob.gc.candidate_packs"
	attributeGarbageCollectDeletedPacks      = "blob.gc.deleted_packs"
	attributeGarbageCollectReclaimableBytes  = "blob.gc.reclaimable_bytes"
	attributeGarbageCollectDeletedBytes      = "blob.gc.deleted_bytes"
)

// ErrInvalidGarbageCollectOptions reports invalid options passed to Store.GarbageCollectPacks.
var ErrInvalidGarbageCollectOptions = errors.New("invalid garbage collect packs options")

// GarbageCollectPacksOptions configures a single per-volume pack garbage collection pass.
type GarbageCollectPacksOptions struct {
	VolumeID    string
	LiveBlobs   map[[32]byte]struct{}
	GracePeriod time.Duration
	// Now anchors the grace-period cutoff (Now - GracePeriod). Callers that scan
	// live metadata before calling GarbageCollectPacks should capture Now before
	// scanning so packs sealed during the scan are never deleted. When zero, the
	// store's clock is used.
	Now    time.Time
	DryRun bool
	// RewriteThreshold controls rewriting of partially-dead packs whose live-blob
	// byte ratio is strictly positive and strictly below RewriteThreshold. Zero
	// disables rewriting (only 0%-live packs are deleted); values outside [0, 1]
	// return ErrInvalidGarbageCollectOptions.
	RewriteThreshold float64
	// DeleteGracePeriod is the minimum age of a replacement pack before a
	// superseded partially-dead pack is deleted from object storage. Zero deletes
	// the old pack immediately after verification; negative values return
	// ErrInvalidGarbageCollectOptions.
	DeleteGracePeriod time.Duration
}

// GarbageCollectPacksResult summarizes a completed per-volume pack garbage collection pass.
type GarbageCollectPacksResult struct {
	PacksScanned      int64
	PacksSkippedGrace int64
	PacksRetained     int64
	RewrittenPacks    int64
	CandidatePackKeys []string
	DeletedPackKeys   []string
	ReclaimableBytes  int64
	DeletedBytes      int64
}

// GarbageCollectPacks scans packs under packs/<VolumeID>/, skips packs whose upper
// pack-time bound is newer than now - GracePeriod, deletes 0%-live packs outright,
// and rewrites partially-dead version-2 packs whose live-blob byte ratio is below
// RewriteThreshold into fresh right-sized packs preserving the original pack-time
// range. When DryRun is true, candidates and reclaimable bytes are reported without
// modifying storage. Serialized per-volume with Store.CompactPacks.
func (s *Store) GarbageCollectPacks(ctx context.Context, options GarbageCollectPacksOptions) (GarbageCollectPacksResult, error) {
	ctx, span := scoped.StartSpan(ctx, spanGarbageCollectPacks,
		scoped.VolumeID(options.VolumeID),
		attribute.Bool(attributeGarbageCollectDryRun, options.DryRun),
		attribute.Int64(attributeGarbageCollectGracePeriod, int64(options.GracePeriod/time.Second)),
		attribute.Float64(attributeGarbageCollectRewriteThreshold, options.RewriteThreshold),
	)
	result, err := s.garbageCollectPacks(ctx, options)
	span.SetAttributes(
		attribute.Int64(attributeGarbageCollectPacksScanned, result.PacksScanned),
		attribute.Int64(attributeGarbageCollectPacksSkippedGrace, result.PacksSkippedGrace),
		attribute.Int64(attributeGarbageCollectPacksRetained, result.PacksRetained),
		attribute.Int64(attributeGarbageCollectRewrittenPacks, result.RewrittenPacks),
		attribute.Int64(attributeGarbageCollectCandidatePacks, int64(len(result.CandidatePackKeys))),
		attribute.Int64(attributeGarbageCollectDeletedPacks, int64(len(result.DeletedPackKeys))),
		attribute.Int64(attributeGarbageCollectReclaimableBytes, result.ReclaimableBytes),
		attribute.Int64(attributeGarbageCollectDeletedBytes, result.DeletedBytes),
	)
	scoped.EndSpan(span, &err)
	return result, err
}

func validateGarbageCollectOptions(options GarbageCollectPacksOptions) error {
	if options.VolumeID == "" || strings.Contains(options.VolumeID, "/") {
		return fmt.Errorf("%w: volume ID %q must be non-empty and contain no '/'", ErrInvalidGarbageCollectOptions, options.VolumeID)
	}
	if options.GracePeriod < 0 {
		return fmt.Errorf("%w: grace period (%v) must be non-negative", ErrInvalidGarbageCollectOptions, options.GracePeriod)
	}
	if options.DeleteGracePeriod < 0 {
		return fmt.Errorf("%w: delete grace period (%v) must be non-negative", ErrInvalidGarbageCollectOptions, options.DeleteGracePeriod)
	}
	if math.IsNaN(options.RewriteThreshold) || options.RewriteThreshold < 0 || options.RewriteThreshold > 1 {
		return fmt.Errorf("%w: rewrite threshold (%v) must be within [0, 1]", ErrInvalidGarbageCollectOptions, options.RewriteThreshold)
	}
	return nil
}

func (s *Store) listSortedVolumePacks(ctx context.Context, volumeID string) ([]compactCandidate, error) {
	var packs []compactCandidate
	for object, err := range s.backend.ListObjects(ctx, "", "packs/"+volumeID+"/") {
		if err != nil {
			return nil, fmt.Errorf("list packs for volume %s: %w", volumeID, err)
		}
		if parsedVolume, item, ok := parsePackKey(object.Key); ok && parsedVolume == volumeID {
			s.mu.Lock()
			s.recordPackSizeLocked(object.Key, object.Size)
			s.mu.Unlock()
			packs = append(packs, compactCandidate{packRange: item, size: object.Size, lastModified: object.LastModified})
		}
	}
	slices.SortFunc(packs, func(left, right compactCandidate) int {
		return cmp.Or(
			cmp.Compare(left.first, right.first),
			cmp.Compare(right.last, left.last),
			strings.Compare(left.key, right.key),
		)
	})
	return packs, nil
}

type pendingGarbageCollectDelete struct {
	key   string
	bytes int64
	kind  string
}

type packCoverWindow struct {
	packs  []compactCandidate
	active []int
	tables map[string]*PackFile
	load   func(string) (*PackFile, error)
}

func (w *packCoverWindow) advance(packFirst int64) {
	kept := w.active[:0]
	for _, coverIndex := range w.active {
		cover := w.packs[coverIndex]
		if cover.last < packFirst {
			delete(w.tables, cover.key)
			continue
		}
		kept = append(kept, coverIndex)
	}
	w.active = kept
}

func (w *packCoverWindow) add(packIndex int, packFile *PackFile) {
	w.active = append(w.active, packIndex)
	if packFile != nil {
		w.tables[w.packs[packIndex].key] = packFile
	}
}

func (w *packCoverWindow) takeTable(packKey string) (*PackFile, error) {
	if packFile, ok := w.tables[packKey]; ok {
		delete(w.tables, packKey)
		return packFile, nil
	}
	return w.load(packKey)
}

func (w *packCoverWindow) tableFor(packKey string) (*PackFile, error) {
	if packFile, ok := w.tables[packKey]; ok {
		return packFile, nil
	}
	packFile, err := w.load(packKey)
	if err != nil {
		return nil, err
	}
	w.tables[packKey] = packFile
	return packFile, nil
}

func (w *packCoverWindow) containing(packIndex int) []int {
	pack := w.packs[packIndex]
	var candidates []int
	for _, coverIndex := range w.active {
		if w.packs[coverIndex].last >= pack.last {
			candidates = append(candidates, coverIndex)
		}
	}
	for successorIndex := packIndex + 1; successorIndex < len(w.packs) &&
		w.packs[successorIndex].first == pack.first &&
		w.packs[successorIndex].last == pack.last; successorIndex++ {
		candidates = append(candidates, successorIndex)
	}
	return candidates
}

func (s *Store) loadGarbageCollectPackTable(ctx context.Context, packKey string) (*PackFile, error) {
	s.mu.RLock()
	indexed, ok := s.packIndexes[packKey]
	cache := s.tableCache
	s.mu.RUnlock()
	if ok {
		return &PackFile{Version: indexed.version, Entries: indexed.entries}, nil
	}
	if packFile, _, ok := s.loadLocalPackTable(ctx, packKey); ok {
		return packFile, nil
	}
	if cache != nil {
		if cachedPack, err := cache.load(path.Base(packKey)); err == nil {
			return cachedPack, nil
		} else if !errors.Is(err, os.ErrNotExist) {
			scoped.Log(ctx).Info("cached pack table unreadable; refetching", "path", packKey, "err", err)
		}
	}
	packFile, _, err := s.loadPackTable(ctx, packKey)
	if err != nil {
		return nil, fmt.Errorf("load pack table %s: %w", packKey, err)
	}
	return packFile, nil
}

func (s *Store) garbageCollectPacks(ctx context.Context, options GarbageCollectPacksOptions) (GarbageCollectPacksResult, error) {
	if err := validateGarbageCollectOptions(options); err != nil {
		return GarbageCollectPacksResult{}, err
	}

	unlock, lockError := s.lockVolumeCompaction(ctx, options.VolumeID)
	if lockError != nil {
		return GarbageCollectPacksResult{}, lockError
	}
	defer unlock()

	packs, err := s.listSortedVolumePacks(ctx, options.VolumeID)
	if err != nil {
		return GarbageCollectPacksResult{}, err
	}

	covers := &packCoverWindow{
		packs:  packs,
		tables: make(map[string]*PackFile),
		load:   func(packKey string) (*PackFile, error) { return s.loadGarbageCollectPackTable(ctx, packKey) },
	}

	now := options.Now
	if now.IsZero() {
		now = s.now()
	}
	cutoffUnixNano := now.Add(-options.GracePeriod).UnixNano()
	var pendingDeletes []pendingGarbageCollectDelete
	var result GarbageCollectPacksResult
	for packIndex, pack := range packs {
		if err := ctx.Err(); err != nil {
			return result, err
		}
		covers.advance(pack.first)
		result.PacksScanned++
		if pack.last > cutoffUnixNano {
			result.PacksSkippedGrace++
			if len(options.LiveBlobs) > 0 {
				covers.add(packIndex, nil)
			}
			continue
		}
		if len(options.LiveBlobs) == 0 {
			recordUnreferencedPack(pack, options.DryRun, &pendingDeletes, &result)
			continue
		}

		packFile, err := covers.takeTable(pack.key)
		if err != nil {
			return result, err
		}
		liveEntries, liveRatio := partitionLiveEntries(packFile.Entries, options.LiveBlobs)
		if len(liveEntries) == 0 {
			recordUnreferencedPack(pack, options.DryRun, &pendingDeletes, &result)
			continue
		}

		if packFile.Version == VersionV2 && len(liveEntries) < len(packFile.Entries) {
			handled, err := s.handleSupersededPack(packs, packIndex, packFile, liveEntries, options, now, covers, &pendingDeletes, &result)
			if err != nil {
				return result, err
			}
			if handled {
				continue
			}
		}

		if options.RewriteThreshold <= 0 || packFile.Version != VersionV2 || len(liveEntries) == len(packFile.Entries) || liveRatio >= options.RewriteThreshold {
			result.PacksRetained++
			if packFile.Version == VersionV2 {
				covers.add(packIndex, packFile)
			}
			continue
		}
		if err := s.rewritePartiallyDeadPack(ctx, packIndex, pack, packFile, liveEntries, options, covers, &pendingDeletes, &result); err != nil {
			return result, err
		}
	}
	covers = nil
	if err := s.deleteGarbageCollectedPacks(ctx, pendingDeletes, &result); err != nil {
		return result, err
	}
	return result, nil
}

func recordUnreferencedPack(
	pack compactCandidate,
	dryRun bool,
	pendingDeletes *[]pendingGarbageCollectDelete,
	result *GarbageCollectPacksResult,
) {
	result.CandidatePackKeys = append(result.CandidatePackKeys, pack.key)
	result.ReclaimableBytes += pack.size
	if !dryRun {
		*pendingDeletes = append(*pendingDeletes, pendingGarbageCollectDelete{key: pack.key, bytes: pack.size, kind: "unreferenced"})
	}
}

func (s *Store) handleSupersededPack(
	packs []compactCandidate,
	packIndex int,
	packFile *PackFile,
	liveEntries []BlobEntry,
	options GarbageCollectPacksOptions,
	now time.Time,
	covers *packCoverWindow,
	pendingDeletes *[]pendingGarbageCollectDelete,
	result *GarbageCollectPacksResult,
) (bool, error) {
	coverKey, coverFile, readyToDelete, covered, err := findCoveringPackForGC(
		packs, packIndex, packFile, liveEntries, options.LiveBlobs, now, options.DeleteGracePeriod, covers,
	)
	if err != nil || !covered {
		return false, err
	}
	pack := packs[packIndex]
	if !readyToDelete {
		if !options.DryRun {
			s.replacePacksInMemory(coverKey, coverFile, []string{pack.key})
		}
		result.PacksSkippedGrace++
		covers.add(packIndex, packFile)
		return true, nil
	}
	result.CandidatePackKeys = append(result.CandidatePackKeys, pack.key)
	result.ReclaimableBytes += pack.size
	if options.DryRun {
		return true, nil
	}
	s.replacePacksInMemory(coverKey, coverFile, []string{pack.key})
	*pendingDeletes = append(*pendingDeletes, pendingGarbageCollectDelete{key: pack.key, bytes: pack.size, kind: "superseded"})
	return true, nil
}

func (s *Store) rewritePartiallyDeadPack(
	ctx context.Context,
	packIndex int,
	pack compactCandidate,
	packFile *PackFile,
	liveEntries []BlobEntry,
	options GarbageCollectPacksOptions,
	covers *packCoverWindow,
	pendingDeletes *[]pendingGarbageCollectDelete,
	result *GarbageCollectPacksResult,
) error {
	packLogicalSize := s.logicalPackSize(ctx, pack.key, pack.size)
	estimatedReclaimed := max(int64(0), packLogicalSize-estimateV2PackSize(liveEntries))
	if options.DryRun {
		result.RewrittenPacks++
		result.CandidatePackKeys = append(result.CandidatePackKeys, pack.key)
		result.ReclaimableBytes += estimatedReclaimed
		covers.add(packIndex, packFile)
		return nil
	}

	sort.Slice(liveEntries, func(i, j int) bool { return liveEntries[i].DataOffset < liveEntries[j].DataOffset })
	writtenPack, err := s.writeCompactedPack(ctx, options.VolumeID, pack.first, pack.last, []compactInputPack{{key: pack.key, entries: liveEntries}})
	if err != nil {
		return fmt.Errorf("rewrite pack %s: %w", pack.key, err)
	}
	netReclaimed := max(int64(0), packLogicalSize-writtenPack.bytesWritten)
	result.RewrittenPacks++
	result.CandidatePackKeys = append(result.CandidatePackKeys, pack.key)
	result.ReclaimableBytes += netReclaimed

	s.replacePacksInMemory(writtenPack.key, writtenPack.packFile, []string{pack.key})
	if options.DeleteGracePeriod == 0 && pack.key != writtenPack.key {
		*pendingDeletes = append(*pendingDeletes, pendingGarbageCollectDelete{key: pack.key, bytes: netReclaimed, kind: "rewritten"})
	} else {
		covers.add(packIndex, packFile)
	}
	return nil
}

func (s *Store) deleteGarbageCollectedPacks(
	ctx context.Context,
	pending []pendingGarbageCollectDelete,
	result *GarbageCollectPacksResult,
) error {
	if len(pending) == 0 {
		return nil
	}
	var group errgroup.Group
	group.SetLimit(compactDeleteConcurrency)
	deleted := make([]bool, len(pending))
	deleteErrors := make([]error, len(pending))
	var cancelErr error

	for index, item := range pending {
		if err := ctx.Err(); err != nil {
			cancelErr = err
			break
		}
		group.Go(func() error {
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := s.backend.DeleteObject(ctx, "", item.key); err != nil {
				deleteErrors[index] = fmt.Errorf("delete %s pack %s: %w", item.kind, item.key, err)
				return nil
			}
			s.evictDeletedPack(ctx, item.key)
			deleted[index] = true
			return nil
		})
	}
	waitErr := group.Wait()

	for index, item := range pending {
		if deleted[index] {
			result.DeletedPackKeys = append(result.DeletedPackKeys, item.key)
			result.DeletedBytes += item.bytes
		}
	}

	joined := errors.Join(deleteErrors...)
	for _, extraErr := range []error{waitErr, cancelErr} {
		if extraErr != nil && !errors.Is(joined, extraErr) {
			joined = errors.Join(joined, extraErr)
		}
	}
	return joined
}

func partitionLiveEntries(entries []BlobEntry, liveBlobs map[[32]byte]struct{}) ([]BlobEntry, float64) {
	if len(liveBlobs) == 0 || len(entries) == 0 {
		return nil, 0
	}
	var liveStoredBytes, totalStoredBytes int64
	liveEntries := make([]BlobEntry, 0, len(entries))
	for _, entry := range entries {
		totalStoredBytes += int64(entry.StoredLength)
		if _, live := liveBlobs[entry.SHA256]; live {
			liveStoredBytes += int64(entry.StoredLength)
			liveEntries = append(liveEntries, entry)
		}
	}
	if len(liveEntries) == 0 {
		return nil, 0
	}
	if totalStoredBytes == 0 {
		return liveEntries, float64(len(liveEntries)) / float64(len(entries))
	}
	return liveEntries, float64(liveStoredBytes) / float64(totalStoredBytes)
}

func estimateV2PackSize(entries []BlobEntry) int64 {
	seen := make(map[[32]byte]struct{}, len(entries))
	size := int64(PackV2HeaderSize)
	for _, entry := range entries {
		if _, duplicate := seen[entry.SHA256]; duplicate {
			continue
		}
		seen[entry.SHA256] = struct{}{}
		size += int64(PackV2SlotSize) + int64(BlobItemHeaderSize) + int64(entry.StoredLength)
	}
	return size
}

func findCoveringPackForGC(
	packs []compactCandidate,
	packIndex int,
	packFile *PackFile,
	liveEntries []BlobEntry,
	liveBlobs map[[32]byte]struct{},
	now time.Time,
	deleteGracePeriod time.Duration,
	covers *packCoverWindow,
) (string, *PackFile, bool, bool, error) {
	pack := packs[packIndex]
	packDeadCount := len(packFile.Entries) - len(liveEntries)
	var coverKey string
	var coverFile *PackFile
	covered := false
	readyToDelete := false

	for _, candidateIndex := range covers.containing(packIndex) {
		candidate := packs[candidateIndex]
		candidateFile, err := covers.tableFor(candidate.key)
		if err != nil {
			return "", nil, false, false, err
		}
		if candidateFile.Version != VersionV2 {
			continue
		}
		if candidate.first == pack.first && candidate.last == pack.last {
			candidateLive, _ := partitionLiveEntries(candidateFile.Entries, liveBlobs)
			if len(candidateFile.Entries)-len(candidateLive) >= packDeadCount {
				continue
			}
		}
		if !packCoversEntries(candidateFile, liveEntries) {
			continue
		}
		covered = true
		if coverKey == "" {
			coverKey = candidate.key
			coverFile = candidateFile
		}
		if coverReadyForDelete(now, candidate.lastModified, deleteGracePeriod) {
			coverKey = candidate.key
			coverFile = candidateFile
			readyToDelete = true
			break
		}
	}
	return coverKey, coverFile, readyToDelete, covered, nil
}

func (s *Store) evictDeletedPack(ctx context.Context, packKey string) {
	s.RemoveLocalOnlyPack(packKey)
	s.mu.RLock()
	cache := s.tableCache
	s.mu.RUnlock()
	if cache != nil {
		cachePath := filepath.Join(cache.directory, path.Base(packKey))
		if err := os.Remove(cachePath); err != nil && !errors.Is(err, os.ErrNotExist) {
			scoped.Log(ctx).Error(err, "failed to remove deleted pack table cache entry", "path", cachePath)
		}
	}
}
