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
	"context"
	"errors"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/gke-labs/in-cluster-storage/pkg/scoped"
	"go.opentelemetry.io/otel/attribute"
)

const (
	spanGarbageCollectPacks = "blob.GarbageCollectPacks"

	attributeGarbageCollectDryRun            = "blob.gc.dry_run"
	attributeGarbageCollectGracePeriod       = "blob.gc.grace_period_seconds"
	attributeGarbageCollectPacksScanned      = "blob.gc.packs_scanned"
	attributeGarbageCollectPacksSkippedGrace = "blob.gc.packs_skipped_grace"
	attributeGarbageCollectPacksRetained     = "blob.gc.packs_retained"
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
}

// GarbageCollectPacksResult summarizes a completed per-volume pack garbage collection pass.
type GarbageCollectPacksResult struct {
	PacksScanned      int64
	PacksSkippedGrace int64
	PacksRetained     int64
	CandidatePackKeys []string
	DeletedPackKeys   []string
	ReclaimableBytes  int64
	DeletedBytes      int64
}

type garbageCollectPack struct {
	packRange
	size int64
}

// GarbageCollectPacks scans packs under packs/<VolumeID>/, skips packs whose upper
// pack-time bound is newer than now - GracePeriod, and identifies packs whose table
// contains zero blobs in LiveBlobs. When DryRun is false, those unreferenced packs
// are deleted from object storage and evicted from the store's in-memory pack index.
// Serialized per-volume with Store.CompactPacks.
func (s *Store) GarbageCollectPacks(ctx context.Context, options GarbageCollectPacksOptions) (GarbageCollectPacksResult, error) {
	ctx, span := scoped.StartSpan(ctx, spanGarbageCollectPacks,
		scoped.VolumeID(options.VolumeID),
		attribute.Bool(attributeGarbageCollectDryRun, options.DryRun),
		attribute.Int64(attributeGarbageCollectGracePeriod, int64(options.GracePeriod/time.Second)),
	)
	result, err := s.garbageCollectPacks(ctx, options)
	span.SetAttributes(
		attribute.Int64(attributeGarbageCollectPacksScanned, result.PacksScanned),
		attribute.Int64(attributeGarbageCollectPacksSkippedGrace, result.PacksSkippedGrace),
		attribute.Int64(attributeGarbageCollectPacksRetained, result.PacksRetained),
		attribute.Int64(attributeGarbageCollectCandidatePacks, int64(len(result.CandidatePackKeys))),
		attribute.Int64(attributeGarbageCollectDeletedPacks, int64(len(result.DeletedPackKeys))),
		attribute.Int64(attributeGarbageCollectReclaimableBytes, result.ReclaimableBytes),
		attribute.Int64(attributeGarbageCollectDeletedBytes, result.DeletedBytes),
	)
	scoped.EndSpan(span, &err)
	return result, err
}

func (s *Store) garbageCollectPacks(ctx context.Context, options GarbageCollectPacksOptions) (GarbageCollectPacksResult, error) {
	if options.VolumeID == "" || strings.Contains(options.VolumeID, "/") {
		return GarbageCollectPacksResult{}, fmt.Errorf("%w: volume ID %q must be non-empty and contain no '/'", ErrInvalidGarbageCollectOptions, options.VolumeID)
	}
	if options.GracePeriod < 0 {
		return GarbageCollectPacksResult{}, fmt.Errorf("%w: grace period (%v) must be non-negative", ErrInvalidGarbageCollectOptions, options.GracePeriod)
	}

	unlock, lockError := s.lockVolumeCompaction(ctx, options.VolumeID)
	if lockError != nil {
		return GarbageCollectPacksResult{}, lockError
	}
	defer unlock()

	var packs []garbageCollectPack
	for object, err := range s.backend.ListObjects(ctx, "", "packs/"+options.VolumeID+"/") {
		if err != nil {
			return GarbageCollectPacksResult{}, fmt.Errorf("list packs for volume %s: %w", options.VolumeID, err)
		}
		if parsedVolume, item, ok := parsePackKey(object.Key); ok && parsedVolume == options.VolumeID {
			packs = append(packs, garbageCollectPack{packRange: item, size: object.Size})
		}
	}
	slices.SortFunc(packs, func(left, right garbageCollectPack) int {
		return comparePackRanges(left.packRange, right.packRange)
	})

	now := options.Now
	if now.IsZero() {
		now = s.now()
	}
	cutoffUnixNano := now.Add(-options.GracePeriod).UnixNano()
	var result GarbageCollectPacksResult
	for _, pack := range packs {
		if err := ctx.Err(); err != nil {
			return result, err
		}
		result.PacksScanned++
		if pack.last > cutoffUnixNano {
			result.PacksSkippedGrace++
			continue
		}

		packFile, _, err := s.loadCandidatePackTable(ctx, pack.key)
		if err != nil {
			return result, fmt.Errorf("load pack table %s: %w", pack.key, err)
		}
		if packHasLiveBlob(packFile.Entries, options.LiveBlobs) {
			result.PacksRetained++
			continue
		}

		result.CandidatePackKeys = append(result.CandidatePackKeys, pack.key)
		result.ReclaimableBytes += pack.size
		if options.DryRun {
			continue
		}

		if err := s.backend.DeleteObject(ctx, "", pack.key); err != nil {
			return result, fmt.Errorf("delete unreferenced pack %s: %w", pack.key, err)
		}
		s.evictDeletedPack(ctx, pack.key)
		result.DeletedPackKeys = append(result.DeletedPackKeys, pack.key)
		result.DeletedBytes += pack.size
	}
	return result, nil
}

func packHasLiveBlob(entries []BlobEntry, liveBlobs map[[32]byte]struct{}) bool {
	if len(liveBlobs) == 0 {
		return false
	}
	for _, entry := range entries {
		if _, live := liveBlobs[entry.SHA256]; live {
			return true
		}
	}
	return false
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
