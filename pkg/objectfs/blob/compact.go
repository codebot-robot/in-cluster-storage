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
	"bufio"
	"cmp"
	"compress/zlib"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/gke-labs/in-cluster-storage/pkg/scoped"
	"github.com/gke-labs/in-cluster-storage/pkg/tempfile"
	"go.opentelemetry.io/otel/attribute"
	"golang.org/x/sync/errgroup"
)

const (
	// compactDeleteConcurrency bounds concurrent backend DeleteObject calls
	// during compaction cleanup, matching refreshIndexConcurrency.
	compactDeleteConcurrency = 16

	spanCompactPacks = "blob.CompactPacks"

	attributeCompactMaxInputPackBytes = "blob.compact.max_input_pack_bytes"
	attributeCompactTargetPackBytes   = "blob.compact.target_pack_bytes"
	attributeCompactCandidates        = "blob.compact.candidates"
	attributeCompactInputPacks        = "blob.compact.input_packs"
	attributeCompactOutputPackKey     = "blob.compact.output_pack_key"
	attributeCompactBlobs             = "blob.compact.blobs"
	attributeCompactBytesRead         = "blob.compact.bytes_read"
	attributeCompactBytesWritten      = "blob.compact.bytes_written"
)

// ErrInvalidCompactOptions reports invalid options passed to Store.CompactPacks.
var ErrInvalidCompactOptions = errors.New("invalid compact packs options")

// CompactPacksOptions configures a single pack compaction pass.
type CompactPacksOptions struct {
	VolumeID          string
	MaxInputPackBytes int64
	TargetPackBytes   int64
	// DeleteGracePeriod is the minimum age of a covering pack before covered
	// input packs are deleted from the backend. Zero deletes inputs immediately
	// after verification; negative values return ErrInvalidCompactOptions.
	DeleteGracePeriod time.Duration
	// LiveBlobs, when non-nil, enables liveness filtering during compaction:
	// for input packs whose upper pack-time bound is at or before LiveCutoff,
	// only blobs present in LiveBlobs are copied into the output pack. Packs
	// newer than LiveCutoff preserve all blobs so in-flight writes are never
	// dropped. LiveCutoff must be non-zero when LiveBlobs is non-nil.
	LiveBlobs  map[[32]byte]struct{}
	LiveCutoff time.Time
}

// CompactPacksResult summarizes a completed pack compaction pass.
type CompactPacksResult struct {
	InputPackKeys []string
	OutputPackKey string
	BlobsCopied   int64
	BytesRead     int64
	BytesWritten  int64
}

type compactCandidate struct {
	packRange
	size         int64
	lastModified time.Time
	indexed      bool
}

type compactInputPack struct {
	key     string
	entries []BlobEntry
}

// CompactPacks cleans up duplicate packs covered by another pack of the volume
// (deleting them only once a covering pack is at least DeleteGracePeriod old),
// then merges a contiguous run of neighbouring small version-2 packs under
// packs/<volume>/ into one sealed version-2 pack covering the union of their
// pack-time ranges with as many slots as unique entries. All valid listed packs
// under packs/<volume>/ are considered as potential covering packs (even if not
// yet present in the store's in-memory tables, such as after a controller
// restart). Covered-pack deletion also evaluates unindexed packs aged past a
// positive DeleteGracePeriod, while merging only considers already-indexed
// packs so a pass never races with a fresh upload whose index entry has not
// been recorded yet. After verifying the uploaded output table from the
// store, it updates the store's in-memory index and either deletes input packs
// immediately (when DeleteGracePeriod is zero) or leaves them for deletion on a
// later pass once the grace period elapses. Legacy packs under blobs/ are left
// alone.
func (s *Store) CompactPacks(ctx context.Context, options CompactPacksOptions) (CompactPacksResult, error) {
	ctx, span := scoped.StartSpan(ctx, spanCompactPacks,
		scoped.VolumeID(options.VolumeID),
		attribute.Int64(attributeCompactMaxInputPackBytes, options.MaxInputPackBytes),
		attribute.Int64(attributeCompactTargetPackBytes, options.TargetPackBytes),
	)
	result, candidates, err := s.compactPacks(ctx, options)
	span.SetAttributes(
		attribute.Int64(attributeCompactCandidates, candidates),
		attribute.Int64(attributeCompactInputPacks, int64(len(result.InputPackKeys))),
		attribute.String(attributeCompactOutputPackKey, result.OutputPackKey),
		attribute.Int64(attributeCompactBlobs, result.BlobsCopied),
		attribute.Int64(attributeCompactBytesRead, result.BytesRead),
		attribute.Int64(attributeCompactBytesWritten, result.BytesWritten),
	)
	scoped.EndSpan(span, &err)
	return result, err
}

func (s *Store) compactPacks(ctx context.Context, options CompactPacksOptions) (CompactPacksResult, int64, error) {
	if options.VolumeID == "" || strings.Contains(options.VolumeID, "/") {
		return CompactPacksResult{}, 0, fmt.Errorf("%w: volume ID %q must be non-empty and contain no '/'", ErrInvalidCompactOptions, options.VolumeID)
	}
	if options.MaxInputPackBytes <= 0 || options.TargetPackBytes <= 0 {
		return CompactPacksResult{}, 0, fmt.Errorf("%w: max input pack bytes (%d) and target pack bytes (%d) must be positive", ErrInvalidCompactOptions, options.MaxInputPackBytes, options.TargetPackBytes)
	}
	if options.TargetPackBytes <= options.MaxInputPackBytes {
		return CompactPacksResult{}, 0, fmt.Errorf("%w: target pack bytes (%d) must exceed max input pack bytes (%d)", ErrInvalidCompactOptions, options.TargetPackBytes, options.MaxInputPackBytes)
	}
	if options.TargetPackBytes > int64(math.MaxUint32)-options.MaxInputPackBytes {
		return CompactPacksResult{}, 0, fmt.Errorf("%w: target pack bytes (%d) plus max input pack bytes (%d) exceeds uint32 pack offset limit", ErrInvalidCompactOptions, options.TargetPackBytes, options.MaxInputPackBytes)
	}
	if options.DeleteGracePeriod < 0 {
		return CompactPacksResult{}, 0, fmt.Errorf("%w: delete grace period (%v) must be non-negative", ErrInvalidCompactOptions, options.DeleteGracePeriod)
	}
	if options.LiveBlobs != nil && options.LiveCutoff.IsZero() {
		return CompactPacksResult{}, 0, fmt.Errorf("%w: live cutoff must be non-zero when live blobs are provided", ErrInvalidCompactOptions)
	}
	unlock, lockError := s.lockVolumeCompaction(ctx, options.VolumeID)
	if lockError != nil {
		return CompactPacksResult{}, 0, lockError
	}
	defer unlock()
	var objects []ObjectEntry
	for object, err := range s.backend.ListObjects(ctx, "", "packs/"+options.VolumeID+"/") {
		if err != nil {
			return CompactPacksResult{}, 0, fmt.Errorf("list packs for volume %s: %w", options.VolumeID, err)
		}
		objects = append(objects, object)
	}
	s.mu.Lock()
	packs := make([]compactCandidate, 0, len(objects))
	for _, object := range objects {
		s.recordPackSizeLocked(object.Key, object.Size)
		_, indexed := s.packIndexes[object.Key]
		if parsedVolume, item, ok := parsePackKey(object.Key); ok && parsedVolume == options.VolumeID {
			packs = append(packs, compactCandidate{
				packRange:    item,
				size:         object.Size,
				lastModified: object.LastModified,
				indexed:      indexed,
			})
		}
	}
	s.mu.Unlock()
	for index := range packs {
		packs[index].size = s.logicalPackSize(ctx, packs[index].key, packs[index].size)
	}
	slices.SortFunc(packs, func(left, right compactCandidate) int {
		return cmp.Or(
			cmp.Compare(left.first, right.first),
			cmp.Compare(right.last, left.last),
			strings.Compare(left.key, right.key),
		)
	})

	var result CompactPacksResult
	loadedTables := make(map[string]*PackFile)
	loadTable := func(key string) (*PackFile, error) {
		if packFile, ok := loadedTables[key]; ok {
			return packFile, nil
		}
		packFile, rawTable, ok := s.loadLocalPackTable(ctx, key)
		if !ok {
			var loadErr error
			packFile, rawTable, loadErr = s.loadPackTable(ctx, key)
			if loadErr != nil {
				return nil, fmt.Errorf("load pack table %s: %w", key, loadErr)
			}
		}
		result.BytesRead += int64(len(rawTable))
		loadedTables[key] = packFile
		return packFile, nil
	}

	packs, err := s.deleteCoveredPacks(ctx, packs, options.DeleteGracePeriod, options.LiveBlobs, options.LiveCutoff, loadTable)
	if err != nil {
		return result, 0, err
	}
	run, candidateCount := selectCompactRun(packs, options.MaxInputPackBytes, options.TargetPackBytes)
	if len(run) < 2 {
		return result, candidateCount, nil
	}

	var inputs []compactInputPack
	var firstTime, lastTime int64
	hasBlobs := false
	for _, candidate := range run {
		packFile, loadErr := loadTable(candidate.key)
		if loadErr != nil {
			return result, candidateCount, loadErr
		}
		if packFile.Version == VersionV1 {
			continue
		}

		entries := filterCompactEntries(packFile.Entries, candidate.last, options.LiveBlobs, options.LiveCutoff)
		sort.Slice(entries, func(i, j int) bool { return entries[i].DataOffset < entries[j].DataOffset })
		if len(entries) > 0 {
			hasBlobs = true
		}
		if len(inputs) == 0 || candidate.first < firstTime {
			firstTime = candidate.first
		}
		if len(inputs) == 0 || candidate.last > lastTime {
			lastTime = candidate.last
		}
		inputs = append(inputs, compactInputPack{key: candidate.key, entries: entries})
		result.InputPackKeys = append(result.InputPackKeys, candidate.key)
	}
	if len(inputs) < 2 || !hasBlobs {
		return CompactPacksResult{BytesRead: result.BytesRead}, candidateCount, nil
	}

	writtenPack, err := s.writeCompactedPack(ctx, options.VolumeID, firstTime, lastTime, inputs)
	result.BytesRead += writtenPack.bytesRead
	if err != nil {
		return result, candidateCount, err
	}

	result.OutputPackKey = writtenPack.key
	result.BlobsCopied = writtenPack.blobsCopied
	result.BytesWritten = writtenPack.bytesWritten

	s.replacePacksInMemory(writtenPack.key, writtenPack.packFile, result.InputPackKeys)
	if options.DeleteGracePeriod == 0 {
		inputKeysToDelete := make([]string, 0, len(inputs))
		for _, input := range inputs {
			if input.key == writtenPack.key {
				continue
			}
			inputKeysToDelete = append(inputKeysToDelete, input.key)
		}
		if err := s.deletePacks(ctx, inputKeysToDelete, "input"); err != nil {
			return result, candidateCount, err
		}
	}
	return result, candidateCount, nil
}

type writtenPackResult struct {
	key          string
	packFile     *PackFile
	blobsCopied  int64
	bytesRead    int64
	bytesWritten int64
}

func (s *Store) writeCompactedPack(ctx context.Context, volumeID string, firstTime, lastTime int64, inputs []compactInputPack) (writtenPackResult, error) {
	unique := make(map[[32]byte]struct{})
	for _, input := range inputs {
		for _, entry := range input.entries {
			unique[entry.SHA256] = struct{}{}
		}
	}

	tempPackFile, err := tempfile.Create("", "objectfs-pack-compact-*")
	if err != nil {
		return writtenPackResult{}, fmt.Errorf("create temp packfile: %w", err)
	}
	defer tempPackFile.CloseAndLog(ctx)

	outputPack, err := NewIncrementalPackFromFile(tempPackFile.File, uint32(len(unique)))
	if err != nil {
		return writtenPackResult{}, fmt.Errorf("initialize output pack: %w", err)
	}

	var result writtenPackResult
	written := make(map[[32]byte]bool, len(unique))
	for _, input := range inputs {
		bytesRead, copyErr := s.copyInputPack(ctx, input, outputPack, written)
		result.bytesRead += bytesRead
		if copyErr != nil {
			return result, copyErr
		}
	}
	if err := outputPack.seal(ctx, false); err != nil {
		return result, fmt.Errorf("seal output pack: %w", err)
	}
	if _, err := tempPackFile.Seek(0, io.SeekStart); err != nil {
		return result, fmt.Errorf("seek sealed packfile: %w", err)
	}
	packHasher := sha256.New()
	bytesWritten, err := io.Copy(packHasher, tempPackFile.File)
	if err != nil {
		return result, fmt.Errorf("hash sealed packfile: %w", err)
	}
	if _, err := tempPackFile.Seek(0, io.SeekStart); err != nil {
		return result, fmt.Errorf("rewind sealed packfile: %w", err)
	}

	outputPackKey := PackKey(volumeID, time.Unix(0, firstTime), time.Unix(0, lastTime), hex.EncodeToString(packHasher.Sum(nil)))
	packStream := NewByteStreamFromReadSeekCloser(tempPackFile, bytesWritten)
	if _, err := s.putPackObject(ctx, outputPackKey, packStream); err != nil {
		return result, fmt.Errorf("write output packfile %s: %w", outputPackKey, err)
	}
	if err := packStream.Close(); err != nil {
		return result, fmt.Errorf("close packfile stream %s: %w", outputPackKey, err)
	}

	verifiedOutput, rawOutputTable, err := s.loadPackTable(ctx, outputPackKey)
	if err != nil {
		return result, fmt.Errorf("verify output pack table %s: %w", outputPackKey, err)
	}
	result.bytesRead += int64(len(rawOutputTable))
	for _, input := range inputs {
		if !packCoversEntries(verifiedOutput, input.entries) {
			return result, fmt.Errorf("output pack %s missing entries from input %s", outputPackKey, input.key)
		}
	}

	result.key = outputPackKey
	result.packFile = verifiedOutput
	result.blobsCopied = int64(outputPack.Count())
	result.bytesWritten = bytesWritten
	return result, nil
}

func filterCompactEntries(entries []BlobEntry, packLastUnixNano int64, liveBlobs map[[32]byte]struct{}, liveCutoff time.Time) []BlobEntry {
	if liveBlobs == nil || packLastUnixNano > liveCutoff.UnixNano() {
		return append([]BlobEntry(nil), entries...)
	}
	kept := make([]BlobEntry, 0, len(entries))
	for _, entry := range entries {
		if _, live := liveBlobs[entry.SHA256]; live {
			kept = append(kept, entry)
		}
	}
	return kept
}

func (s *Store) lockVolumeCompaction(ctx context.Context, volumeID string) (func(), error) {
	for {
		s.compactMu.Lock()
		wait := s.compactingVolumes[volumeID]
		if wait == nil {
			if err := ctx.Err(); err != nil {
				s.compactMu.Unlock()
				return nil, err
			}
			done := make(chan struct{})
			if s.compactingVolumes == nil {
				s.compactingVolumes = make(map[string]chan struct{})
			}
			s.compactingVolumes[volumeID] = done
			s.compactMu.Unlock()
			return func() {
				s.compactMu.Lock()
				delete(s.compactingVolumes, volumeID)
				close(done)
				s.compactMu.Unlock()
			}, nil
		}
		s.compactMu.Unlock()

		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-wait:
		}
	}
}

func packCoversEntries(cover *PackFile, entries []BlobEntry) bool {
	if cover.Version != VersionV2 {
		return false
	}
	for _, entry := range entries {
		matched, found := cover.Lookup(entry.SHA256)
		if !found || matched.FinalLength != entry.FinalLength {
			return false
		}
	}
	return true
}

func coverReadyForDelete(now, coverLastModified time.Time, deleteGracePeriod time.Duration) bool {
	if deleteGracePeriod <= 0 {
		return true
	}
	if coverLastModified.IsZero() {
		return false
	}
	return now.Sub(coverLastModified) >= deleteGracePeriod
}

type activeCover struct {
	index    int
	deferred bool
}

type packCoverageDecision struct {
	covered          bool
	readyToDelete    bool
	routingCoverKey  string
	routingCoverFile *PackFile
}

func (s *Store) deleteCoveredPacks(
	ctx context.Context,
	packs []compactCandidate,
	deleteGracePeriod time.Duration,
	liveBlobs map[[32]byte]struct{},
	liveCutoff time.Time,
	loadTable func(string) (*PackFile, error),
) ([]compactCandidate, error) {
	now := s.now()
	surviving := make([]compactCandidate, 0, len(packs))
	var active []activeCover
	var coveredToDelete []string
	for packIndex, pack := range packs {
		var containing []activeCover
		active, containing = collectContainingCovers(packs, active, packIndex)

		var decision packCoverageDecision
		eligibleForCoveredDelete := pack.indexed || (deleteGracePeriod > 0 && coverReadyForDelete(now, pack.lastModified, deleteGracePeriod))
		if eligibleForCoveredDelete && len(containing) > 0 {
			packFile, err := loadTable(pack.key)
			if err != nil {
				return nil, err
			}
			if packFile.Version == VersionV2 {
				decision, err = evaluatePackCoverage(
					packs, pack, packFile, containing, now, deleteGracePeriod, liveBlobs, liveCutoff, loadTable,
				)
				if err != nil {
					return nil, err
				}
				if decision.covered {
					s.replacePacksInMemory(decision.routingCoverKey, decision.routingCoverFile, []string{pack.key})
					if decision.readyToDelete {
						coveredToDelete = append(coveredToDelete, pack.key)
					}
				}
			}
		}
		if !decision.covered {
			surviving = append(surviving, pack)
			active = append(active, activeCover{index: packIndex})
		} else if !decision.readyToDelete {
			active = append(active, activeCover{index: packIndex, deferred: true})
		}
	}
	if err := s.deletePacks(ctx, coveredToDelete, "covered"); err != nil {
		return nil, err
	}
	return surviving, nil
}

type packDeleteTarget struct {
	key   string
	bytes int64
	kind  string
}

func (s *Store) deletePackTargets(ctx context.Context, targets []packDeleteTarget) ([]bool, error) {
	if len(targets) == 0 {
		return nil, nil
	}
	var group errgroup.Group
	group.SetLimit(compactDeleteConcurrency)
	deleted := make([]bool, len(targets))
	deleteErrors := make([]error, len(targets))
	var cancelErr error

	for index, target := range targets {
		if err := ctx.Err(); err != nil {
			cancelErr = err
			break
		}
		group.Go(func() error {
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := s.backend.DeleteObject(ctx, "", target.key); err != nil {
				deleteErrors[index] = fmt.Errorf("delete %s pack %s: %w", target.kind, target.key, err)
				return nil
			}
			s.evictDeletedPack(ctx, target.key)
			deleted[index] = true
			return nil
		})
	}
	waitErr := group.Wait()

	joined := errors.Join(deleteErrors...)
	for _, extraErr := range []error{waitErr, cancelErr} {
		if extraErr != nil && !errors.Is(joined, extraErr) {
			joined = errors.Join(joined, extraErr)
		}
	}
	return deleted, joined
}

func (s *Store) deletePacks(ctx context.Context, packKeys []string, kind string) error {
	targets := make([]packDeleteTarget, len(packKeys))
	for index, packKey := range packKeys {
		targets[index] = packDeleteTarget{key: packKey, kind: kind}
	}
	_, err := s.deletePackTargets(ctx, targets)
	return err
}

func collectContainingCovers(packs []compactCandidate, active []activeCover, packIndex int) ([]activeCover, []activeCover) {
	pack := packs[packIndex]
	keptActive := active[:0]
	var containing []activeCover
	for _, entry := range active {
		cover := packs[entry.index]
		if cover.last < pack.first {
			continue
		}
		keptActive = append(keptActive, entry)
		if cover.last >= pack.last {
			// Skip equal-range deferred covers so equal-range packs cannot form a coverage cycle.
			if entry.deferred && cover.first == pack.first && cover.last == pack.last {
				continue
			}
			containing = append(containing, entry)
		}
	}
	for successorIndex := packIndex + 1; successorIndex < len(packs) && packs[successorIndex].first == pack.first && packs[successorIndex].last == pack.last; successorIndex++ {
		containing = append(containing, activeCover{index: successorIndex})
	}
	return keptActive, containing
}

func evaluatePackCoverage(
	packs []compactCandidate,
	pack compactCandidate,
	packFile *PackFile,
	containing []activeCover,
	now time.Time,
	deleteGracePeriod time.Duration,
	liveBlobs map[[32]byte]struct{},
	liveCutoff time.Time,
	loadTable func(string) (*PackFile, error),
) (packCoverageDecision, error) {
	livenessFiltered := liveBlobs != nil && pack.last <= liveCutoff.UnixNano()
	requiredEntries := filterCompactEntries(packFile.Entries, pack.last, liveBlobs, liveCutoff)
	packDeadCount := len(packFile.Entries) - len(requiredEntries)

	var decision packCoverageDecision
	routingIsSurviving := false
	for _, entry := range containing {
		cover := packs[entry.index]
		coverFile, err := loadTable(cover.key)
		if err != nil {
			return packCoverageDecision{}, err
		}
		if cover.first == pack.first && cover.last == pack.last {
			if livenessFiltered {
				coverRequired := filterCompactEntries(coverFile.Entries, cover.last, liveBlobs, liveCutoff)
				if len(coverFile.Entries)-len(coverRequired) > packDeadCount {
					continue
				}
			} else if len(coverFile.Entries) > len(packFile.Entries) {
				// Never let a larger un-rewritten pack cover or delete a smaller GC-rewritten pack.
				continue
			} else if len(coverFile.Entries) < len(packFile.Entries) {
				// Without liveBlobs, defer an older pack superseded by a smaller equal-range
				// rewrite without deleting it so background compaction does not re-merge its dead blobs.
				if packCoversEntries(packFile, coverFile.Entries) {
					decision.covered = true
					if decision.routingCoverKey == "" || (!entry.deferred && !routingIsSurviving) {
						decision.routingCoverKey = cover.key
						decision.routingCoverFile = coverFile
						routingIsSurviving = !entry.deferred
					}
				}
				continue
			}
		}
		if !packCoversEntries(coverFile, requiredEntries) {
			continue
		}
		decision.covered = true
		if decision.routingCoverKey == "" || (!entry.deferred && !routingIsSurviving) {
			decision.routingCoverKey = cover.key
			decision.routingCoverFile = coverFile
			routingIsSurviving = !entry.deferred
		}
		if coverReadyForDelete(now, cover.lastModified, deleteGracePeriod) {
			decision.readyToDelete = true
		}
		if decision.readyToDelete && routingIsSurviving {
			break
		}
	}
	return decision, nil
}

// replacePacksInMemory routes in-memory lookups from removedKeys to coverKey.
// removedKeys remain in packIndexes until deleted from the backend so later
// compaction passes still see them for deferred deletion and RefreshIndexes
// does not re-download their tables.
func (s *Store) replacePacksInMemory(coverKey string, coverPack *PackFile, removedKeys []string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, removedKey := range removedKeys {
		if removedKey == coverKey {
			continue
		}
		delete(s.localPacks, removedKey)
		s.removePackRangeLocked(removedKey)
	}
	s.recordPackRangeLocked(coverKey)
	s.indexPackLocked(coverKey, coverPack.Version, coverPack.Entries)
}

func selectCompactRun(packs []compactCandidate, maxInputPackBytes, targetPackBytes int64) ([]compactCandidate, int64) {
	var candidateCount int64
	var chosen, current []compactCandidate
	var currentBytes int64

	finishRun := func() {
		if chosen == nil && len(current) >= 2 {
			chosen = current
		}
		current, currentBytes = nil, 0
	}

	for _, pack := range packs {
		if !pack.indexed || pack.size >= maxInputPackBytes {
			finishRun()
			continue
		}
		candidateCount++
		if chosen != nil {
			continue
		}
		current = append(current, pack)
		currentBytes += pack.size
		if len(current) >= 2 && currentBytes >= targetPackBytes {
			finishRun()
		}
	}
	finishRun()
	return chosen, candidateCount
}

func (s *Store) localPack(packKey string) *IncrementalPack {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.localPacks[packKey]
}

func logLocalPackFallback(ctx context.Context, packKey, operation string, err error) {
	if errors.Is(err, ErrPackClosed) || errors.Is(err, os.ErrNotExist) {
		scoped.Log(ctx).V(2).Info("local pack unavailable, falling back to backend", "operation", operation, "pack", packKey, "err", err)
		return
	}
	scoped.Log(ctx).Info("local pack read failed, falling back to backend", "operation", operation, "pack", packKey, "err", err)
}

func (s *Store) loadLocalPackTable(ctx context.Context, packKey string) (*PackFile, []byte, bool) {
	localPack := s.localPack(packKey)
	if localPack == nil {
		return nil, nil, false
	}
	packFile, rawTable, err := localPack.readTable()
	if err != nil {
		logLocalPackFallback(ctx, packKey, "table", err)
		return nil, nil, false
	}
	return packFile, rawTable, true
}

func (s *Store) openLocalPackStream(ctx context.Context, packKey string, firstOffset, rangeLength int64) (io.Reader, func(error) error, bool) {
	localPack := s.localPack(packKey)
	if localPack == nil {
		return nil, nil, false
	}
	reader, finishStream, err := localPack.openRange(firstOffset, rangeLength)
	if err != nil {
		logLocalPackFallback(ctx, packKey, "stream", err)
		return nil, nil, false
	}
	return reader, finishStream, true
}

func (s *Store) copyInputPack(ctx context.Context, pack compactInputPack, outputPack *IncrementalPack, written map[[32]byte]bool) (int64, error) {
	if len(pack.entries) == 0 {
		return 0, nil
	}
	firstOffset := int64(pack.entries[0].DataOffset)
	lastEntry := pack.entries[len(pack.entries)-1]
	rangeLength := int64(lastEntry.DataOffset) + int64(lastEntry.StoredLength) - firstOffset

	reader, finishStream, ok := s.openLocalPackStream(ctx, pack.key, firstOffset, rangeLength)
	if !ok {
		var err error
		reader, finishStream, err = s.openPackStream(ctx, pack.key, firstOffset, rangeLength)
		if err != nil {
			return 0, err
		}
	}

	var bytesRead int64
	streamOffset := firstOffset
	for _, entry := range pack.entries {
		entryOffset := int64(entry.DataOffset)
		if gap := entryOffset - streamOffset; gap > 0 {
			skipped, err := io.CopyN(io.Discard, reader, gap)
			bytesRead += skipped
			if err != nil {
				return bytesRead, finishStream(fmt.Errorf("skip gap in pack %s at offset %d: %w", pack.key, streamOffset, err))
			}
			streamOffset += gap
		}

		if written[entry.SHA256] {
			readPayload, err := verifyAndCopyBlob(reader, io.Discard, entry)
			bytesRead += readPayload
			if err != nil {
				return bytesRead, finishStream(fmt.Errorf("pack %s: %w", pack.key, err))
			}
		} else {
			var readPayload int64
			_, err := outputPack.appendStream(entry.SHA256, entry.Encoding, entry.StoredLength, entry.FinalLength, func(destination io.Writer) error {
				var verifyErr error
				readPayload, verifyErr = verifyAndCopyBlob(reader, destination, entry)
				return verifyErr
			})
			bytesRead += readPayload
			if err != nil {
				return bytesRead, finishStream(fmt.Errorf("pack %s: %w", pack.key, err))
			}
			written[entry.SHA256] = true
		}
		streamOffset = entryOffset + int64(entry.StoredLength)
	}
	return bytesRead, finishStream(nil)
}

func verifyAndCopyBlob(source io.Reader, destination io.Writer, entry BlobEntry) (int64, error) {
	payloadLength := int64(entry.StoredLength)
	limited := &io.LimitedReader{R: source, N: payloadLength}
	err := verifyAndCopyPayload(limited, destination, entry.SHA256, entry.Encoding, int64(entry.FinalLength))
	readBytes := payloadLength - limited.N
	if err != nil {
		return readBytes, err
	}
	if limited.N != 0 {
		return readBytes, fmt.Errorf("blob %x has %d unread payload bytes", entry.SHA256, limited.N)
	}
	return readBytes, nil
}

func verifyAndCopyPayload(source io.Reader, destination io.Writer, expectedSHA [32]byte, encoding uint32, finalLength int64) error {
	hasher := sha256.New()
	var decodedBytes int64
	var err error

	switch encoding {
	case EncodingRaw, EncodingChunked:
		decodedBytes, err = io.Copy(io.MultiWriter(destination, hasher), source)
	case EncodingCompressed:
		buffered := bufio.NewReader(io.TeeReader(source, destination))
		var zlibReader io.ReadCloser
		zlibReader, err = zlib.NewReader(buffered)
		if err == nil {
			decodedBytes, err = io.Copy(hasher, zlibReader)
			err = errors.Join(err, zlibReader.Close())
			if err == nil {
				var trailing [1]byte
				if count, trailErr := buffered.Read(trailing[:]); count > 0 {
					err = errors.New("unexpected trailing bytes after zlib stream")
				} else if trailErr != nil && trailErr != io.EOF {
					err = trailErr
				}
			}
		}
	default:
		return fmt.Errorf("blob %x unsupported encoding %d", expectedSHA, encoding)
	}
	if err != nil {
		return fmt.Errorf("verify blob %x: %w", expectedSHA, err)
	}
	if decodedBytes != finalLength {
		return fmt.Errorf("blob %x length mismatch: got %d, want %d", expectedSHA, decodedBytes, finalLength)
	}
	var actualSHA [32]byte
	copy(actualSHA[:], hasher.Sum(nil))
	if actualSHA != expectedSHA {
		return fmt.Errorf("blob %x checksum mismatch: got %x", expectedSHA, actualSHA)
	}
	return nil
}
