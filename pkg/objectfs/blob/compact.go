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
	"cmp"
	"compress/zlib"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/gke-labs/in-cluster-storage/pkg/scoped"
	"github.com/gke-labs/in-cluster-storage/pkg/tempfile"
	"go.opentelemetry.io/otel/attribute"
)

const (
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
	size int64
}

type compactInputPack struct {
	key     string
	entries []BlobEntry
}

// deleteLease tracks safeToDeleteUntil, the time until which pack deletes are
// known to be safe, obtained from a check that the stream server answered. A
// controller that has lost the volume's writer lock without noticing must not
// delete packs under the new owner. Because the stream server grants the lock
// to another controller only after the grace period, deletes remain safe for a
// fraction of that period after a successful check. Once safeToDeleteUntil has
// passed, ensure runs the check again before the next delete; a failed check
// stops the pass with nothing further deleted. Each delete carries
// safeToDeleteUntil as its context deadline.
type deleteLease struct {
	check             func(context.Context) (time.Time, error)
	safeToDeleteUntil time.Time
}

func (l *deleteLease) ensure(ctx context.Context) error {
	if time.Now().Before(l.safeToDeleteUntil) {
		return nil
	}
	safeToDeleteUntil, err := l.check(ctx)
	if err != nil {
		return err
	}
	l.safeToDeleteUntil = safeToDeleteUntil
	return nil
}

func (l *deleteLease) deleteObject(ctx context.Context, backend ObjectStorageBackend, kind, key string) error {
	if err := l.ensure(ctx); err != nil {
		return err
	}
	deleteCtx, cancel := context.WithDeadline(ctx, l.safeToDeleteUntil)
	err := backend.DeleteObject(deleteCtx, "", key)
	cancel()
	if err != nil {
		return fmt.Errorf("delete %s %s: %w", kind, key, err)
	}
	return nil
}

// CompactPacks cleans up duplicate packs covered by another pack of the volume,
// then merges a contiguous run of neighbouring small version-2 packs under
// packs/<volume>/ into one sealed version-2 pack covering the union of their
// pack-time ranges with as many slots as unique entries. Only packs already
// recorded in the store's in-memory tables are considered so a pass never races
// with an upload whose index entry has not been recorded yet. After verifying
// the uploaded output table from the store, it updates the store's in-memory
// index and deletes the input packs. Legacy packs under blobs/ are left alone.
//
// beforeDelete is required and returns the deadline by which deletes must
// finish. It is called before each delete phase and again before a delete if
// the deadline has passed. Each delete runs with that deadline as its context
// deadline; an error from beforeDelete or a delete stops the pass.
func (s *Store) CompactPacks(ctx context.Context, options CompactPacksOptions, beforeDelete func(context.Context) (time.Time, error)) (CompactPacksResult, error) {
	ctx, span := scoped.StartSpan(ctx, spanCompactPacks,
		scoped.VolumeID(options.VolumeID),
		attribute.Int64(attributeCompactMaxInputPackBytes, options.MaxInputPackBytes),
		attribute.Int64(attributeCompactTargetPackBytes, options.TargetPackBytes),
	)
	result, candidates, err := s.compactPacks(ctx, options, beforeDelete)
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

func (s *Store) compactPacks(ctx context.Context, options CompactPacksOptions, beforeDelete func(context.Context) (time.Time, error)) (CompactPacksResult, int64, error) {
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
	var objects []ObjectEntry
	for object, err := range s.backend.ListObjects(ctx, "", "packs/"+options.VolumeID+"/") {
		if err != nil {
			return CompactPacksResult{}, 0, fmt.Errorf("list packs for volume %s: %w", options.VolumeID, err)
		}
		objects = append(objects, object)
	}
	s.mu.RLock()
	packs := make([]compactCandidate, 0, len(objects))
	for _, object := range objects {
		if _, indexed := s.packIndexes[object.Key]; !indexed {
			continue
		}
		if parsedVolume, item, ok := parsePackKey(object.Key); ok && parsedVolume == options.VolumeID {
			packs = append(packs, compactCandidate{packRange: item, size: object.Size})
		}
	}
	s.mu.RUnlock()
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
		packFile, rawTable, loadErr := s.loadPackTable(ctx, key)
		if loadErr != nil {
			return nil, fmt.Errorf("load pack table %s: %w", key, loadErr)
		}
		result.BytesRead += int64(len(rawTable))
		loadedTables[key] = packFile
		return packFile, nil
	}

	packs, err := s.deleteCoveredPacks(ctx, packs, loadTable, beforeDelete)
	if err != nil {
		return result, 0, err
	}
	run, candidateCount := selectCompactRun(packs, options.MaxInputPackBytes, options.TargetPackBytes)
	if len(run) < 2 {
		return result, candidateCount, nil
	}

	var inputs []compactInputPack
	var firstTime, lastTime int64
	written := make(map[[32]byte]bool)
	for _, candidate := range run {
		packFile, loadErr := loadTable(candidate.key)
		if loadErr != nil {
			return result, candidateCount, loadErr
		}
		if packFile.Version == VersionV1 {
			continue
		}

		entries := append([]BlobEntry(nil), packFile.Entries...)
		sort.Slice(entries, func(i, j int) bool { return entries[i].DataOffset < entries[j].DataOffset })
		for _, entry := range entries {
			written[entry.SHA256] = false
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
	if len(inputs) < 2 || len(written) == 0 {
		return CompactPacksResult{BytesRead: result.BytesRead}, candidateCount, nil
	}

	tempPackFile, err := tempfile.Create("", "objectfs-pack-compact-*")
	if err != nil {
		return result, candidateCount, fmt.Errorf("create temp packfile: %w", err)
	}
	defer tempPackFile.CloseAndLog(ctx)

	outputPack, err := NewIncrementalPackFromFile(tempPackFile.File, uint32(len(written)))
	if err != nil {
		return result, candidateCount, fmt.Errorf("initialize output pack: %w", err)
	}

	for _, input := range inputs {
		bytesRead, copyErr := s.copyInputPack(ctx, input, outputPack, written)
		result.BytesRead += bytesRead
		if copyErr != nil {
			return result, candidateCount, copyErr
		}
	}
	if err := outputPack.seal(ctx, false); err != nil {
		return result, candidateCount, fmt.Errorf("seal output pack: %w", err)
	}
	if _, err := tempPackFile.Seek(0, io.SeekStart); err != nil {
		return result, candidateCount, fmt.Errorf("seek sealed packfile: %w", err)
	}
	packHasher := sha256.New()
	bytesWritten, err := io.Copy(packHasher, tempPackFile.File)
	if err != nil {
		return result, candidateCount, fmt.Errorf("hash sealed packfile: %w", err)
	}
	if _, err := tempPackFile.Seek(0, io.SeekStart); err != nil {
		return result, candidateCount, fmt.Errorf("rewind sealed packfile: %w", err)
	}

	outputPackKey := PackKey(options.VolumeID, time.Unix(0, firstTime), time.Unix(0, lastTime), hex.EncodeToString(packHasher.Sum(nil)))
	packStream := NewByteStreamFromReadSeekCloser(tempPackFile, bytesWritten)
	if _, err := s.backend.PutObject(ctx, "", outputPackKey, packStream); err != nil {
		return result, candidateCount, fmt.Errorf("write output packfile %s: %w", outputPackKey, err)
	}
	if err := packStream.Close(); err != nil {
		return result, candidateCount, fmt.Errorf("close packfile stream %s: %w", outputPackKey, err)
	}

	verifiedOutput, rawOutputTable, err := s.loadPackTable(ctx, outputPackKey)
	if err != nil {
		return result, candidateCount, fmt.Errorf("verify output pack table %s: %w", outputPackKey, err)
	}
	result.BytesRead += int64(len(rawOutputTable))
	for _, input := range inputs {
		if !packCoversEntries(verifiedOutput, input.entries) {
			return result, candidateCount, fmt.Errorf("output pack %s missing entries from input %s", outputPackKey, input.key)
		}
	}
	lease := deleteLease{check: beforeDelete}
	if err := lease.ensure(ctx); err != nil {
		return result, candidateCount, err
	}

	result.OutputPackKey = outputPackKey
	result.BlobsCopied = int64(outputPack.Count())
	result.BytesWritten = bytesWritten

	s.replacePacksInMemory(outputPackKey, verifiedOutput, result.InputPackKeys)
	for _, input := range inputs {
		if input.key == outputPackKey {
			continue
		}
		if err := lease.deleteObject(ctx, s.backend, "input pack", input.key); err != nil {
			return result, candidateCount, err
		}
	}
	return result, candidateCount, nil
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

func (s *Store) deleteCoveredPacks(ctx context.Context, packs []compactCandidate, loadTable func(string) (*PackFile, error), beforeDelete func(context.Context) (time.Time, error)) ([]compactCandidate, error) {
	lease := deleteLease{check: beforeDelete}
	surviving := make([]compactCandidate, 0, len(packs))
	var active []int
	for i, pack := range packs {
		keptActive := active[:0]
		var containing []int
		for _, activeIndex := range active {
			if packs[activeIndex].last >= pack.first {
				keptActive = append(keptActive, activeIndex)
				if packs[activeIndex].last >= pack.last {
					containing = append(containing, activeIndex)
				}
			}
		}
		active = keptActive
		for j := i + 1; j < len(packs) && packs[j].first == pack.first && packs[j].last == pack.last; j++ {
			containing = append(containing, j)
		}

		covered := false
		if len(containing) > 0 {
			packFile, err := loadTable(pack.key)
			if err != nil {
				return nil, err
			}
			if packFile.Version == VersionV2 {
				for _, coverIndex := range containing {
					coverKey := packs[coverIndex].key
					coverFile, err := loadTable(coverKey)
					if err != nil {
						return nil, err
					}
					if packCoversEntries(coverFile, packFile.Entries) {
						if err := lease.ensure(ctx); err != nil {
							return nil, err
						}
						s.replacePacksInMemory(coverKey, coverFile, []string{pack.key})
						if err := lease.deleteObject(ctx, s.backend, "covered pack", pack.key); err != nil {
							return nil, err
						}
						covered = true
						break
					}
				}
			}
		}
		if !covered {
			surviving = append(surviving, pack)
			active = append(active, i)
		}
	}
	return surviving, nil
}

func (s *Store) replacePacksInMemory(coverKey string, coverPack *PackFile, removedKeys []string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, removedKey := range removedKeys {
		if removedKey == coverKey {
			continue
		}
		delete(s.packIndexes, removedKey)
		delete(s.localPacks, removedKey)
		if volumeID, item, ok := parsePackKey(removedKey); ok {
			ranges := s.volumePacks[volumeID]
			if index, found := slices.BinarySearchFunc(ranges, item, comparePackRanges); found {
				ranges = slices.Delete(ranges, index, index+1)
				if len(ranges) == 0 {
					delete(s.volumePacks, volumeID)
				} else {
					s.volumePacks[volumeID] = ranges
				}
			}
		}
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
		if pack.size >= maxInputPackBytes {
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

func (s *Store) copyInputPack(ctx context.Context, pack compactInputPack, outputPack *IncrementalPack, written map[[32]byte]bool) (int64, error) {
	if len(pack.entries) == 0 {
		return 0, nil
	}
	firstOffset := int64(pack.entries[0].DataOffset)
	lastEntry := pack.entries[len(pack.entries)-1]
	rangeLength := int64(lastEntry.DataOffset) + int64(lastEntry.StoredLength) - firstOffset

	var reader io.Reader = bytes.NewReader(nil)
	finishStream := func(readErr error) error { return readErr }
	if rangeLength > 0 {
		pipeReader, pipeWriter := io.Pipe()
		getCtx, cancelGet := context.WithCancel(ctx)
		getErrorChannel := make(chan error, 1)
		go func() {
			_, getErr := s.backend.GetObject(getCtx, "", pack.key, firstOffset, rangeLength, pipeWriter)
			getErrorChannel <- errors.Join(getErr, pipeWriter.CloseWithError(getErr))
		}()
		reader = pipeReader
		finishStream = func(readErr error) error {
			if readErr != nil {
				cancelGet()
			}
			closeErr := pipeReader.CloseWithError(readErr)
			getErr := <-getErrorChannel
			cancelGet()
			if readErr != nil {
				return errors.Join(readErr, closeErr)
			}
			if getErr != nil {
				return fmt.Errorf("read pack %s: %w", pack.key, getErr)
			}
			return closeErr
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
	finalLength := int64(entry.FinalLength)
	limited := &io.LimitedReader{R: source, N: payloadLength}
	hasher := sha256.New()
	var decodedBytes int64
	var err error

	switch entry.Encoding {
	case EncodingRaw, EncodingChunked:
		decodedBytes, err = io.Copy(io.MultiWriter(destination, hasher), limited)
	case EncodingCompressed:
		var zlibReader io.ReadCloser
		zlibReader, err = zlib.NewReader(io.TeeReader(limited, destination))
		if err == nil {
			decodedBytes, err = io.Copy(hasher, zlibReader)
			err = errors.Join(err, zlibReader.Close())
		}
	default:
		return 0, fmt.Errorf("blob %x unsupported encoding %d", entry.SHA256, entry.Encoding)
	}
	readBytes := payloadLength - limited.N
	if err != nil {
		return readBytes, fmt.Errorf("verify blob %x: %w", entry.SHA256, err)
	}
	if limited.N != 0 {
		return readBytes, fmt.Errorf("blob %x has %d unread payload bytes", entry.SHA256, limited.N)
	}
	if decodedBytes != finalLength {
		return readBytes, fmt.Errorf("blob %x length mismatch: got %d, want %d", entry.SHA256, decodedBytes, finalLength)
	}
	var actualSHA [32]byte
	copy(actualSHA[:], hasher.Sum(nil))
	if actualSHA != entry.SHA256 {
		return readBytes, fmt.Errorf("blob %x checksum mismatch: got %x", entry.SHA256, actualSHA)
	}
	return readBytes, nil
}
