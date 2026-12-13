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
	"compress/zlib"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math"
	"sort"
	"strings"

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

// CompactPacksOptions configures a single pack compaction pass.
type CompactPacksOptions struct {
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

type compactInputPack struct {
	key     string
	entries []BlobEntry
}

// CompactPacks merges small version-2 packs under blobs/ into one sealed
// version-2 pack with as many slots as unique entries. Input packs are left in
// place and the store's in-memory index is not updated for the output pack.
func (s *Store) CompactPacks(ctx context.Context, options CompactPacksOptions) (CompactPacksResult, error) {
	ctx, span := scoped.StartSpan(ctx, spanCompactPacks,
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
	if options.MaxInputPackBytes <= 0 || options.TargetPackBytes <= 0 {
		return CompactPacksResult{}, 0, fmt.Errorf("max input pack bytes (%d) and target pack bytes (%d) must be positive", options.MaxInputPackBytes, options.TargetPackBytes)
	}
	if options.TargetPackBytes <= options.MaxInputPackBytes {
		return CompactPacksResult{}, 0, fmt.Errorf("target pack bytes (%d) must exceed max input pack bytes (%d)", options.TargetPackBytes, options.MaxInputPackBytes)
	}
	if options.TargetPackBytes > int64(math.MaxUint32)-options.MaxInputPackBytes {
		return CompactPacksResult{}, 0, fmt.Errorf("target pack bytes (%d) plus max input pack bytes (%d) exceeds uint32 pack offset limit", options.TargetPackBytes, options.MaxInputPackBytes)
	}
	objects, err := s.backend.ListObjects(ctx, "", "blobs/")
	if err != nil {
		return CompactPacksResult{}, 0, fmt.Errorf("list blobs: %w", err)
	}
	var candidates []ObjectEntry
	for _, object := range objects {
		if strings.HasSuffix(object.Key, ".pack") && object.Size < options.MaxInputPackBytes {
			candidates = append(candidates, object)
		}
	}
	candidateCount := int64(len(candidates))
	if len(candidates) < 2 {
		return CompactPacksResult{}, candidateCount, nil
	}
	// Order candidates by the listing's LastModified timestamp because that
	// is upload order, and upload order is what preserves locality of a
	// file's chunks (chunks uploaded together stay next to each other in the
	// compacted pack). Anything that rewrites objects in place or copies a
	// bucket without preserving LastModified times loses that locality.
	// Ordering is also limited by the store's timestamp granularity: packs
	// uploaded within one timestamp tick are ordered by key.
	sort.Slice(candidates, func(i, j int) bool {
		if !candidates[i].LastModified.Equal(candidates[j].LastModified) {
			return candidates[i].LastModified.Before(candidates[j].LastModified)
		}
		return candidates[i].Key < candidates[j].Key
	})

	var result CompactPacksResult
	var inputs []compactInputPack
	var selectedBytes int64
	written := make(map[[32]byte]bool)
	for _, candidate := range candidates {
		packFile, rawTable, loadErr := s.loadPackTable(ctx, candidate.Key)
		if loadErr != nil {
			return result, candidateCount, fmt.Errorf("load pack table %s: %w", candidate.Key, loadErr)
		}
		result.BytesRead += int64(len(rawTable))
		if packFile.Version == VersionV1 {
			continue
		}

		entries := append([]BlobEntry(nil), packFile.Entries...)
		sort.Slice(entries, func(i, j int) bool { return entries[i].DataOffset < entries[j].DataOffset })
		for _, entry := range entries {
			written[entry.SHA256] = false
		}
		inputs = append(inputs, compactInputPack{key: candidate.Key, entries: entries})
		result.InputPackKeys = append(result.InputPackKeys, candidate.Key)
		selectedBytes += candidate.Size
		if selectedBytes >= options.TargetPackBytes {
			break
		}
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

	outputPackKey := s.packKey(hex.EncodeToString(packHasher.Sum(nil)), outputPack.Count())
	packStream := NewByteStreamFromReadSeekCloser(tempPackFile, bytesWritten)
	if _, err := s.backend.PutObject(ctx, "", outputPackKey, packStream); err != nil {
		return result, candidateCount, fmt.Errorf("write output packfile %s: %w", outputPackKey, err)
	}
	if err := packStream.Close(); err != nil {
		return result, candidateCount, fmt.Errorf("close packfile stream %s: %w", outputPackKey, err)
	}

	result.OutputPackKey = outputPackKey
	result.BlobsCopied = int64(outputPack.Count())
	result.BytesWritten = bytesWritten
	return result, candidateCount, nil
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
			getErr := s.backend.GetObject(getCtx, "", pack.key, firstOffset, rangeLength, pipeWriter)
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
