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
	"encoding/binary"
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
	attributeCompactInputPacks        = "blob.compact.input_packs"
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
	version uint8
	entries []BlobEntry
}

// CompactPacks merges small packs under blobs/ into one sealed version-2 pack
// with as many slots as unique entries. Input packs are left in place.
func (s *Store) CompactPacks(ctx context.Context, options CompactPacksOptions) (CompactPacksResult, error) {
	ctx, span := scoped.StartSpan(ctx, spanCompactPacks,
		attribute.Int64(attributeCompactMaxInputPackBytes, options.MaxInputPackBytes),
		attribute.Int64(attributeCompactTargetPackBytes, options.TargetPackBytes),
	)
	result, err := s.compactPacks(ctx, options)
	span.SetAttributes(
		attribute.Int64(attributeCompactInputPacks, int64(len(result.InputPackKeys))),
		attribute.Int64(attributeCompactBlobs, result.BlobsCopied),
		attribute.Int64(attributeCompactBytesRead, result.BytesRead),
		attribute.Int64(attributeCompactBytesWritten, result.BytesWritten),
	)
	scoped.EndSpan(span, &err)
	return result, err
}

func (s *Store) compactPacks(ctx context.Context, options CompactPacksOptions) (CompactPacksResult, error) {
	if options.MaxInputPackBytes <= 0 || options.TargetPackBytes <= 0 {
		return CompactPacksResult{}, fmt.Errorf("max input pack bytes (%d) and target pack bytes (%d) must be positive", options.MaxInputPackBytes, options.TargetPackBytes)
	}
	objects, err := s.backend.ListObjects(ctx, "", "blobs/")
	if err != nil {
		return CompactPacksResult{}, fmt.Errorf("list blobs: %w", err)
	}
	var candidates []ObjectEntry
	for _, object := range objects {
		if strings.HasSuffix(object.Key, ".pack") && object.Size < options.MaxInputPackBytes {
			candidates = append(candidates, object)
		}
	}
	sort.Slice(candidates, func(i, j int) bool {
		if !candidates[i].LastModified.Equal(candidates[j].LastModified) {
			return candidates[i].LastModified.Before(candidates[j].LastModified)
		}
		return candidates[i].Key < candidates[j].Key
	})

	var selected []ObjectEntry
	var selectedBytes int64
	for _, candidate := range candidates {
		selected = append(selected, candidate)
		selectedBytes += candidate.Size
		if selectedBytes >= options.TargetPackBytes {
			break
		}
	}
	if len(selected) < 2 {
		return CompactPacksResult{}, nil
	}

	result := CompactPacksResult{InputPackKeys: make([]string, 0, len(selected))}
	inputs := make([]compactInputPack, 0, len(selected))
	uniqueSHAs := make(map[[32]byte]struct{})
	for _, candidate := range selected {
		packFile, rawTable, loadErr := s.loadPackTable(ctx, candidate.Key)
		if loadErr != nil {
			return result, fmt.Errorf("load pack table %s: %w", candidate.Key, loadErr)
		}
		result.BytesRead += int64(len(rawTable))
		result.InputPackKeys = append(result.InputPackKeys, candidate.Key)

		entries := append([]BlobEntry(nil), packFile.Entries...)
		sort.Slice(entries, func(i, j int) bool { return entries[i].DataOffset < entries[j].DataOffset })
		for _, entry := range entries {
			uniqueSHAs[entry.SHA256] = struct{}{}
		}
		inputs = append(inputs, compactInputPack{key: candidate.Key, version: packFile.Version, entries: entries})
	}
	if len(uniqueSHAs) == 0 {
		return CompactPacksResult{}, nil
	}
	if uint64(len(uniqueSHAs)) > math.MaxUint32 {
		return result, fmt.Errorf("unique blob count %d exceeds uint32", len(uniqueSHAs))
	}

	tempPackFile, err := tempfile.Create("", "objectfs-pack-compact-*")
	if err != nil {
		return result, fmt.Errorf("create temp packfile: %w", err)
	}
	defer tempPackFile.CloseAndLog(ctx)

	outputPack, err := NewIncrementalPackFromFile(tempPackFile.File, uint32(len(uniqueSHAs)))
	if err != nil {
		return result, fmt.Errorf("initialize output pack: %w", err)
	}
	if _, err := tempPackFile.Seek(outputPack.offset, io.SeekStart); err != nil {
		return result, fmt.Errorf("seek temp packfile: %w", err)
	}

	written := make(map[[32]byte]int64, len(uniqueSHAs))
	for _, input := range inputs {
		bytesRead, copyErr := s.copyInputPack(ctx, input, outputPack, written)
		result.BytesRead += bytesRead
		if copyErr != nil {
			return result, copyErr
		}
	}
	if err := outputPack.Seal(ctx); err != nil {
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

	outputPackKey := s.packKey(hex.EncodeToString(packHasher.Sum(nil)), outputPack.Count())
	packStream := NewByteStreamFromReadSeekCloser(tempPackFile, bytesWritten)
	if err := s.PutPackFile(ctx, outputPackKey, packStream, outputPack.Entries(), nil); err != nil {
		return result, err
	}
	if err := packStream.Close(); err != nil {
		return result, fmt.Errorf("close packfile stream %s: %w", outputPackKey, err)
	}

	result.OutputPackKey = outputPackKey
	result.BlobsCopied = int64(outputPack.Count())
	result.BytesWritten = bytesWritten
	return result, nil
}

func (s *Store) copyInputPack(ctx context.Context, pack compactInputPack, outputPack *IncrementalPack, written map[[32]byte]int64) (int64, error) {
	if len(pack.entries) == 0 {
		return 0, nil
	}
	firstOffset := int64(pack.entries[0].DataOffset)
	var lastEndOffset int64
	for i, entry := range pack.entries {
		entryStart := int64(entry.DataOffset)
		if i > 0 && entryStart < lastEndOffset {
			return 0, fmt.Errorf("pack %s has overlapping entries at offset %d", pack.key, entryStart)
		}
		lastEndOffset = entryStart + int64(entry.StoredLength)
	}
	rangeLength := lastEndOffset - firstOffset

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

		encoding, finalLength, payloadLength := entry.Encoding, int64(entry.FinalLength), int64(entry.StoredLength)
		if pack.version == VersionV1 {
			if payloadLength < BlobItemHeaderSize {
				return bytesRead, finishStream(fmt.Errorf("pack %s v1 entry too short: %d", pack.key, payloadLength))
			}
			var itemHeaderBytes [BlobItemHeaderSize]byte
			headerRead, err := io.ReadFull(reader, itemHeaderBytes[:])
			bytesRead += int64(headerRead)
			if err != nil {
				return bytesRead, finishStream(fmt.Errorf("read v1 item header in pack %s: %w", pack.key, err))
			}
			encoding = binary.BigEndian.Uint32(itemHeaderBytes[0:4])
			finalLength = int64(binary.BigEndian.Uint32(itemHeaderBytes[4:8]))
			payloadLength -= BlobItemHeaderSize
		}

		seenFinalLength, duplicate := written[entry.SHA256]
		var destination io.Writer = io.Discard
		var payloadStart int64
		if !duplicate {
			payloadStart = outputPack.offset + int64(BlobItemHeaderSize)
			if payloadStart+payloadLength > math.MaxUint32 || finalLength > math.MaxUint32 {
				return bytesRead, finishStream(fmt.Errorf("output pack exceeds uint32 offset limit"))
			}
			if _, err := outputPack.file.Write(buildItemHeader(encoding, uint32(finalLength))); err != nil {
				return bytesRead, finishStream(fmt.Errorf("write item header: %w", err))
			}
			destination = outputPack.file
		}

		readPayload, err := verifyAndCopyBlob(reader, destination, entry.SHA256, encoding, payloadLength, finalLength)
		bytesRead += readPayload
		if err != nil {
			return bytesRead, finishStream(fmt.Errorf("pack %s: %w", pack.key, err))
		}
		if duplicate {
			if finalLength != seenFinalLength {
				return bytesRead, finishStream(fmt.Errorf("pack %s: blob %x length mismatch: got %d, want %d", pack.key, entry.SHA256, finalLength, seenFinalLength))
			}
		} else {
			outputPack.offset = payloadStart + payloadLength
			outputPack.entries = append(outputPack.entries, BlobEntry{
				SHA256:       entry.SHA256,
				DataOffset:   uint32(payloadStart),
				StoredLength: uint32(payloadLength),
				FinalLength:  uint32(finalLength),
				Encoding:     encoding,
			})
			written[entry.SHA256] = finalLength
		}
		streamOffset = entryOffset + int64(entry.StoredLength)
	}
	return bytesRead, finishStream(nil)
}

func verifyAndCopyBlob(source io.Reader, destination io.Writer, expectedSHA [32]byte, encoding uint32, payloadLength, finalLength int64) (int64, error) {
	limited := &io.LimitedReader{R: source, N: payloadLength}
	hasher := sha256.New()
	var decodedBytes int64
	var err error

	switch encoding {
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
		return 0, fmt.Errorf("blob %x unsupported encoding %d", expectedSHA, encoding)
	}
	readBytes := payloadLength - limited.N
	if err != nil {
		return readBytes, fmt.Errorf("verify blob %x: %w", expectedSHA, err)
	}
	if limited.N != 0 {
		return readBytes, fmt.Errorf("blob %x has %d unread payload bytes", expectedSHA, limited.N)
	}
	if decodedBytes != finalLength {
		return readBytes, fmt.Errorf("blob %x length mismatch: got %d, want %d", expectedSHA, decodedBytes, finalLength)
	}
	var actualSHA [32]byte
	copy(actualSHA[:], hasher.Sum(nil))
	if actualSHA != expectedSHA {
		return readBytes, fmt.Errorf("blob %x checksum mismatch: got %x", expectedSHA, actualSHA)
	}
	return readBytes, nil
}
