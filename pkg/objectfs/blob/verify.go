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
	"compress/zlib"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"strings"
)

// VerifyDigestError describes an object-storage verification failure for one blob digest.
type VerifyDigestError struct {
	PackKey string
	Reason  string
}

// VerifyPackError describes a pack-level read, decryption, or table parse failure.
type VerifyPackError struct {
	PackKey string
	Reason  string
}

// VerifyBlobsResult summarizes streaming verification of blob digests against object storage.
type VerifyBlobsResult struct {
	BytesVerified int64
	DigestErrors  map[[32]byte]VerifyDigestError
	CorruptPacks  []VerifyPackError
}

// VerifyBlobs verifies every digest in digests directly against object storage
// using streaming reads (never consulting local pack caches or mutating storage).
func (s *Store) VerifyBlobs(ctx context.Context, volumeID string, digests map[[32]byte]struct{}) (VerifyBlobsResult, error) {
	result := VerifyBlobsResult{
		DigestErrors: make(map[[32]byte]VerifyDigestError),
	}
	if len(digests) == 0 {
		return result, nil
	}

	var packKeys []string
	for object, err := range s.backend.ListObjects(ctx, "", "packs/"+volumeID+"/") {
		if err != nil {
			return result, fmt.Errorf("list packs for volume %s: %w", volumeID, err)
		}
		if !strings.HasSuffix(object.Key, ".pack") {
			continue
		}
		s.mu.Lock()
		s.recordPackSizeLocked(object.Key, object.Size)
		s.mu.Unlock()
		packKeys = append(packKeys, object.Key)
	}
	slices.Sort(packKeys)

	remaining := maps.Clone(digests)
	for _, packKey := range packKeys {
		if err := ctx.Err(); err != nil {
			return result, err
		}
		packFile, _, err := s.loadPackTable(ctx, packKey)
		if err != nil {
			if ctx.Err() != nil {
				return result, ctx.Err()
			}
			result.CorruptPacks = append(result.CorruptPacks, VerifyPackError{
				PackKey: packKey,
				Reason:  err.Error(),
			})
			continue
		}

		var entries []BlobEntry
		for _, entry := range packFile.Entries {
			if _, needed := remaining[entry.SHA256]; needed {
				entries = append(entries, entry)
				delete(remaining, entry.SHA256)
			}
		}
		if len(entries) == 0 {
			continue
		}
		if err := s.verifyPackEntries(ctx, packKey, packFile.Version, entries, &result); err != nil {
			return result, err
		}
	}

	for digest := range remaining {
		if err := ctx.Err(); err != nil {
			return result, err
		}
		verifiedBytes, err := s.verifyLooseBlob(ctx, digest)
		if err != nil {
			if ctx.Err() != nil {
				return result, ctx.Err()
			}
			reason := err.Error()
			if errors.Is(err, ErrObjectNotFound) {
				reason = "blob not found in object storage"
			}
			result.DigestErrors[digest] = VerifyDigestError{Reason: reason}
			continue
		}
		result.BytesVerified += verifiedBytes
	}

	return result, nil
}

func (s *Store) verifyPackEntries(ctx context.Context, packKey string, packVersion uint8, entries []BlobEntry, result *VerifyBlobsResult) error {
	slices.SortFunc(entries, func(left, right BlobEntry) int {
		if left.DataOffset < right.DataOffset {
			return -1
		}
		if left.DataOffset > right.DataOffset {
			return 1
		}
		return 0
	})

	firstOffset := int64(entries[0].DataOffset)
	lastEntry := entries[len(entries)-1]
	rangeLength := int64(lastEntry.DataOffset) + int64(lastEntry.StoredLength) - firstOffset

	reader, finishStream, err := s.openPackStream(ctx, packKey, firstOffset, rangeLength)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		for _, entry := range entries {
			result.DigestErrors[entry.SHA256] = VerifyDigestError{PackKey: packKey, Reason: err.Error()}
		}
		return nil
	}

	markRemaining := func(startIndex int, streamErr error) error {
		finalErr := finishStream(streamErr)
		if ctx.Err() != nil {
			if errors.Is(finalErr, ctx.Err()) {
				return finalErr
			}
			return ctx.Err()
		}
		for _, entry := range entries[startIndex:] {
			result.DigestErrors[entry.SHA256] = VerifyDigestError{PackKey: packKey, Reason: finalErr.Error()}
		}
		return nil
	}

	streamOffset := firstOffset
	for index, entry := range entries {
		entryOffset := int64(entry.DataOffset)
		if gap := entryOffset - streamOffset; gap > 0 {
			if _, err := io.CopyN(io.Discard, reader, gap); err != nil {
				return markRemaining(index, fmt.Errorf("skip gap in pack %s at offset %d: %w", packKey, streamOffset, err))
			}
			streamOffset += gap
		}

		payloadEntry := entry
		if packVersion == VersionV1 {
			if entry.StoredLength < BlobItemHeaderSize {
				return markRemaining(index, fmt.Errorf("corrupt v1 entry in pack %s: stored length %d", packKey, entry.StoredLength))
			}
			var itemHeader [BlobItemHeaderSize]byte
			if _, err := io.ReadFull(reader, itemHeader[:]); err != nil {
				return markRemaining(index, fmt.Errorf("read v1 header in pack %s: %w", packKey, err))
			}
			payloadEntry.Encoding = binary.BigEndian.Uint32(itemHeader[0:4])
			payloadEntry.FinalLength = binary.BigEndian.Uint32(itemHeader[4:8])
			payloadEntry.StoredLength = entry.StoredLength - BlobItemHeaderSize
		}

		readBytes, verifyErr := verifyAndCopyBlob(reader, io.Discard, payloadEntry)
		streamOffset = entryOffset + int64(entry.StoredLength)
		if verifyErr != nil {
			if ctx.Err() != nil {
				return markRemaining(index, verifyErr)
			}
			result.DigestErrors[entry.SHA256] = VerifyDigestError{PackKey: packKey, Reason: verifyErr.Error()}
			if unread := int64(payloadEntry.StoredLength) - readBytes; unread > 0 {
				if _, drainErr := io.CopyN(io.Discard, reader, unread); drainErr != nil {
					return markRemaining(index+1, fmt.Errorf("drain entry in pack %s: %w", packKey, drainErr))
				}
			}
			continue
		}
		result.BytesVerified += int64(payloadEntry.FinalLength)
	}

	if finishErr := finishStream(nil); finishErr != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		result.CorruptPacks = append(result.CorruptPacks, VerifyPackError{
			PackKey: packKey,
			Reason:  finishErr.Error(),
		})
	}
	return nil
}

func (s *Store) verifyLooseBlob(ctx context.Context, digest [32]byte) (int64, error) {
	pipeReader, finishStream := s.startPackPipe(ctx, s.blobKey(digest), 0, 0)

	var headerBytes [SingleBlobHeaderSize]byte
	if _, err := io.ReadFull(pipeReader, headerBytes[:]); err != nil {
		return 0, finishStream(err)
	}
	header, err := ParseFileHeader(headerBytes[0:FileHeaderSize])
	if err != nil {
		return 0, finishStream(err)
	}
	if header.FileType != FileTypeBlob {
		return 0, finishStream(fmt.Errorf("expected loose blob file type %d, got %d", FileTypeBlob, header.FileType))
	}

	encoding := binary.BigEndian.Uint32(headerBytes[8:12])
	finalLength := int64(binary.BigEndian.Uint64(headerBytes[12:20]))
	var headerSHA [32]byte
	copy(headerSHA[:], headerBytes[20:52])
	if headerSHA != digest {
		return 0, finishStream(fmt.Errorf("loose blob header sha256 %x does not match expected %x", headerSHA, digest))
	}

	var source io.Reader = pipeReader
	var zlibReader io.ReadCloser
	switch encoding {
	case EncodingRaw, EncodingChunked:
	case EncodingCompressed:
		zlibReader, err = zlib.NewReader(pipeReader)
		if err != nil {
			return 0, finishStream(fmt.Errorf("initialize zlib reader for loose blob %x: %w", digest, err))
		}
		source = zlibReader
	default:
		return 0, finishStream(fmt.Errorf("loose blob %x unsupported encoding %d", digest, encoding))
	}

	hasher := sha256.New()
	decodedBytes, copyErr := io.Copy(hasher, source)
	if zlibReader != nil {
		copyErr = errors.Join(copyErr, zlibReader.Close())
	}
	if copyErr != nil {
		return 0, finishStream(fmt.Errorf("verify loose blob %x: %w", digest, copyErr))
	}
	trailingBytes, drainErr := io.Copy(io.Discard, pipeReader)
	if drainErr != nil {
		return 0, finishStream(fmt.Errorf("drain loose blob %x: %w", digest, drainErr))
	}
	if err := finishStream(nil); err != nil {
		return 0, err
	}
	if trailingBytes > 0 {
		return 0, fmt.Errorf("loose blob %x has %d trailing bytes", digest, trailingBytes)
	}
	if decodedBytes != finalLength {
		return 0, fmt.Errorf("loose blob %x length mismatch: got %d, want %d", digest, decodedBytes, finalLength)
	}
	var actualSHA [32]byte
	copy(actualSHA[:], hasher.Sum(nil))
	if actualSHA != digest {
		return 0, fmt.Errorf("loose blob %x checksum mismatch: got %x", digest, actualSHA)
	}
	return decodedBytes, nil
}
