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
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"slices"
	"strings"
)

// ErrInvalidVerifyOptions reports invalid arguments passed to Store.VerifyBlobs.
var ErrInvalidVerifyOptions = errors.New("invalid verify blobs options")

var errVerifyStreamStopped = errors.New("verify stream stopped")

// BlobVerifyError records a verification failure for a specific blob digest.
type BlobVerifyError struct {
	SHA256    [32]byte
	ObjectKey string
	Err       error
}

// PackVerifyError records a pack-level verification failure.
type PackVerifyError struct {
	PackKey string
	Err     error
}

// VerifyBlobsResult summarizes a read-only blob verification pass.
type VerifyBlobsResult struct {
	PacksChecked  int64
	BlobsVerified int64
	BytesVerified int64
	MissingBlobs  [][32]byte
	CorruptBlobs  []BlobVerifyError
	PackErrors    []PackVerifyError
}

// VerifyBlobs streams and verifies every expected SHA-256 digest against remote
// object storage (packs under packs/<volumeID>/ and loose blobs under blobs/).
// It bypasses local staging packs and the local pack-table cache without mutating
// remote or local staging state.
func (s *Store) VerifyBlobs(ctx context.Context, volumeID string, digests map[[32]byte]struct{}) (VerifyBlobsResult, error) {
	if volumeID == "" || strings.Contains(volumeID, "/") {
		return VerifyBlobsResult{}, fmt.Errorf("%w: volume ID %q must be non-empty and contain no '/'", ErrInvalidVerifyOptions, volumeID)
	}
	if err := ctx.Err(); err != nil || len(digests) == 0 {
		return VerifyBlobsResult{}, err
	}

	remaining := maps.Clone(digests)
	corruptDigests := make(map[[32]byte]struct{})
	var packObjects []ObjectEntry
	for object, err := range s.backend.ListObjects(ctx, "", "packs/"+volumeID+"/") {
		if err != nil {
			return VerifyBlobsResult{}, fmt.Errorf("list packs for volume %s: %w", volumeID, err)
		}
		if strings.HasSuffix(object.Key, ".pack") {
			packObjects = append(packObjects, object)
		}
	}
	slices.SortFunc(packObjects, func(left, right ObjectEntry) int { return strings.Compare(left.Key, right.Key) })

	var result VerifyBlobsResult
	for _, packObject := range packObjects {
		if len(remaining) == 0 {
			break
		}
		if err := ctx.Err(); err != nil {
			return result, err
		}
		s.mu.Lock()
		s.recordPackSizeLocked(packObject.Key, packObject.Size)
		s.mu.Unlock()

		result.PacksChecked++
		packFile, _, err := s.loadPackTable(ctx, packObject.Key)
		if err != nil {
			if ctx.Err() != nil {
				return result, ctx.Err()
			}
			result.PackErrors = append(result.PackErrors, PackVerifyError{PackKey: packObject.Key, Err: err})
			continue
		}
		var matching []BlobEntry
		for _, entry := range packFile.Entries {
			if _, needed := remaining[entry.SHA256]; needed {
				matching = append(matching, entry)
			}
		}
		if len(matching) > 0 {
			if err := s.verifyPackEntries(ctx, packObject.Key, packFile.Version, matching, remaining, corruptDigests, &result); err != nil {
				return result, err
			}
		}
	}

	for _, digest := range slices.SortedFunc(maps.Keys(remaining), func(left, right [32]byte) int { return bytes.Compare(left[:], right[:]) }) {
		if err := ctx.Err(); err != nil {
			return result, err
		}
		finalLength, found, err := s.verifyLooseBlob(ctx, digest)
		if err != nil {
			if ctx.Err() != nil {
				return result, ctx.Err()
			}
			result.CorruptBlobs = append(result.CorruptBlobs, BlobVerifyError{SHA256: digest, ObjectKey: s.blobKey(digest), Err: err})
		} else if found {
			result.BlobsVerified++
			result.BytesVerified += finalLength
		} else if _, wasCorrupt := corruptDigests[digest]; !wasCorrupt {
			result.MissingBlobs = append(result.MissingBlobs, digest)
		}
	}
	return result, nil
}

func (s *Store) verifyPackEntries(ctx context.Context, packKey string, packVersion uint8, entries []BlobEntry, remaining, corruptDigests map[[32]byte]struct{}, result *VerifyBlobsResult) error {
	slices.SortFunc(entries, func(left, right BlobEntry) int {
		return cmp.Or(cmp.Compare(left.DataOffset, right.DataOffset), cmp.Compare(left.StoredLength, right.StoredLength))
	})
	firstOffset := int64(entries[0].DataOffset)
	endOffset := firstOffset
	for _, entry := range entries {
		endOffset = max(endOffset, int64(entry.DataOffset)+int64(entry.StoredLength))
	}
	reader, finishStream, err := s.openPackStream(ctx, packKey, firstOffset, endOffset-firstOffset)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		result.PackErrors = append(result.PackErrors, PackVerifyError{PackKey: packKey, Err: err})
		return nil
	}

	streamOffset, maxEntryEnd := firstOffset, firstOffset
	for _, entry := range entries {
		entryOffset := int64(entry.DataOffset)
		if entryOffset < streamOffset || entryOffset < maxEntryEnd {
			overlapErr := fmt.Errorf("pack %s: overlapping entry %x at offset %d (expected >= %d)", packKey, entry.SHA256, entryOffset, max(streamOffset, maxEntryEnd))
			result.PackErrors = append(result.PackErrors, PackVerifyError{PackKey: packKey, Err: finishStream(overlapErr)})
			return nil
		}
		maxEntryEnd = max(maxEntryEnd, entryOffset+int64(entry.StoredLength))
		if _, stillNeeded := remaining[entry.SHA256]; !stillNeeded {
			continue
		}
		if gap := entryOffset - streamOffset; gap > 0 {
			skipped, skipErr := io.CopyN(io.Discard, reader, gap)
			streamOffset += skipped
			if skipErr != nil {
				if ctx.Err() != nil {
					return finishStream(ctx.Err())
				}
				result.PackErrors = append(result.PackErrors, PackVerifyError{PackKey: packKey, Err: finishStream(fmt.Errorf("skip gap in pack %s at offset %d: %w", packKey, streamOffset, skipErr))})
				return nil
			}
		}
		readBytes, finalLength, verifyErr := verifyStreamedPackEntry(reader, packVersion, packKey, entry)
		streamOffset += readBytes
		if verifyErr != nil {
			if ctx.Err() != nil {
				return finishStream(ctx.Err())
			}
			corruptDigests[entry.SHA256] = struct{}{}
			result.CorruptBlobs = append(result.CorruptBlobs, BlobVerifyError{SHA256: entry.SHA256, ObjectKey: packKey, Err: verifyErr})
			continue
		}
		delete(remaining, entry.SHA256)
		result.BlobsVerified++
		result.BytesVerified += finalLength
	}
	stopErr := error(nil)
	if streamOffset < endOffset {
		stopErr = errVerifyStreamStopped
	}
	if streamErr := finishStream(stopErr); streamErr != nil && !errors.Is(streamErr, errVerifyStreamStopped) {
		result.PackErrors = append(result.PackErrors, PackVerifyError{PackKey: packKey, Err: streamErr})
	}
	return nil
}

func verifyStreamedPackEntry(reader io.Reader, packVersion uint8, packKey string, entry BlobEntry) (int64, int64, error) {
	var headerBytes int64
	if packVersion == VersionV1 {
		if entry.StoredLength < BlobItemHeaderSize {
			return 0, 0, fmt.Errorf("pack %s: invalid v1 stored length %d for blob %x", packKey, entry.StoredLength, entry.SHA256)
		}
		var itemHeader [BlobItemHeaderSize]byte
		readHeader, err := io.ReadFull(reader, itemHeader[:])
		headerBytes = int64(readHeader)
		if err != nil {
			return headerBytes, 0, fmt.Errorf("pack %s: read v1 item header for blob %x: %w", packKey, entry.SHA256, err)
		}
		entry.StoredLength -= BlobItemHeaderSize
		entry.Encoding = binary.BigEndian.Uint32(itemHeader[0:4])
		entry.FinalLength = binary.BigEndian.Uint32(itemHeader[4:8])
	}
	payloadBytes, err := verifyAndCopyBlob(reader, io.Discard, entry)
	if err != nil {
		return headerBytes + payloadBytes, 0, fmt.Errorf("pack %s: %w", packKey, err)
	}
	return headerBytes + payloadBytes, int64(entry.FinalLength), nil
}

func (s *Store) verifyLooseBlob(ctx context.Context, digest [32]byte) (int64, bool, error) {
	looseKey := s.blobKey(digest)
	pipeReader, finishStream := s.startPackPipe(ctx, looseKey, 0, 0)

	var header [SingleBlobHeaderSize]byte
	if _, err := io.ReadFull(pipeReader, header[:]); err != nil {
		streamErr := finishStream(err)
		if errors.Is(streamErr, ErrObjectNotFound) {
			return 0, false, nil
		}
		return 0, true, fmt.Errorf("loose blob %s header: %w", looseKey, streamErr)
	}
	fileHeader, err := ParseFileHeader(header[:FileHeaderSize])
	if err != nil {
		return 0, true, finishStream(fmt.Errorf("loose blob %s header: %w", looseKey, err))
	}
	if fileHeader.FileType != FileTypeBlob {
		return 0, true, finishStream(fmt.Errorf("loose blob %s: unexpected file type %d", looseKey, fileHeader.FileType))
	}
	encoding := binary.BigEndian.Uint32(header[8:12])
	finalLength := binary.BigEndian.Uint64(header[12:20])
	if !bytes.Equal(header[20:52], digest[:]) || finalLength > math.MaxInt64 {
		return 0, true, finishStream(fmt.Errorf("loose blob %s: header mismatch (sha=%x, length=%d)", looseKey, header[20:52], finalLength))
	}
	if err := verifyAndCopyPayload(pipeReader, io.Discard, digest, encoding, int64(finalLength)); err != nil {
		return 0, true, finishStream(fmt.Errorf("loose blob %s: %w", looseKey, err))
	}
	return int64(finalLength), true, finishStream(nil)
}
