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
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gke-labs/in-cluster-storage/pkg/errutil"
	"github.com/gke-labs/in-cluster-storage/pkg/scoped"
)

var ErrPackSlotsFull = errors.New("incremental pack slots are full")
var ErrPackClosed = errors.New("incremental pack is closed")

type IncrementalPack struct {
	mu      sync.Mutex
	file    *os.File
	slots   uint32
	offset  int64
	sealed  bool
	entries []BlobEntry

	// lastReadNanoseconds holds the Unix nanosecond timestamp when this pack was last read or uploaded.
	// Accessed atomically without locks.
	lastReadNanoseconds atomic.Int64
}

// NewIncrementalPackFromFile creates an IncrementalPack directly over an existing open destination file.
// The destination file must be newly created and empty; the pack writes at absolute offsets from 0.
// Calling Close on the returned IncrementalPack closes file.
func NewIncrementalPackFromFile(file *os.File, slots uint32) (*IncrementalPack, error) {
	if slots == 0 {
		slots = DefaultPackSlots
	}
	header := make([]byte, PackV2HeaderSize+int(slots)*PackV2SlotSize)
	copy(header, BuildFileHeaderWithVersion(FileTypePack, VersionV2))
	binary.BigEndian.PutUint32(header[8:], slots)
	if _, err := file.WriteAt(header, 0); err != nil {
		return nil, err
	}
	return &IncrementalPack{file: file, slots: slots, offset: int64(len(header))}, nil
}

// NewIncrementalPack creates a new packfile on disk at the specified path.
func NewIncrementalPack(ctx context.Context, path string, slots uint32) (*IncrementalPack, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
		return nil, err
	}
	file, err := os.Create(path)
	if err != nil {
		return nil, err
	}
	pack, err := NewIncrementalPackFromFile(file, slots)
	if err != nil {
		errutil.CloseAndLog(file, "incremental pack")
		removeTempFileAndLog(ctx, path, "packfile")
		return nil, err
	}
	return pack, nil
}

func (p *IncrementalPack) verifyOpenLocked() error {
	if p.file == nil {
		return ErrPackClosed
	}
	return nil
}

func (p *IncrementalPack) Append(ctx context.Context, data []byte) (BlobEntry, error) {
	blob, err := EncodeBlob(ctx, NewByteStreamFromBytes(data), true)
	if err != nil {
		return BlobEntry{}, err
	}
	entry, err := p.appendBlob(blob)
	return entry, errors.Join(err, blob.Close())
}

func (p *IncrementalPack) appendBlob(blob *EncodedBlob) (BlobEntry, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if err := p.verifyOpenLocked(); err != nil {
		return BlobEntry{}, err
	}
	if p.sealed {
		return BlobEntry{}, errors.New("incremental pack is sealed")
	}
	if existing, ok := p.lookupLocked(blob.SHA256); ok {
		return existing, nil
	}
	if err := blob.Stream.Rewind(); err != nil {
		return BlobEntry{}, err
	}
	return p.appendItemLocked(blob.SHA256, blob.Encoding, uint32(blob.StoredLength), uint32(blob.FinalLength), true, func(destination io.Writer) error {
		_, err := io.Copy(destination, blob.Stream)
		return err
	})
}

func (p *IncrementalPack) appendStream(sha [32]byte, encoding, storedLength, finalLength uint32, writePayload func(io.Writer) error) (BlobEntry, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if err := p.verifyOpenLocked(); err != nil {
		return BlobEntry{}, err
	}
	if p.sealed {
		return BlobEntry{}, errors.New("incremental pack is sealed")
	}
	return p.appendItemLocked(sha, encoding, storedLength, finalLength, false, writePayload)
}

func (p *IncrementalPack) appendItemLocked(sha [32]byte, encoding, storedLength, finalLength uint32, writeSlot bool, writePayload func(io.Writer) error) (BlobEntry, error) {
	if uint32(len(p.entries)) >= p.slots {
		return BlobEntry{}, ErrPackSlotsFull
	}
	payloadStart := p.offset + int64(BlobItemHeaderSize)
	if payloadStart+int64(storedLength) > math.MaxUint32 {
		return BlobEntry{}, errors.New("incremental pack exceeds uint32 offset limit")
	}
	if _, err := p.file.Seek(p.offset, io.SeekStart); err != nil {
		return BlobEntry{}, err
	}
	if _, err := p.file.Write(buildItemHeader(encoding, finalLength)); err != nil {
		return BlobEntry{}, err
	}
	if err := writePayload(p.file); err != nil {
		return BlobEntry{}, err
	}
	p.offset = payloadStart + int64(storedLength)
	entry := BlobEntry{
		SHA256:       sha,
		DataOffset:   uint32(payloadStart),
		StoredLength: storedLength,
		FinalLength:  finalLength,
		Encoding:     encoding,
	}
	if writeSlot {
		if _, err := p.file.WriteAt(buildSlot(entry), int64(PackV2HeaderSize+len(p.entries)*PackV2SlotSize)); err != nil {
			return BlobEntry{}, err
		}
	}
	p.entries = append(p.entries, entry)
	return entry, nil
}

func (p *IncrementalPack) lookupLocked(target [32]byte) (BlobEntry, bool) {
	for _, entry := range p.entries {
		if entry.SHA256 == target {
			return entry, true
		}
	}
	return BlobEntry{}, false
}

// Lookup finds a blob by SHA256 in the packfile.
func (p *IncrementalPack) Lookup(target [32]byte) (BlobEntry, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.lookupLocked(target)
}

// ReadBlob reads and decodes the blob payload corresponding to entry.
func (p *IncrementalPack) ReadBlob(ctx context.Context, entry BlobEntry) (ByteStream, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if err := p.verifyOpenLocked(); err != nil {
		return nil, err
	}
	sectionReader := io.NewSectionReader(p.file, int64(entry.DataOffset), int64(entry.StoredLength))
	return decodePayloadToByteStream(ctx, sectionReader, entry.Encoding, int64(entry.FinalLength))
}

func buildItemHeader(encoding uint32, finalLength uint32) []byte {
	hdr := make([]byte, BlobItemHeaderSize)
	binary.BigEndian.PutUint32(hdr[0:4], encoding)
	binary.BigEndian.PutUint32(hdr[4:8], finalLength)
	return hdr
}

func buildSlot(e BlobEntry) []byte {
	buf := make([]byte, PackV2SlotSize)
	copy(buf[0:32], e.SHA256[:])
	binary.BigEndian.PutUint32(buf[32:36], e.DataOffset)
	binary.BigEndian.PutUint32(buf[36:40], e.StoredLength)
	binary.BigEndian.PutUint32(buf[40:44], e.FinalLength)
	binary.BigEndian.PutUint32(buf[44:48], e.Encoding)
	return buf
}

// Seal marks the pack sealed without syncing; caller syncs if durability is needed.
func (p *IncrementalPack) Seal(ctx context.Context) error {
	return p.seal(ctx, true)
}

func (p *IncrementalPack) seal(ctx context.Context, recordSlotsFull bool) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.sealed {
		return nil
	}
	if err := p.verifyOpenLocked(); err != nil {
		return err
	}
	if recordSlotsFull && uint32(len(p.entries)) == p.slots {
		packSlotsFullMu.Lock()
		packSlotsFullCount++
		count := packSlotsFullCount
		packSlotsFullMu.Unlock()
		scoped.Log(ctx).V(2).Info("packfile sealed with all slots full", "slots", p.slots, "totalFullPacks", count)
	}
	sort.Slice(p.entries, func(i, j int) bool {
		return bytes.Compare(p.entries[i].SHA256[:], p.entries[j].SHA256[:]) < 0
	})
	tableBuf := make([]byte, len(p.entries)*PackV2SlotSize)
	for i, e := range p.entries {
		copy(tableBuf[i*PackV2SlotSize:], buildSlot(e))
	}
	if _, err := p.file.WriteAt(tableBuf, PackV2HeaderSize); err != nil {
		return err
	}
	hdr := make([]byte, 8)
	binary.BigEndian.PutUint32(hdr[0:4], uint32(len(p.entries)))
	binary.BigEndian.PutUint32(hdr[4:8], PackFlagSealed)
	if _, err := p.file.WriteAt(hdr, 12); err != nil {
		return err
	}
	p.sealed = true
	return nil
}

func (p *IncrementalPack) Entries() []BlobEntry {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]BlobEntry(nil), p.entries...)
}

func (p *IncrementalPack) Count() int      { p.mu.Lock(); defer p.mu.Unlock(); return len(p.entries) }
func (p *IncrementalPack) ByteSize() int64 { p.mu.Lock(); defer p.mu.Unlock(); return p.offset }

// RecordRead records readTime as the last time this pack was read or uploaded.
// Recording a read is lock-free and performs no I/O.
func (p *IncrementalPack) RecordRead(readTime time.Time) {
	if p == nil {
		return
	}
	p.lastReadNanoseconds.Store(readTime.UnixNano())
}

// LastRead returns the time when this pack was last read, or its upload time if never read since upload.
func (p *IncrementalPack) LastRead() time.Time {
	if p == nil {
		return time.Time{}
	}
	nanoseconds := p.lastReadNanoseconds.Load()
	if nanoseconds == 0 {
		return time.Time{}
	}
	return time.Unix(0, nanoseconds)
}

// OpenSealedIncrementalPack opens an existing sealed v2 packfile read-only and
// verifies its v2 sealed header, slot table bounds, entry bounds, and full-file
// SHA-256 digest against expectedSHA256.
func OpenSealedIncrementalPack(packPath, expectedSHA256 string) (*IncrementalPack, error) {
	if expectedSHA256 == "" {
		return nil, fmt.Errorf("expected SHA-256 hash is required to open sealed pack %s", packPath)
	}
	file, err := os.Open(packPath)
	if err != nil {
		return nil, fmt.Errorf("failed to open sealed pack %s: %w", packPath, err)
	}
	keepOpen := false
	defer func() {
		if !keepOpen {
			errutil.CloseAndLog(file, "sealed incremental pack")
		}
	}()

	fileInfo, err := file.Stat()
	if err != nil {
		return nil, fmt.Errorf("failed to stat sealed pack %s: %w", packPath, err)
	}
	fileSize := fileInfo.Size()
	if fileSize < PackV2HeaderSize {
		return nil, fmt.Errorf("sealed pack %s is truncated: size %d < header size %d", packPath, fileSize, PackV2HeaderSize)
	}

	headerBytes := make([]byte, PackV2HeaderSize)
	if _, err := io.ReadFull(file, headerBytes); err != nil {
		return nil, fmt.Errorf("failed to read sealed pack header %s: %w", packPath, err)
	}
	baseHeader, err := ParseFileHeader(headerBytes[:FileHeaderSize])
	if err != nil {
		return nil, fmt.Errorf("invalid sealed pack header %s: %w", packPath, err)
	}
	if baseHeader.FileType != FileTypePack || baseHeader.Version != VersionV2 {
		return nil, fmt.Errorf("sealed pack %s has unsupported type %d version %d", packPath, baseHeader.FileType, baseHeader.Version)
	}
	slots := binary.BigEndian.Uint32(headerBytes[8:12])
	used := binary.BigEndian.Uint32(headerBytes[12:16])
	flags := binary.BigEndian.Uint32(headerBytes[16:20])
	if flags&PackFlagSealed == 0 {
		return nil, fmt.Errorf("pack %s is not sealed (flags=%#x)", packPath, flags)
	}
	if used > slots {
		return nil, fmt.Errorf("invalid sealed pack %s: used %d exceeds slots %d", packPath, used, slots)
	}
	tableEnd := int64(PackV2HeaderSize) + int64(slots)*int64(PackV2SlotSize)
	if tableEnd > fileSize {
		return nil, fmt.Errorf("sealed pack %s slot table end %d exceeds file size %d", packPath, tableEnd, fileSize)
	}

	hasher := sha256.New()
	if _, err := hasher.Write(headerBytes); err != nil {
		return nil, fmt.Errorf("failed to hash sealed pack header %s: %w", packPath, err)
	}
	packFile, err := DecodePackTable(io.MultiReader(bytes.NewReader(headerBytes), io.TeeReader(file, hasher)))
	if err != nil {
		return nil, fmt.Errorf("failed to decode sealed pack table %s: %w", packPath, err)
	}
	for _, entry := range packFile.Entries {
		entryStart := int64(entry.DataOffset)
		entryEnd := entryStart + int64(entry.StoredLength)
		if entryStart < tableEnd+int64(BlobItemHeaderSize) || entryEnd > fileSize {
			return nil, fmt.Errorf("sealed pack %s entry %s out of bounds [%d,%d) for data range [%d,%d)",
				packPath, entry.SHA256Hex(), entryStart, entryEnd, tableEnd+int64(BlobItemHeaderSize), fileSize)
		}
	}
	if _, err := io.Copy(hasher, file); err != nil {
		return nil, fmt.Errorf("failed to hash sealed pack %s: %w", packPath, err)
	}
	actualSHA256 := hex.EncodeToString(hasher.Sum(nil))
	if actualSHA256 != expectedSHA256 {
		return nil, fmt.Errorf("sealed pack %s SHA-256 mismatch: got %s, want %s", packPath, actualSHA256, expectedSHA256)
	}

	keepOpen = true
	return &IncrementalPack{
		file:    file,
		slots:   packFile.Slots,
		offset:  fileSize,
		sealed:  true,
		entries: packFile.Entries,
	}, nil
}

// Sync flushes the pack file contents and metadata to stable storage.
func (p *IncrementalPack) Sync() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if err := p.verifyOpenLocked(); err != nil {
		return err
	}
	return p.file.Sync()
}

func (p *IncrementalPack) Close() error {
	if p == nil {
		return nil
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.file == nil {
		return nil
	}
	if err := p.file.Close(); err != nil {
		return err
	}
	p.file = nil
	return nil
}
