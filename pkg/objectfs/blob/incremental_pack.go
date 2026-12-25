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
	mu            sync.Mutex
	file          *os.File
	path          string
	closeOnSeal   bool
	slots         uint32
	offset        int64
	sealed        bool
	closed        bool
	activeReaders int
	entries       []BlobEntry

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
	pack.path = path
	pack.closeOnSeal = true
	return pack, nil
}

func (p *IncrementalPack) verifyWritableLocked() error {
	if p.closed {
		return ErrPackClosed
	}
	if p.sealed {
		return errors.New("incremental pack is sealed")
	}
	if p.file == nil {
		return ErrPackClosed
	}
	return nil
}

func (p *IncrementalPack) Append(ctx context.Context, data []byte) (BlobEntry, error) {
	encoded, err := EncodeBlob(ctx, NewByteStreamFromBytes(data), true)
	if err != nil {
		return BlobEntry{}, err
	}
	entry, err := p.AppendBlob(encoded)
	return entry, errors.Join(err, encoded.Close())
}

// AppendBlob appends a pre-encoded blob to the packfile without re-hashing or
// re-compressing it. The caller retains ownership of encoded and is responsible
// for closing it.
func (p *IncrementalPack) AppendBlob(encoded *EncodedBlob) (BlobEntry, error) {
	if encoded == nil || encoded.Stream == nil {
		return BlobEntry{}, errors.New("encoded blob and stream must not be nil")
	}
	if encoded.StoredLength > math.MaxUint32 || encoded.FinalLength > math.MaxUint32 {
		return BlobEntry{}, errors.New("encoded blob exceeds uint32 length limit")
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if err := p.verifyWritableLocked(); err != nil {
		return BlobEntry{}, err
	}
	if existing, ok := p.lookupLocked(encoded.SHA256); ok {
		return existing, nil
	}
	if err := encoded.Stream.Rewind(); err != nil {
		return BlobEntry{}, err
	}
	return p.appendItemLocked(encoded.SHA256, encoded.Encoding, uint32(encoded.StoredLength), uint32(encoded.FinalLength), true, func(destination io.Writer) error {
		_, err := io.Copy(destination, encoded.Stream)
		return err
	})
}

// AppendBlobs appends a prefix of pre-encoded blobs under a single lock using
// at most two contiguous WriteAt syscalls (payloads + slot table) and zero Seek
// calls. Blobs matching an existing entry or an earlier blob in the batch
// return the existing BlobEntry. It stops cleanly at the slot cap or positive
// maxPackBytes so callers can seal and spill remaining blobs to a fresh pack.
func (p *IncrementalPack) AppendBlobs(blobs []*EncodedBlob, maxPackBytes int64) ([]BlobEntry, error) {
	if len(blobs) == 0 {
		return nil, nil
	}
	for _, encoded := range blobs {
		if encoded == nil || encoded.Stream == nil {
			return nil, errors.New("encoded blob and stream must not be nil")
		}
		if encoded.StoredLength > math.MaxUint32 || encoded.FinalLength > math.MaxUint32 {
			return nil, errors.New("encoded blob exceeds uint32 length limit")
		}
	}

	p.mu.Lock()
	defer p.mu.Unlock()
	if err := p.verifyWritableLocked(); err != nil {
		return nil, err
	}

	type pendingBlob struct {
		encoded *EncodedBlob
		entry   BlobEntry
	}
	results := make([]BlobEntry, 0, len(blobs))
	pending := make([]pendingBlob, 0, len(blobs))
	batchEntries := make(map[[32]byte]BlobEntry, len(blobs))
	projectedOffset := p.offset

	for _, encoded := range blobs {
		if existing, ok := p.lookupLocked(encoded.SHA256); ok {
			results = append(results, existing)
			continue
		}
		if existing, ok := batchEntries[encoded.SHA256]; ok {
			results = append(results, existing)
			continue
		}
		if maxPackBytes > 0 && projectedOffset >= maxPackBytes && len(results) > 0 {
			break
		}
		if uint32(len(p.entries)+len(pending)) >= p.slots {
			if len(results) == 0 {
				return nil, ErrPackSlotsFull
			}
			break
		}
		payloadStart := projectedOffset + int64(BlobItemHeaderSize)
		itemEnd := payloadStart + int64(encoded.StoredLength)
		if itemEnd > math.MaxUint32 {
			if len(results) == 0 {
				return nil, errors.New("incremental pack exceeds uint32 offset limit")
			}
			break
		}
		entry := BlobEntry{
			SHA256:       encoded.SHA256,
			DataOffset:   uint32(payloadStart),
			StoredLength: uint32(encoded.StoredLength),
			FinalLength:  uint32(encoded.FinalLength),
			Encoding:     encoded.Encoding,
		}
		batchEntries[entry.SHA256] = entry
		pending = append(pending, pendingBlob{encoded: encoded, entry: entry})
		results = append(results, entry)
		projectedOffset = itemEnd
		if maxPackBytes > 0 && projectedOffset >= maxPackBytes {
			break
		}
	}

	if len(pending) == 0 {
		return results, nil
	}

	payloadBuffer := make([]byte, projectedOffset-p.offset)
	slotBuffer := make([]byte, len(pending)*PackV2SlotSize)
	writeOffset := 0
	for i, item := range pending {
		if err := item.encoded.Stream.Rewind(); err != nil {
			return nil, err
		}
		binary.BigEndian.PutUint32(payloadBuffer[writeOffset:writeOffset+4], item.entry.Encoding)
		binary.BigEndian.PutUint32(payloadBuffer[writeOffset+4:writeOffset+8], item.entry.FinalLength)
		writeOffset += BlobItemHeaderSize
		storedLength := int(item.entry.StoredLength)
		if storedLength > 0 {
			if _, err := io.ReadFull(item.encoded.Stream, payloadBuffer[writeOffset:writeOffset+storedLength]); err != nil {
				return nil, err
			}
			writeOffset += storedLength
		}
		writeSlot(slotBuffer[i*PackV2SlotSize:(i+1)*PackV2SlotSize], item.entry)
	}

	if _, err := p.file.WriteAt(payloadBuffer, p.offset); err != nil {
		return nil, err
	}
	if _, err := p.file.WriteAt(slotBuffer, int64(PackV2HeaderSize+len(p.entries)*PackV2SlotSize)); err != nil {
		return nil, err
	}

	p.offset = projectedOffset
	for _, item := range pending {
		p.entries = append(p.entries, item.entry)
	}
	return results, nil
}

func (p *IncrementalPack) appendStream(sha [32]byte, encoding, storedLength, finalLength uint32, writePayload func(io.Writer) error) (BlobEntry, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if err := p.verifyWritableLocked(); err != nil {
		return BlobEntry{}, err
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
	file, _, _, release, err := p.acquireReadFile(false)
	if err != nil {
		return nil, err
	}
	sectionReader := io.NewSectionReader(file, int64(entry.DataOffset), int64(entry.StoredLength))
	stream, decodeErr := decodePayloadToByteStream(ctx, sectionReader, entry.Encoding, int64(entry.FinalLength))
	releaseErr := release()
	if err := errors.Join(decodeErr, releaseErr); err != nil {
		errutil.CloseAndLog(stream, "decoded blob stream")
		return nil, err
	}
	return stream, nil
}

func buildItemHeader(encoding uint32, finalLength uint32) []byte {
	hdr := make([]byte, BlobItemHeaderSize)
	binary.BigEndian.PutUint32(hdr[0:4], encoding)
	binary.BigEndian.PutUint32(hdr[4:8], finalLength)
	return hdr
}

func writeSlot(destination []byte, entry BlobEntry) {
	copy(destination[0:32], entry.SHA256[:])
	binary.BigEndian.PutUint32(destination[32:36], entry.DataOffset)
	binary.BigEndian.PutUint32(destination[36:40], entry.StoredLength)
	binary.BigEndian.PutUint32(destination[40:44], entry.FinalLength)
	binary.BigEndian.PutUint32(destination[44:48], entry.Encoding)
}

func buildSlot(entry BlobEntry) []byte {
	slot := make([]byte, PackV2SlotSize)
	writeSlot(slot, entry)
	return slot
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
	if p.closed || p.file == nil {
		return ErrPackClosed
	}
	if recordSlotsFull && uint32(len(p.entries)) == p.slots {
		packSlotsFullMu.Lock()
		packSlotsFullCount++
		count := packSlotsFullCount
		packSlotsFullMu.Unlock()
		scoped.Log(ctx).V(2).Info("packfile sealed with all slots full", "slots", p.slots, "totalFullPacks", count)
	}
	if err := writeSealedTableAndHeader(p.file, p.slots, p.entries, false); err != nil {
		return err
	}
	p.sealed = true
	if p.closeOnSeal && p.activeReaders == 0 && p.file != nil {
		file := p.file
		p.file = nil
		if err := file.Close(); err != nil {
			return err
		}
	}
	return nil
}

func writeSealedTableAndHeader(file *os.File, slots uint32, entries []BlobEntry, clearUnusedSlots bool) error {
	sort.Slice(entries, func(i, j int) bool {
		return bytes.Compare(entries[i].SHA256[:], entries[j].SHA256[:]) < 0
	})
	tableSlots := len(entries)
	if clearUnusedSlots {
		tableSlots = int(slots)
	}
	tableBuffer := make([]byte, tableSlots*PackV2SlotSize)
	for i, entry := range entries {
		copy(tableBuffer[i*PackV2SlotSize:], buildSlot(entry))
	}
	if _, err := file.WriteAt(tableBuffer, PackV2HeaderSize); err != nil {
		return err
	}
	var sealedHeader [8]byte
	binary.BigEndian.PutUint32(sealedHeader[0:4], uint32(len(entries)))
	binary.BigEndian.PutUint32(sealedHeader[4:8], PackFlagSealed)
	_, err := file.WriteAt(sealedHeader[:], 12)
	return err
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

type packV2Header struct {
	raw      []byte
	slots    uint32
	used     uint32
	flags    uint32
	tableEnd int64
	fileSize int64
}

func readAndValidatePackV2Header(file *os.File, packPath string) (packV2Header, error) {
	fileInfo, err := file.Stat()
	if err != nil {
		return packV2Header{}, fmt.Errorf("failed to stat pack %s: %w", packPath, err)
	}
	fileSize := fileInfo.Size()
	if fileSize < PackV2HeaderSize {
		return packV2Header{}, fmt.Errorf("pack %s is truncated: size %d < header size %d", packPath, fileSize, PackV2HeaderSize)
	}
	headerBytes := make([]byte, PackV2HeaderSize)
	if _, err := io.ReadFull(file, headerBytes); err != nil {
		return packV2Header{}, fmt.Errorf("failed to read pack header %s: %w", packPath, err)
	}
	baseHeader, err := ParseFileHeader(headerBytes[:FileHeaderSize])
	if err != nil {
		return packV2Header{}, fmt.Errorf("invalid pack header %s: %w", packPath, err)
	}
	if baseHeader.FileType != FileTypePack || baseHeader.Version != VersionV2 {
		return packV2Header{}, fmt.Errorf("pack %s has unsupported type %d version %d", packPath, baseHeader.FileType, baseHeader.Version)
	}
	slots := binary.BigEndian.Uint32(headerBytes[8:12])
	used := binary.BigEndian.Uint32(headerBytes[12:16])
	flags := binary.BigEndian.Uint32(headerBytes[16:20])
	if slots == 0 {
		return packV2Header{}, fmt.Errorf("invalid pack %s: slots must be positive", packPath)
	}
	if flags&PackFlagSealed != 0 && used > slots {
		return packV2Header{}, fmt.Errorf("invalid sealed pack %s: used %d exceeds slots %d", packPath, used, slots)
	}
	tableEnd := int64(PackV2HeaderSize) + int64(slots)*int64(PackV2SlotSize)
	if tableEnd > fileSize {
		return packV2Header{}, fmt.Errorf("pack %s slot table end %d exceeds file size %d", packPath, tableEnd, fileSize)
	}
	return packV2Header{
		raw:      headerBytes,
		slots:    slots,
		used:     used,
		flags:    flags,
		tableEnd: tableEnd,
		fileSize: fileSize,
	}, nil
}

// OpenSealedIncrementalPack opens an existing sealed v2 packfile read-only and
// verifies its v2 sealed header, slot table bounds, entry bounds, and full-file
// SHA-256 digest against expectedSHA256. The file descriptor is closed before
// returning; subsequent reads open the pack on demand.
func OpenSealedIncrementalPack(packPath, expectedSHA256 string) (*IncrementalPack, error) {
	if expectedSHA256 == "" {
		return nil, fmt.Errorf("expected SHA-256 hash is required to open sealed pack %s", packPath)
	}
	file, err := os.Open(packPath)
	if err != nil {
		return nil, fmt.Errorf("failed to open sealed pack %s: %w", packPath, err)
	}
	defer errutil.CloseAndLog(file, "sealed incremental pack")

	header, err := readAndValidatePackV2Header(file, packPath)
	if err != nil {
		return nil, err
	}
	if header.flags&PackFlagSealed == 0 {
		return nil, fmt.Errorf("pack %s is not sealed (flags=%#x)", packPath, header.flags)
	}

	hasher := sha256.New()
	if _, err := hasher.Write(header.raw); err != nil {
		return nil, fmt.Errorf("failed to hash sealed pack header %s: %w", packPath, err)
	}
	packFile, err := DecodePackTable(io.MultiReader(bytes.NewReader(header.raw), io.TeeReader(file, hasher)))
	if err != nil {
		return nil, fmt.Errorf("failed to decode sealed pack table %s: %w", packPath, err)
	}
	for _, entry := range packFile.Entries {
		entryStart := int64(entry.DataOffset)
		entryEnd := entryStart + int64(entry.StoredLength)
		if entryStart < header.tableEnd+int64(BlobItemHeaderSize) || entryEnd > header.fileSize {
			return nil, fmt.Errorf("sealed pack %s entry %s out of bounds [%d,%d) for data range [%d,%d)",
				packPath, entry.SHA256Hex(), entryStart, entryEnd, header.tableEnd+int64(BlobItemHeaderSize), header.fileSize)
		}
	}
	if _, err := io.Copy(hasher, file); err != nil {
		return nil, fmt.Errorf("failed to hash sealed pack %s: %w", packPath, err)
	}
	if actualSHA256 := hex.EncodeToString(hasher.Sum(nil)); actualSHA256 != expectedSHA256 {
		return nil, fmt.Errorf("sealed pack %s SHA-256 mismatch: got %s, want %s", packPath, actualSHA256, expectedSHA256)
	}

	return &IncrementalPack{
		path:        packPath,
		closeOnSeal: true,
		slots:       packFile.Slots,
		offset:      header.fileSize,
		sealed:      true,
		entries:     packFile.Entries,
	}, nil
}

func isAllZero(data []byte) bool {
	for _, value := range data {
		if value != 0 {
			return false
		}
	}
	return true
}

func parseSlot(slotBytes []byte) BlobEntry {
	var entry BlobEntry
	copy(entry.SHA256[:], slotBytes[0:32])
	entry.DataOffset = binary.BigEndian.Uint32(slotBytes[32:36])
	entry.StoredLength = binary.BigEndian.Uint32(slotBytes[36:40])
	entry.FinalLength = binary.BigEndian.Uint32(slotBytes[40:44])
	entry.Encoding = binary.BigEndian.Uint32(slotBytes[44:48])
	return entry
}

func verifyPackEntry(ctx context.Context, file *os.File, entry BlobEntry, tableEnd, fileSize int64) error {
	entryStart := int64(entry.DataOffset)
	itemHeaderStart := entryStart - int64(BlobItemHeaderSize)
	entryEnd := entryStart + int64(entry.StoredLength)
	if itemHeaderStart < tableEnd || entryEnd > fileSize || entryEnd > math.MaxUint32 {
		return fmt.Errorf("entry %s out of bounds [%d,%d) for data range [%d,%d)",
			entry.SHA256Hex(), itemHeaderStart, entryEnd, tableEnd, fileSize)
	}
	var itemHeader [BlobItemHeaderSize]byte
	if _, err := file.ReadAt(itemHeader[:], itemHeaderStart); err != nil {
		return fmt.Errorf("read item header for %s: %w", entry.SHA256Hex(), err)
	}
	if binary.BigEndian.Uint32(itemHeader[0:4]) != entry.Encoding || binary.BigEndian.Uint32(itemHeader[4:8]) != entry.FinalLength {
		return fmt.Errorf("item header mismatch for %s", entry.SHA256Hex())
	}
	stream, err := decodePayloadToByteStream(ctx, io.NewSectionReader(file, entryStart, int64(entry.StoredLength)), entry.Encoding, int64(entry.FinalLength))
	if err != nil {
		return fmt.Errorf("decode payload for %s: %w", entry.SHA256Hex(), err)
	}
	actualSHA, hashErr := computeStreamSHA256(stream)
	closeErr := stream.Close()
	if err := errors.Join(hashErr, closeErr); err != nil {
		return fmt.Errorf("verify payload for %s: %w", entry.SHA256Hex(), err)
	}
	if actualSHA != entry.SHA256 {
		return fmt.Errorf("checksum mismatch for %s: got %x", entry.SHA256Hex(), actualSHA)
	}
	return nil
}

func scanRecoverablePackEntries(ctx context.Context, file *os.File, packPath string, header packV2Header, tableBytes []byte) ([]BlobEntry, int64, error) {
	isSealed := header.flags&PackFlagSealed != 0
	limit := int(header.slots)
	if isSealed {
		limit = int(header.used)
	}
	entries := make([]BlobEntry, 0, min(limit, 16))
	seen := make(map[[32]byte]struct{}, min(limit, 16))
	validEnd := header.tableEnd

	for i := 0; i < limit; i++ {
		slotBytes := tableBytes[i*PackV2SlotSize : (i+1)*PackV2SlotSize]
		if !isSealed && isAllZero(slotBytes) {
			break
		}
		entry := parseSlot(slotBytes)
		var entryErr error
		if !isSealed && int64(entry.DataOffset)-int64(BlobItemHeaderSize) != validEnd {
			entryErr = fmt.Errorf("misaligned slot offset %d (expected %d)", entry.DataOffset, validEnd)
		} else if _, duplicate := seen[entry.SHA256]; duplicate {
			entryErr = fmt.Errorf("duplicate entry %s", entry.SHA256Hex())
		} else {
			entryErr = verifyPackEntry(ctx, file, entry, header.tableEnd, header.fileSize)
		}
		if entryErr != nil {
			if isSealed {
				return nil, 0, fmt.Errorf("corrupt sealed pack %s slot %d: %w", packPath, i, entryErr)
			}
			scoped.Log(ctx).Info("stopping unsealed pack recovery at incomplete entry", "path", packPath, "slot", i, "err", entryErr)
			break
		}
		seen[entry.SHA256] = struct{}{}
		entries = append(entries, entry)
		if entryEnd := int64(entry.DataOffset) + int64(entry.StoredLength); entryEnd > validEnd {
			validEnd = entryEnd
		}
	}
	return entries, validEnd, nil
}

// RecoverUnsealedIncrementalPack opens an existing v2 packfile read-write,
// validates its header and recovers all complete entries written before a crash
// (ignoring and truncating any torn tail), and seals the packfile on disk
// without syncing. It returns (nil, nil) when the header is valid and 0
// complete entries exist.
func RecoverUnsealedIncrementalPack(ctx context.Context, packPath string) (*IncrementalPack, error) {
	file, err := os.OpenFile(packPath, os.O_RDWR, 0)
	if err != nil {
		return nil, fmt.Errorf("failed to open unsealed pack %s: %w", packPath, err)
	}
	defer func() {
		if file != nil {
			errutil.CloseAndLog(file, "unsealed incremental pack")
		}
	}()

	header, err := readAndValidatePackV2Header(file, packPath)
	if err != nil {
		return nil, err
	}
	tableBytes := make([]byte, int(header.slots)*PackV2SlotSize)
	if _, err := io.ReadFull(file, tableBytes); err != nil {
		return nil, fmt.Errorf("failed to read unsealed pack slot table %s: %w", packPath, err)
	}
	entries, validEnd, err := scanRecoverablePackEntries(ctx, file, packPath, header, tableBytes)
	if err != nil || len(entries) == 0 {
		return nil, err
	}
	if header.fileSize > validEnd {
		if err := file.Truncate(validEnd); err != nil {
			return nil, fmt.Errorf("failed to truncate torn tail on pack %s to %d: %w", packPath, validEnd, err)
		}
	}
	if err := writeSealedTableAndHeader(file, header.slots, entries, true); err != nil {
		return nil, fmt.Errorf("failed to seal recovered pack %s: %w", packPath, err)
	}
	closeErr := file.Close()
	file = nil
	if closeErr != nil {
		return nil, fmt.Errorf("failed to close recovered pack %s: %w", packPath, closeErr)
	}

	return &IncrementalPack{
		path:        packPath,
		closeOnSeal: true,
		slots:       header.slots,
		offset:      validEnd,
		sealed:      true,
		entries:     entries,
	}, nil
}

// Rename atomically renames the pack's backing file to newPath and updates its
// recorded path so subsequent on-demand reads open the renamed file.
func (p *IncrementalPack) Rename(newPath string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return ErrPackClosed
	}
	if p.path == "" {
		return errors.New("incremental pack has no file path")
	}
	if p.path == newPath {
		return nil
	}
	if err := os.Rename(p.path, newPath); err != nil {
		return err
	}
	p.path = newPath
	return nil
}

func (p *IncrementalPack) acquireReadFile(requireSealed bool) (*os.File, uint32, int64, func() error, error) {
	for {
		p.mu.Lock()
		if p.closed {
			p.mu.Unlock()
			return nil, 0, 0, nil, ErrPackClosed
		}
		if requireSealed && !p.sealed {
			p.mu.Unlock()
			return nil, 0, 0, nil, errors.New("incremental pack is not sealed")
		}
		if p.file != nil {
			file := p.file
			slots := p.slots
			size := p.offset
			p.activeReaders++
			p.mu.Unlock()
			return file, slots, size, p.releaseActiveFile, nil
		}
		path := p.path
		slots := p.slots
		size := p.offset
		p.mu.Unlock()

		if path == "" {
			return nil, 0, 0, nil, ErrPackClosed
		}
		file, err := os.Open(path)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				p.mu.Lock()
				closed := p.closed
				pathChanged := p.path != path
				p.mu.Unlock()
				if closed {
					return nil, 0, 0, nil, ErrPackClosed
				}
				if pathChanged {
					continue
				}
			}
			return nil, 0, 0, nil, err
		}
		return file, slots, size, file.Close, nil
	}
}

func (p *IncrementalPack) releaseActiveFile() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.activeReaders--
	if p.activeReaders == 0 && p.file != nil && (p.closed || (p.sealed && p.closeOnSeal)) {
		file := p.file
		p.file = nil
		return file.Close()
	}
	return nil
}

func (p *IncrementalPack) readTable() (packFile *PackFile, rawTable []byte, err error) {
	file, slots, _, release, err := p.acquireReadFile(true)
	if err != nil {
		return nil, nil, err
	}
	defer func() { err = errors.Join(err, release()) }()

	rawTable = make([]byte, int64(PackV2HeaderSize)+int64(slots)*int64(PackV2SlotSize))
	if _, err = file.ReadAt(rawTable, 0); err != nil {
		return nil, nil, err
	}
	if packFile, err = DecodePackTable(bytes.NewReader(rawTable)); err != nil {
		return nil, nil, err
	}
	return packFile, rawTable, nil
}

func (p *IncrementalPack) openRange(firstOffset, rangeLength int64) (io.Reader, func(error) error, error) {
	if rangeLength == 0 {
		return bytes.NewReader(nil), func(err error) error { return err }, nil
	}
	file, _, fileSize, release, err := p.acquireReadFile(true)
	if err != nil {
		return nil, nil, err
	}
	if firstOffset < 0 || rangeLength < 0 || firstOffset+rangeLength > fileSize {
		return nil, nil, errors.Join(
			fmt.Errorf("local pack range [%d,%d) out of bounds for size %d", firstOffset, firstOffset+rangeLength, fileSize),
			release(),
		)
	}
	var releaseOnce sync.Once
	finishStream := func(readErr error) error {
		var releaseErr error
		releaseOnce.Do(func() { releaseErr = release() })
		return errors.Join(readErr, releaseErr)
	}
	return io.NewSectionReader(file, firstOffset, rangeLength), finishStream, nil
}

// Sync flushes the pack file contents and metadata to stable storage.
func (p *IncrementalPack) Sync() error {
	file, _, _, release, err := p.acquireReadFile(false)
	if err != nil {
		return err
	}
	return errors.Join(file.Sync(), release())
}

func (p *IncrementalPack) Close() error {
	if p == nil {
		return nil
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed || p.file == nil {
		p.closed = true
		return nil
	}
	p.closed = true
	if p.activeReaders > 0 {
		return nil
	}
	if err := p.file.Close(); err != nil {
		p.closed = false
		return err
	}
	p.file = nil
	return nil
}
