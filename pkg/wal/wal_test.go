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

package wal

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/google/uuid"
)

func TestClientRecordEncodeDecode(t *testing.T) {
	streamID := uuid.New()
	rec := &ClientRecord{
		StreamID:  streamID,
		StreamSeq: 42,
		Payload:   []byte("test-client-payload-1234"),
	}

	encoded := rec.Encode()
	if len(encoded) != ClientHeaderSize+len(rec.Payload) {
		t.Fatalf("expected encoded length %d, got %d", ClientHeaderSize+len(rec.Payload), len(encoded))
	}

	decoded, err := DecodeClientRecord(bytes.NewReader(encoded))
	if err != nil {
		t.Fatalf("failed to decode client record: %v", err)
	}

	if decoded.StreamID != rec.StreamID {
		t.Errorf("expected StreamID %s, got %s", rec.StreamID, decoded.StreamID)
	}
	if decoded.StreamSeq != rec.StreamSeq {
		t.Errorf("expected StreamSeq %d, got %d", rec.StreamSeq, decoded.StreamSeq)
	}
	if !bytes.Equal(decoded.Payload, rec.Payload) {
		t.Errorf("expected payload %q, got %q", string(rec.Payload), string(decoded.Payload))
	}
	if decoded.CRC32C != rec.CRC32C {
		t.Errorf("expected CRC32C %d, got %d", rec.CRC32C, decoded.CRC32C)
	}
}

func TestLogRecordEncodeDecode(t *testing.T) {
	streamID := uuid.New()
	rec := &LogRecord{
		Position:  100,
		StreamID:  streamID,
		StreamSeq: 42,
		Payload:   []byte("test-log-payload-1234"),
	}

	encoded := rec.Encode()
	if len(encoded) != LogHeaderSize+len(rec.Payload) {
		t.Fatalf("expected encoded length %d, got %d", LogHeaderSize+len(rec.Payload), len(encoded))
	}

	decoded, err := DecodeLogRecord(bytes.NewReader(encoded))
	if err != nil {
		t.Fatalf("failed to decode log record: %v", err)
	}

	if decoded.Position != rec.Position {
		t.Errorf("expected Position %d, got %d", rec.Position, decoded.Position)
	}
	if decoded.StreamID != rec.StreamID {
		t.Errorf("expected StreamID %s, got %s", rec.StreamID, decoded.StreamID)
	}
	if decoded.StreamSeq != rec.StreamSeq {
		t.Errorf("expected StreamSeq %d, got %d", rec.StreamSeq, decoded.StreamSeq)
	}
	if !bytes.Equal(decoded.Payload, rec.Payload) {
		t.Errorf("expected payload %q, got %q", string(rec.Payload), string(decoded.Payload))
	}
}

func TestRecordChecksumMismatch(t *testing.T) {
	streamID := uuid.New()
	rec := &ClientRecord{
		StreamID:  streamID,
		StreamSeq: 1,
		Payload:   []byte("hello world"),
	}

	encoded := rec.Encode()
	encoded[len(encoded)-1] ^= 0xFF

	_, err := DecodeClientRecord(bytes.NewReader(encoded))
	if err != ErrChecksumMismatch {
		t.Fatalf("expected ErrChecksumMismatch, got %v", err)
	}
}

func TestTornTrailingRecordDropAndRecoverFile(t *testing.T) {
	tmpDir := t.TempDir()
	store, _, err := NewClientSegmentStore(tmpDir, "client", 1024*1024)
	if err != nil {
		t.Fatalf("failed to create store: %v", err)
	}

	streamID := uuid.New()
	for i := uint64(1); i <= 5; i++ {
		rec := &ClientRecord{
			StreamID:  streamID,
			StreamSeq: i,
			Payload:   []byte("record payload"),
		}
		if err := store.Append(rec); err != nil {
			t.Fatalf("failed to append record %d: %v", i, err)
		}
	}
	if err := store.Close(); err != nil {
		t.Fatalf("failed to close store: %v", err)
	}

	// Corrupt file by appending partial header
	files, err := os.ReadDir(tmpDir)
	if err != nil {
		t.Fatalf("failed to read dir: %v", err)
	}
	if len(files) == 0 {
		t.Fatalf("expected at least one segment file")
	}

	targetFile := filepath.Join(tmpDir, files[0].Name())
	f, err := os.OpenFile(targetFile, os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		t.Fatalf("failed to open file: %v", err)
	}
	_, _ = f.Write([]byte("WALC\x00\x01\x02\x03\x04\x05"))
	_ = f.Close()

	// Reopen store: torn trailing record dropped and .recover backup created
	reopenedStore, records, err := NewClientSegmentStore(tmpDir, "client", 1024*1024)
	if err != nil {
		t.Fatalf("failed to reopen store: %v", err)
	}
	defer reopenedStore.Close()

	if len(records) != 5 {
		t.Fatalf("expected 5 recovered records, got %d", len(records))
	}

	// Verify .recover file was created
	entries, _ := os.ReadDir(tmpDir)
	var foundRecover bool
	for _, e := range entries {
		if strings.HasSuffix(e.Name(), ".recover") {
			foundRecover = true
			break
		}
	}
	if !foundRecover {
		t.Errorf("expected .recover backup file to be created upon truncation")
	}
}

func TestLogSegmentStoreReadFrom(t *testing.T) {
	tmpDir := t.TempDir()
	store, _, err := NewLogSegmentStore(tmpDir)
	if err != nil {
		t.Fatalf("failed to create log segment store: %v", err)
	}
	defer store.Close()

	streamID := uuid.New()
	var records []*LogRecord
	for i := uint64(1); i <= 10; i++ {
		rec := &LogRecord{
			Position:  i,
			StreamID:  streamID,
			StreamSeq: i,
			Payload:   []byte("payload-data"),
		}
		records = append(records, rec)
	}

	if err := store.AppendBatch(records[:4]); err != nil {
		t.Fatalf("failed to append first batch: %v", err)
	}
	if _, err := store.Roll(); err != nil {
		t.Fatalf("failed to roll first segment: %v", err)
	}
	if err := store.AppendBatch(records[4:7]); err != nil {
		t.Fatalf("failed to append second batch: %v", err)
	}
	if _, err := store.Roll(); err != nil {
		t.Fatalf("failed to roll second segment: %v", err)
	}
	if err := store.AppendBatch(records[7:]); err != nil {
		t.Fatalf("failed to append third batch: %v", err)
	}

	// 1. Read from position 1 (all records across closed and active segments)
	var readFrom1 []uint64
	err = store.ReadFrom(1, func(r *LogRecord) error {
		readFrom1 = append(readFrom1, r.Position)
		return nil
	})
	if err != nil {
		t.Fatalf("ReadFrom(1) failed: %v", err)
	}
	if len(readFrom1) != 10 {
		t.Fatalf("expected 10 records, got %d: %v", len(readFrom1), readFrom1)
	}
	for i, pos := range readFrom1 {
		if pos != uint64(i+1) {
			t.Errorf("expected position %d at index %d, got %d", i+1, i, pos)
		}
	}

	// 2. Read from position 5 (records 5..10)
	var readFrom5 []uint64
	err = store.ReadFrom(5, func(r *LogRecord) error {
		readFrom5 = append(readFrom5, r.Position)
		return nil
	})
	if err != nil {
		t.Fatalf("ReadFrom(5) failed: %v", err)
	}
	if len(readFrom5) != 6 {
		t.Fatalf("expected 6 records, got %d: %v", len(readFrom5), readFrom5)
	}
	for i, pos := range readFrom5 {
		if pos != uint64(i+5) {
			t.Errorf("expected position %d at index %d, got %d", i+5, i, pos)
		}
	}

	// 3. Read from position 10
	var readFrom10 []uint64
	err = store.ReadFrom(10, func(r *LogRecord) error {
		readFrom10 = append(readFrom10, r.Position)
		return nil
	})
	if err != nil {
		t.Fatalf("ReadFrom(10) failed: %v", err)
	}
	if len(readFrom10) != 1 || readFrom10[0] != 10 {
		t.Fatalf("expected [10], got %v", readFrom10)
	}

	// 4. Read from beyond last position
	var readFrom11 []uint64
	err = store.ReadFrom(11, func(r *LogRecord) error {
		readFrom11 = append(readFrom11, r.Position)
		return nil
	})
	if err != nil {
		t.Fatalf("ReadFrom(11) failed: %v", err)
	}
	if len(readFrom11) != 0 {
		t.Fatalf("expected 0 records, got %v", readFrom11)
	}

	// 5. Test tolerant trailing partial record
	store.mu.RLock()
	activePath := store.activeMeta.Path
	store.mu.RUnlock()

	f, err := os.OpenFile(activePath, os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		t.Fatalf("failed to open active file: %v", err)
	}
	// Append incomplete record bytes
	_, _ = f.Write([]byte("WALL\x00\x00\x00\x00\x00\x00\x00\x0b"))
	_ = f.Close()

	var readAfterPartial []uint64
	err = store.ReadFrom(1, func(r *LogRecord) error {
		readAfterPartial = append(readAfterPartial, r.Position)
		return nil
	})
	if err != nil {
		t.Fatalf("expected ReadFrom to tolerate trailing partial record, got error: %v", err)
	}
	if len(readAfterPartial) != 10 {
		t.Fatalf("expected 10 records after partial trailing write, got %d", len(readAfterPartial))
	}
}

func TestLogSegmentStoreRollAndDeleteSegment(t *testing.T) {
	tmpDir := t.TempDir()
	store, _, err := NewLogSegmentStore(tmpDir)
	if err != nil {
		t.Fatalf("failed to create store: %v", err)
	}
	defer store.Close()

	// Rolling when empty returns (nil, nil)
	if rolled, err := store.Roll(); err != nil || rolled != nil {
		t.Fatalf("Roll on empty store = (%v, %v), want (nil, nil)", rolled, err)
	}

	streamID := uuid.New()
	for i := uint64(1); i <= 4; i++ {
		rec := &LogRecord{
			Position:  i,
			StreamID:  streamID,
			StreamSeq: i,
			Payload:   []byte("test-payload-123"),
		}
		if err := store.AppendBatch([]*LogRecord{rec}); err != nil {
			t.Fatalf("append batch %d failed: %v", i, err)
		}
	}

	if store.ActiveSize() == 0 {
		t.Fatalf("expected non-zero ActiveSize before Roll")
	}

	seg1, err := store.Roll()
	if err != nil {
		t.Fatalf("Roll failed: %v", err)
	}
	if seg1 == nil || !seg1.Closed || seg1.FirstSeq != 1 || seg1.LastSeq != 4 || seg1.RecordCount != 4 {
		t.Fatalf("unexpected rolled segment: %+v", seg1)
	}
	wantPath := filepath.Join(tmpDir, FormatSegmentFileName(1, 4))
	if seg1.Path != wantPath {
		t.Fatalf("rolled path = %s, want %s", seg1.Path, wantPath)
	}
	if store.ActiveSize() != 0 {
		t.Fatalf("expected ActiveSize 0 after Roll, got %d", store.ActiveSize())
	}

	// Append records 5..6 to a new active file
	for i := uint64(5); i <= 6; i++ {
		rec := &LogRecord{
			Position:  i,
			StreamID:  streamID,
			StreamSeq: i,
			Payload:   []byte("test-payload-456"),
		}
		if err := store.AppendBatch([]*LogRecord{rec}); err != nil {
			t.Fatalf("append batch %d failed: %v", i, err)
		}
	}

	// Deleting the active file must be refused
	store.mu.RLock()
	activeName := filepath.Base(store.activeMeta.Path)
	store.mu.RUnlock()
	if err := store.DeleteSegment(activeName); err == nil {
		t.Fatalf("expected DeleteSegment on active file to fail")
	}

	// Deleting the closed segment removes it from disk and in-memory metadata
	if err := store.DeleteSegment(filepath.Base(seg1.Path)); err != nil {
		t.Fatalf("DeleteSegment(%s) failed: %v", seg1.Path, err)
	}
	if _, err := os.Stat(seg1.Path); !os.IsNotExist(err) {
		t.Fatalf("expected %s to be deleted, stat err = %v", seg1.Path, err)
	}

	// Deleting an already-deleted segment is idempotent
	if err := store.DeleteSegment(filepath.Base(seg1.Path)); err != nil {
		t.Fatalf("idempotent DeleteSegment failed: %v", err)
	}

	segs := store.Segments()
	if len(segs) != 1 || segs[0].FirstSeq != 5 || segs[0].Closed {
		t.Fatalf("unexpected remaining segments: %+v", segs)
	}
}

func TestParseAndFormatStreamPath(t *testing.T) {
	streamID := uuid.MustParse("12345678-1234-1234-1234-123456789abc")

	// Open file format
	openName := FormatStreamFileName(1, 0, false)
	if openName != "from00000000000000000001.wal" {
		t.Fatalf("unexpected openName: %s", openName)
	}
	from, to, sealed, err := ParseStreamPath(openName)
	if err != nil || from != 1 || to != 0 || sealed {
		t.Fatalf("unexpected ParseStreamPath result: from=%d, to=%d, sealed=%v, err=%v", from, to, sealed, err)
	}

	// Sealed file format
	sealedName := FormatStreamFileName(1, 100, true)
	if sealedName != "from00000000000000000001-to00000000000000000100.wal" {
		t.Fatalf("unexpected sealedName: %s", sealedName)
	}
	from, to, sealed, err = ParseStreamPath(sealedName)
	if err != nil || from != 1 || to != 100 || !sealed {
		t.Fatalf("unexpected ParseStreamPath result: from=%d, to=%d, sealed=%v, err=%v", from, to, sealed, err)
	}

	// Object storage key format
	key := FormatStreamObjectKey(streamID, 1, 100)
	expectedKey := "streams/12345678-1234-1234-1234-123456789abc/from00000000000000000001-to00000000000000000100.wal"
	if key != expectedKey {
		t.Fatalf("unexpected key: got %s, want %s", key, expectedKey)
	}
	from, to, sealed, err = ParseStreamPath(key)
	if err != nil || from != 1 || to != 100 || !sealed {
		t.Fatalf("unexpected ParseStreamPath result on key: from=%d, to=%d, sealed=%v, err=%v", from, to, sealed, err)
	}

	// Prefixed format
	from, to, sealed, err = ParseStreamPath("stream1234-from00000000000000000005-to00000000000000000020.wal")
	if err != nil || from != 5 || to != 20 || !sealed {
		t.Fatalf("unexpected ParseStreamPath result on prefixed: from=%d, to=%d, sealed=%v, err=%v", from, to, sealed, err)
	}

	// Invalid format
	if _, _, _, err := ParseStreamPath("invalid.wal"); err == nil {
		t.Fatalf("expected error on invalid.wal")
	}

	// Reserved streams/wal prefix
	if _, _, _, err := ParseStreamPath("streams/wal/segments/000000000001-000000000010.wal"); err == nil {
		t.Fatalf("expected error on streams/wal segment path")
	}
	if _, _, _, err := ParseStreamPath("streams/wal/from00000000000000000001.wal"); err == nil {
		t.Fatalf("expected error on streams/wal open stream path")
	}
	if _, _, _, err := ParseStreamPath("streams/wal/from00000000000000000001-to00000000000000000100.wal"); err == nil {
		t.Fatalf("expected error on streams/wal sealed stream path")
	}
}

func TestNewLogSegmentStore_DamagedSegmentByPosition(t *testing.T) {
	header := DefaultSegmentHeader().Encode()
	streamID := uuid.New()
	encodeRecord := func(position uint64) []byte {
		return (&LogRecord{Position: position, StreamID: streamID, StreamSeq: position, Payload: []byte("payload")}).Encode()
	}
	writeSegment := func(t *testing.T, directory string, positions ...uint64) {
		t.Helper()
		content := append([]byte(nil), header...)
		for _, position := range positions {
			content = append(content, encodeRecord(position)...)
		}
		if err := os.WriteFile(filepath.Join(directory, fmt.Sprintf("log-%019d.wal", positions[0])), content, 0644); err != nil {
			t.Fatalf("write segment %d: %v", positions[0], err)
		}
	}

	record3 := encodeRecord(3)
	record4 := encodeRecord(4)
	badCRC := append([]byte(nil), record4...)
	badCRC[len(badCRC)-1] ^= 0xFF
	valid3Only := slices.Concat(header, record3)
	tornFirst := slices.Concat(header, record3[:LogHeaderSize/2])
	validThenTorn := slices.Concat(header, record3, record4[:LogHeaderSize/2])
	validThenBadCRC := slices.Concat(header, record3, badCRC)

	cases := []struct {
		name          string
		hasBefore     bool
		hasAfter      bool
		targetClosed  bool
		targetContent []byte
		wantSentinel  error
		wantPositions []uint64 // nil means startup must fail without modifying disk
		wantRemaining []byte   // non-nil means target is renamed to closed 3-3.wal with these bytes; nil means removed
	}{
		{name: "empty/first", hasAfter: true, targetContent: []byte{}},
		{name: "empty/middle", hasBefore: true, hasAfter: true, targetContent: []byte{}},
		{name: "empty/newest", hasBefore: true, targetContent: []byte{}, wantPositions: []uint64{1, 2}},
		{name: "short_header/middle", hasBefore: true, hasAfter: true, targetContent: header[:5], wantSentinel: ErrTruncatedSegmentHeader},
		{name: "short_header/newest", hasBefore: true, targetContent: header[:5], wantPositions: []uint64{1, 2}},
		{name: "header_only/middle", hasBefore: true, hasAfter: true, targetContent: header},
		{name: "header_only/newest", hasBefore: true, targetContent: header, wantPositions: []uint64{1, 2}},
		{name: "wrong_magic/newest", hasBefore: true, targetContent: []byte("JUNK!"), wantSentinel: ErrInvalidSegmentMagic},
		{name: "torn_first/first", hasAfter: true, targetContent: tornFirst, wantSentinel: ErrTruncatedRecord},
		{name: "torn_first/middle", hasBefore: true, hasAfter: true, targetContent: tornFirst, wantSentinel: ErrTruncatedRecord},
		{name: "torn_first/newest", hasBefore: true, targetContent: tornFirst, wantPositions: []uint64{1, 2}},
		{name: "valid_then_torn/middle", hasBefore: true, hasAfter: true, targetContent: validThenTorn, wantSentinel: ErrTruncatedRecord},
		{name: "valid_then_torn/newest", hasBefore: true, targetContent: validThenTorn, wantPositions: []uint64{1, 2, 3}, wantRemaining: valid3Only},
		{name: "valid_then_bad_crc/middle", hasBefore: true, hasAfter: true, targetContent: validThenBadCRC, wantSentinel: ErrChecksumMismatch},
		{name: "valid_then_bad_crc/newest", hasBefore: true, targetContent: validThenBadCRC, wantPositions: []uint64{1, 2, 3}, wantRemaining: valid3Only},
		{name: "closed_newest_torn", hasBefore: true, targetClosed: true, targetContent: validThenTorn, wantSentinel: ErrTruncatedRecord},
		{name: "closed_newest_range_mismatch", hasBefore: true, targetClosed: true, targetContent: valid3Only},
		{name: "position_gap_healthy_files", hasBefore: true, hasAfter: true, wantPositions: []uint64{1, 2, 4, 5}},
	}

	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			directory := t.TempDir()
			if testCase.hasBefore {
				writeSegment(t, directory, 1, 2)
			}
			var targetPath string
			if testCase.targetContent != nil {
				if testCase.targetClosed {
					targetPath = filepath.Join(directory, FormatSegmentFileName(3, 4))
				} else {
					targetPath = filepath.Join(directory, "log-0000000000000000003.wal")
				}
				if err := os.WriteFile(targetPath, testCase.targetContent, 0644); err != nil {
					t.Fatalf("write target segment: %v", err)
				}
			}
			if testCase.hasAfter {
				writeSegment(t, directory, 4, 5)
			}

			store, records, err := NewLogSegmentStore(directory)
			if testCase.wantPositions == nil {
				if err == nil || !strings.Contains(err.Error(), targetPath) {
					t.Fatalf("error = %v, want error naming %s", err, targetPath)
				}
				if testCase.wantSentinel != nil && !errors.Is(err, testCase.wantSentinel) {
					t.Fatalf("error = %v, want %v", err, testCase.wantSentinel)
				}
				if gotBytes, readError := os.ReadFile(targetPath); readError != nil || !bytes.Equal(gotBytes, testCase.targetContent) {
					t.Fatalf("damaged file modified: readError=%v, len=%d want %d", readError, len(gotBytes), len(testCase.targetContent))
				}
				entries, readDirError := os.ReadDir(directory)
				if readDirError != nil {
					t.Fatalf("read dir: %v", readDirError)
				}
				for _, entry := range entries {
					if strings.HasSuffix(entry.Name(), ".recover") {
						t.Fatalf("unexpected recover backup %s on startup failure", entry.Name())
					}
				}
				return
			}
			if err != nil {
				t.Fatalf("NewLogSegmentStore failed: %v", err)
			}
			if err := store.Close(); err != nil {
				t.Fatalf("store.Close failed: %v", err)
			}

			gotPositions := make([]uint64, len(records))
			for i, record := range records {
				gotPositions[i] = record.Position
			}
			if !slices.Equal(gotPositions, testCase.wantPositions) {
				t.Fatalf("recovered positions = %v, want %v", gotPositions, testCase.wantPositions)
			}
			if targetPath == "" {
				return
			}
			if testCase.wantRemaining == nil {
				if _, statError := os.Stat(targetPath); !os.IsNotExist(statError) {
					t.Fatalf("expected %s to be removed, stat err = %v", targetPath, statError)
				}
			} else {
				closedPath := filepath.Join(directory, FormatSegmentFileName(3, 3))
				if _, statError := os.Stat(targetPath); !os.IsNotExist(statError) {
					t.Fatalf("expected un-rolled %s to be renamed, stat err = %v", targetPath, statError)
				}
				if gotBytes, readError := os.ReadFile(closedPath); readError != nil || !bytes.Equal(gotBytes, testCase.wantRemaining) {
					t.Fatalf("truncated closed segment mismatch: readError=%v, len=%d want %d", readError, len(gotBytes), len(testCase.wantRemaining))
				}
			}
		})
	}
}

func TestLogSegmentStore_ConcurrentReadFromAndRoll(t *testing.T) {
	dir := t.TempDir()
	store, _, err := NewLogSegmentStore(dir, WithNoFsync(true))
	if err != nil {
		t.Fatalf("NewLogSegmentStore failed: %v", err)
	}
	defer store.Close()

	streamID := uuid.New()
	done := make(chan struct{})
	errCh := make(chan error, 1)

	go func() {
		defer close(done)
		for pos := uint64(1); pos <= 40; pos++ {
			rec := &LogRecord{
				Position:  pos,
				StreamID:  streamID,
				StreamSeq: pos,
				Payload:   []byte("concurrent-payload"),
			}
			if err := store.AppendBatch([]*LogRecord{rec}); err != nil {
				errCh <- err
				return
			}
			if pos%4 == 0 {
				if _, err := store.Roll(); err != nil {
					errCh <- err
					return
				}
			}
		}
	}()

	for {
		var prev uint64
		if err := store.ReadFrom(1, func(r *LogRecord) error {
			if r.Position <= prev {
				return fmt.Errorf("non-monotonic position %d after %d", r.Position, prev)
			}
			prev = r.Position
			return nil
		}); err != nil {
			t.Fatalf("ReadFrom failed during concurrent AppendBatch/Roll: %v", err)
		}
		select {
		case <-done:
			select {
			case err := <-errCh:
				t.Fatalf("writer failed: %v", err)
			default:
			}
			var count int
			if err := store.ReadFrom(1, func(r *LogRecord) error {
				count++
				return nil
			}); err != nil {
				t.Fatalf("final ReadFrom failed: %v", err)
			}
			if count != 40 {
				t.Fatalf("final ReadFrom count = %d, want 40", count)
			}
			return
		default:
		}
	}
}
