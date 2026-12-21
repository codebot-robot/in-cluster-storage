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

package streamserver

import (
	"bytes"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"

	"github.com/gke-labs/in-cluster-storage/pkg/errutil"
	"github.com/gke-labs/in-cluster-storage/pkg/tempfile"
	"github.com/google/uuid"
)

// writerLockRecord holds the durable writer lock state for one stream.
type writerLockRecord struct {
	epoch  uint64
	holder string
}

// writerLockStore manages persistence of stream writer lock state across restarts and idle evictions.
type writerLockStore interface {
	// load reads the stream's writer lock record from disk. If the file does not exist,
	// it returns the zero record and nil error. If the file is unreadable or corrupt,
	// it returns an error describing the failure.
	load(streamID uuid.UUID) (writerLockRecord, error)

	// save writes record to directory/<streamID> using a temporary file, fsync,
	// atomic rename, and directory fsync.
	save(streamID uuid.UUID, record writerLockRecord) error
}

// diskWriterLockStore persists writer lock state as small files under <dataDir>/writer-locks/<streamID>.
type diskWriterLockStore struct {
	// directory is the directory where stream writer lock files are stored.
	directory string
}

// newDiskWriterLockStore creates a writerLockStore that persists writer lock files in directory.
func newDiskWriterLockStore(directory string) writerLockStore {
	return &diskWriterLockStore{directory: directory}
}

// Interface satisfaction checks.
var (
	_ writerLockStore = (*diskWriterLockStore)(nil)
	_                 = (*diskWriterLockStore).load
	_                 = (*diskWriterLockStore).save
)

// encodeWriterLockRecord serializes a writer lock record as "<epoch> <hex-holder>\n".
// An empty holder is encoded as "<epoch> \n".
func encodeWriterLockRecord(record writerLockRecord) []byte {
	return []byte(strconv.FormatUint(record.epoch, 10) + " " + hex.EncodeToString([]byte(record.holder)) + "\n")
}

// decodeWriterLockRecord parses a writer lock file encoded as "<epoch> <hex-holder>\n",
// or the legacy holder-only format "<hex-holder>\n" (decoded with epoch 0).
func decodeWriterLockRecord(data []byte) (writerLockRecord, error) {
	if !bytes.HasSuffix(data, []byte("\n")) {
		return writerLockRecord{}, errors.New("missing trailing newline")
	}
	line := string(data[:len(data)-1])
	if len(line) == 0 {
		return writerLockRecord{}, errors.New("empty file")
	}

	epochText, holderHex, hasSpace := strings.Cut(line, " ")
	if !hasSpace {
		decoded, err := hex.DecodeString(line)
		if err != nil {
			return writerLockRecord{}, err
		}
		if len(decoded) == 0 {
			return writerLockRecord{}, errors.New("empty client ID")
		}
		return writerLockRecord{holder: string(decoded)}, nil
	}

	epoch, err := strconv.ParseUint(epochText, 10, 64)
	if err != nil {
		return writerLockRecord{}, fmt.Errorf("invalid epoch: %w", err)
	}
	decoded, err := hex.DecodeString(holderHex)
	if err != nil {
		return writerLockRecord{}, fmt.Errorf("invalid holder: %w", err)
	}
	return writerLockRecord{epoch: epoch, holder: string(decoded)}, nil
}

// load reads the stream's writer lock record from disk. If the file does not exist,
// it returns the zero record and nil error. If the file is unreadable or corrupt,
// it returns an error with the file path describing the failure.
func (s *diskWriterLockStore) load(streamID uuid.UUID) (writerLockRecord, error) {
	filePath := filepath.Join(s.directory, streamID.String())
	data, err := os.ReadFile(filePath)
	if err != nil {
		if os.IsNotExist(err) {
			return writerLockRecord{}, nil
		}
		return writerLockRecord{}, fmt.Errorf("reading writer lock file %s: %w", filePath, err)
	}

	record, err := decodeWriterLockRecord(data)
	if err != nil {
		return writerLockRecord{}, fmt.Errorf("writer lock file %s is corrupt: %w", filePath, err)
	}
	return record, nil
}

// save writes record to directory/<streamID> using a temporary file, fsync,
// atomic rename, and directory fsync.
func (s *diskWriterLockStore) save(streamID uuid.UUID, record writerLockRecord) error {
	if err := os.MkdirAll(s.directory, 0755); err != nil {
		return err
	}

	tempFile, err := tempfile.Create(s.directory, ".tmp-holder-*")
	if err != nil {
		return err
	}
	defer errutil.CloseAndLog(tempFile, "temporary holder file")

	if _, err := tempFile.Write(encodeWriterLockRecord(record)); err != nil {
		return err
	}

	if err := tempFile.Sync(); err != nil {
		return err
	}

	targetPath := filepath.Join(s.directory, streamID.String())
	if err := tempFile.RenameTo(targetPath); err != nil {
		return err
	}

	if err := tempFile.Close(); err != nil {
		return err
	}

	directoryFile, err := os.Open(s.directory)
	if err != nil {
		return err
	}
	defer errutil.CloseAndLog(directoryFile, "writer locks directory")

	if err := directoryFile.Sync(); err != nil {
		return err
	}

	return nil
}

// holderFile tracks what one stream's writer lock file is known to contain, so the
// file is read once after the stream state is created and written only when the record changes.
type holderFile struct {
	// mu serialises attaching sessions and holder clears of one stream and guards
	// the fields below. It is held across the file I/O.
	// Lock order: holderFile.mu, then Server.mu, then streamState.mu.
	mu sync.Mutex
	// loaded reports whether the file has been read since the stream state was created.
	loaded bool
	// contents is the record the file is known to contain; zero when no file exists.
	contents writerLockRecord
	// saveFailed reports that the last save failed, so the file may contain either the record in
	// contents or the record that save was for. The next save always writes.
	saveFailed bool
}

// loadLocked reads the stream's writer lock file once from store.
// If the file was already loaded, it returns the known contents and firstLoad=false without reading disk.
// Requires f.mu to be held.
func (f *holderFile) loadLocked(store writerLockStore, streamID uuid.UUID) (record writerLockRecord, firstLoad bool, err error) {
	if f.loaded {
		return f.contents, false, nil
	}
	recorded, err := store.load(streamID)
	if err != nil {
		return writerLockRecord{}, false, err
	}
	f.loaded = true
	f.contents = recorded
	return recorded, true, nil
}

// needsSaveLocked reports whether the writer lock file needs to be saved for record.
// It returns true if the last save failed or if the file contents differ from record.
// Requires f.mu to be held.
func (f *holderFile) needsSaveLocked(record writerLockRecord) bool {
	return f.saveFailed || f.contents != record
}

// saveLocked writes record as the stream's writer lock state to store.
// It sets saveFailed on error; on success clears it and sets contents.
// Requires f.mu to be held.
func (f *holderFile) saveLocked(store writerLockStore, streamID uuid.UUID, record writerLockRecord) error {
	if err := store.save(streamID, record); err != nil {
		f.saveFailed = true
		return err
	}
	f.saveFailed = false
	f.contents = record
	return nil
}

// clearLocked clears the stream's writer lock holder in store while keeping its recorded epoch.
// On success it records the cleared holder; on failure it marks saveFailed and leaves the last
// recorded contents in place so a later save or eviction pass rewrites the file.
// Requires f.mu to be held.
func (f *holderFile) clearLocked(store writerLockStore, streamID uuid.UUID) error {
	return f.saveLocked(store, streamID, writerLockRecord{epoch: f.contents.epoch})
}
