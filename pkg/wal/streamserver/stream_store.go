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
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"

	"github.com/gke-labs/in-cluster-storage/pkg/errutil"
	"github.com/gke-labs/in-cluster-storage/pkg/objectfs/blob"
	"github.com/gke-labs/in-cluster-storage/pkg/objectstore"
	"github.com/gke-labs/in-cluster-storage/pkg/scoped"
	"github.com/gke-labs/in-cluster-storage/pkg/wal"
	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"
)

const (
	DefaultStreamSealInterval = 1 * time.Hour
	DefaultStreamSealBytes    = 64 * 1024 * 1024

	attributeStreamRecoverStreams           = "wal.startup.stream_recover.streams"
	attributeStreamRecoverAggregatedRecords = "wal.startup.stream_recover.aggregated_records"
)

// StreamMeta describes a sealed per-stream WAL file.
type StreamMeta struct {
	FromSeq uint64
	ToSeq   uint64
	ToPos   uint64 // position of the last record in this sealed file
	Path    string // local path on disk if present
	Key     string // object storage key if uploaded
}

// remoteListing is what this process knows about one stream's sealed objects
// in the object store. It is created only by a successful listing, is never
// removed while the process lives (one small entry per sealed object per
// stream), and from then on is kept current by this process's own uploads and
// trims. This assumes one stream server process per bucket prefix (the manifest
// runs one replica), so nothing else writes or deletes these objects while the
// process lives. Idle writer eviction does not drop it, so a stream that was
// listed once is never listed again.
//
// Lock order: streamWriter.mu, then StreamStore.listingsMu (released before
// backend.ListObjects); streamWriter.mu, then remoteListing.mu.
// StreamStore.listingsMu and remoteListing.mu are never nested.
type remoteListing struct {
	// mu guards objects and uploadedTo.
	mu sync.Mutex
	// objects are the sealed objects known to be in the object store.
	objects []remoteObject
	// uploadedTo is the highest stream sequence covered by objects.
	uploadedTo uint64
}

// remoteObject is one sealed per-stream object in the object store.
type remoteObject struct {
	fromSeq uint64
	toSeq   uint64
	key     string
}

// add records that the object key, covering fromSeq to toSeq, is in the object store.
func (l *remoteListing) add(fromSeq, toSeq uint64, key string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, object := range l.objects {
		if object.key == key {
			return
		}
	}
	l.objects = append(l.objects, remoteObject{fromSeq: fromSeq, toSeq: toSeq, key: key})
	if toSeq > l.uploadedTo {
		l.uploadedTo = toSeq
	}
}

// remove records that the object key was deleted from the object store.
// uploadedTo does not go back: it says how far the stream was uploaded.
func (l *remoteListing) remove(key string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	remaining := l.objects[:0]
	for _, object := range l.objects {
		if object.key != key {
			remaining = append(remaining, object)
		}
	}
	l.objects = remaining
}

// snapshot returns a copy of the known objects and the uploaded watermark.
func (l *remoteListing) snapshot() ([]remoteObject, uint64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]remoteObject(nil), l.objects...), l.uploadedTo
}

type streamWriter struct {
	mu                  sync.Mutex
	streamID            uuid.UUID
	dir                 string
	openFrom            uint64
	lastSeq             uint64
	firstPos            uint64
	lastPos             uint64
	recCount            int
	fileSize            int64
	openTime            time.Time
	pending             []*wal.LogRecord
	sealed              []*StreamMeta
	uploadedTo          uint64
	uploadedPos         uint64
	sealedSinceLastPass bool
	evicted             bool

	// listing is the stream's remote listing, nil until loadSealedLocked has
	// merged it into sealed and uploadedTo. Guarded by mu.
	listing *remoteListing
}

func (w *streamWriter) appendRecords(records []*wal.LogRecord) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.evicted {
		return false
	}
	w.pending = append(w.pending, records...)
	return true
}

func (w *streamWriter) flushPending() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.flushPendingLocked()
}

func (w *streamWriter) flushPendingLocked() error {
	if len(w.pending) == 0 {
		return nil
	}
	if err := os.MkdirAll(w.dir, 0755); err != nil {
		return fmt.Errorf("failed to create stream dir %s: %w", w.dir, err)
	}
	if w.recCount == 0 && len(w.pending) > 0 {
		w.openFrom = w.pending[0].StreamSeq
	} else if w.openFrom == 0 {
		w.openFrom = w.pending[0].StreamSeq
	}
	if w.openTime.IsZero() {
		w.openTime = time.Now()
	}

	openPath := filepath.Join(w.dir, wal.FormatStreamFileName(w.openFrom, 0, false))
	stat, statErr := os.Stat(openPath)
	f, err := os.OpenFile(openPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		return fmt.Errorf("failed to open stream file %s: %w", openPath, err)
	}

	var buf bytes.Buffer
	// If an open per-stream file already exists from before format versioning, it continues to grow without a header;
	// such legacy files are accepted at read time behind the --accept-unversioned-segments flag.
	if statErr != nil || stat.Size() == 0 {
		buf.Write(wal.DefaultSegmentHeader().Encode())
	}
	for _, rec := range w.pending {
		buf.Write(rec.Encode())
		if rec.StreamSeq > w.lastSeq {
			w.lastSeq = rec.StreamSeq
		}
		if w.firstPos == 0 || rec.Position < w.firstPos {
			w.firstPos = rec.Position
		}
		if rec.Position > w.lastPos {
			w.lastPos = rec.Position
		}
		w.recCount++
	}
	w.pending = nil

	n, writeErr := f.Write(buf.Bytes())
	closeErr := f.Close()
	if writeErr != nil {
		return fmt.Errorf("failed to write to stream file %s: %w", openPath, writeErr)
	}
	if closeErr != nil {
		return fmt.Errorf("failed to close stream file %s: %w", openPath, closeErr)
	}
	w.fileSize += int64(n)
	return nil
}

func (w *streamWriter) uploadSealedMetaLocked(ctx context.Context, backend objectstore.Backend, m *StreamMeta) error {
	if backend == nil || m.Key != "" || m.Path == "" {
		return nil
	}
	data, err := os.ReadFile(m.Path)
	if err != nil {
		return err
	}
	stream := blob.NewByteStreamFromBytes(data)
	defer errutil.CloseAndLog(stream, fmt.Sprintf("sealed stream %s", m.Path))
	objKey := wal.FormatStreamObjectKey(w.streamID, m.FromSeq, m.ToSeq)
	if _, err := backend.PutObject(ctx, "", objKey, stream); err != nil {
		return fmt.Errorf("failed to upload sealed stream file %s: %w", objKey, err)
	}
	m.Key = objKey
	if w.listing != nil {
		w.listing.add(m.FromSeq, m.ToSeq, objKey)
	}
	if m.ToSeq > w.uploadedTo {
		w.uploadedTo = m.ToSeq
		w.uploadedPos = m.ToPos
	}
	return nil
}

func (w *streamWriter) sealLocked(ctx context.Context, backend objectstore.Backend) (*StreamMeta, error) {
	if err := w.flushPendingLocked(); err != nil {
		return nil, err
	}
	if w.recCount == 0 || w.openFrom == 0 {
		return nil, nil // idle stream, do not seal empty file
	}

	openPath := filepath.Join(w.dir, wal.FormatStreamFileName(w.openFrom, 0, false))
	f, err := os.OpenFile(openPath, os.O_WRONLY, 0644)
	if err != nil {
		return nil, fmt.Errorf("failed to open stream file %s for fsync: %w", openPath, err)
	}
	if err := f.Sync(); err != nil {
		errutil.CloseAndLog(f, fmt.Sprintf("stream file %s", openPath))
		return nil, fmt.Errorf("failed to fsync stream file %s: %w", openPath, err)
	}
	if err := f.Close(); err != nil {
		return nil, fmt.Errorf("failed to close stream file %s: %w", openPath, err)
	}

	sealedName := wal.FormatStreamFileName(w.openFrom, w.lastSeq, true)
	sealedPath := filepath.Join(w.dir, sealedName)
	if err := os.Rename(openPath, sealedPath); err != nil {
		return nil, fmt.Errorf("failed to rename stream file %s to %s: %w", openPath, sealedPath, err)
	}

	meta := &StreamMeta{
		FromSeq: w.openFrom,
		ToSeq:   w.lastSeq,
		ToPos:   w.lastPos,
		Path:    sealedPath,
	}

	// Rename completes the seal: update sealed list and advance openFrom immediately.
	w.sealed = append(w.sealed, meta)
	w.openFrom = w.lastSeq + 1
	w.recCount = 0
	w.fileSize = 0
	w.openTime = time.Time{}
	w.sealedSinceLastPass = true

	// Upload is an idempotent follow-up; if it fails, meta remains in w.sealed to retry.
	if err := w.uploadSealedMetaLocked(ctx, backend, meta); err != nil {
		scoped.Log(ctx).Info("failed to upload sealed stream file", "path", sealedPath, "err", err)
		return meta, err
	}

	return meta, nil
}

func (w *streamWriter) hasPendingSealedUploadsLocked() bool {
	for _, m := range w.sealed {
		if m.Key == "" {
			return true
		}
	}
	return false
}

func (w *streamWriter) uploadPendingSealedLocked(ctx context.Context, backend objectstore.Backend) error {
	var firstErr error
	for _, m := range w.sealed {
		if err := w.uploadSealedMetaLocked(ctx, backend, m); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// loadSealedLocked merges the stream's local sealed files and its remote
// listing into w.sealed and w.uploadedTo. The remote listing comes from store:
// it is listed from the object store the first time any writer of the stream
// asks, and reused afterwards. Local sealed files may already have been merged
// into w.sealed if loading then fails on the remote listing, but w.listing
// remains nil so the next call tries again. w.mu must be held.
func (w *streamWriter) loadSealedLocked(ctx context.Context, store *StreamStore) error {
	entries, err := os.ReadDir(w.dir)
	if err != nil && !os.IsNotExist(err) {
		return fmt.Errorf("failed to read stream directory %s: %w", w.dir, err)
	}
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		from, to, sealed, err := wal.ParseStreamPath(entry.Name())
		if err != nil || !sealed {
			continue
		}
		w.mergeSealedLocked(from, to, filepath.Join(w.dir, entry.Name()), "")
	}

	listing, err := store.remoteListingFor(ctx, w.streamID)
	if err != nil {
		return err
	}
	objects, uploadedTo := listing.snapshot()
	for _, object := range objects {
		w.mergeSealedLocked(object.fromSeq, object.toSeq, "", object.key)
	}
	if uploadedTo > w.uploadedTo {
		w.uploadedTo = uploadedTo
	}
	if uploadedTo > w.lastSeq {
		w.lastSeq = uploadedTo
	}
	w.listing = listing
	sort.Slice(w.sealed, func(i, j int) bool {
		return w.sealed[i].FromSeq < w.sealed[j].FromSeq
	})
	return nil
}

// mergeSealedLocked adds a sealed file covering from..to to w.sealed, or fills
// in the local path or object key of the entry already there. w.mu must be held.
func (w *streamWriter) mergeSealedLocked(from, to uint64, localPath, objectKey string) {
	if to > w.lastSeq {
		w.lastSeq = to
	}
	for _, meta := range w.sealed {
		if meta.FromSeq == from && meta.ToSeq == to {
			if meta.Path == "" {
				meta.Path = localPath
			}
			if meta.Key == "" {
				meta.Key = objectKey
			}
			return
		}
	}
	w.sealed = append(w.sealed, &StreamMeta{FromSeq: from, ToSeq: to, Path: localPath, Key: objectKey})
}

// getSealedMetas returns the stream's sealed files, local and remote, loading
// them first if this writer has not yet.
func (w *streamWriter) getSealedMetas(ctx context.Context, store *StreamStore) ([]*StreamMeta, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.listing == nil {
		if err := w.loadSealedLocked(ctx, store); err != nil {
			return nil, err
		}
	}
	res := make([]*StreamMeta, len(w.sealed))
	copy(res, w.sealed)
	return res, nil
}

func (w *streamWriter) recoverStream(ctx context.Context, store *StreamStore, aggRecords []*wal.LogRecord, opts ...wal.ScanOption) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	// 1. Scan local directory for sealed and open files
	entries, err := os.ReadDir(w.dir)
	if err != nil && !os.IsNotExist(err) {
		return fmt.Errorf("failed to read stream directory %s: %w", w.dir, err)
	}
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		from, to, sealed, err := wal.ParseStreamPath(e.Name())
		if err != nil {
			continue
		}
		filePath := filepath.Join(w.dir, e.Name())
		if sealed {
			w.sealed = append(w.sealed, &StreamMeta{FromSeq: from, ToSeq: to, Path: filePath})
			if to > w.lastSeq {
				w.lastSeq = to
			}
		} else {
			recs, meta, err := wal.ScanLogSegmentFile(filePath, opts...)
			if err != nil {
				return fmt.Errorf("failed to scan open segment file %s: %w", filePath, err)
			}
			if meta != nil {
				w.openFrom = from
				w.recCount = meta.RecordCount
				w.fileSize = meta.Size
				if len(recs) > 0 {
					if w.firstPos == 0 || recs[0].Position < w.firstPos {
						w.firstPos = recs[0].Position
					}
					if recs[len(recs)-1].StreamSeq > w.lastSeq {
						w.lastSeq = recs[len(recs)-1].StreamSeq
					}
					if recs[len(recs)-1].Position > w.lastPos {
						w.lastPos = recs[len(recs)-1].Position
					}
				}
			}
		}
	}

	// 2. Load remote sealed files. Start-up continues without them: the stream
	// stays unlisted, so the first call that needs it lists again.
	// 3. Upload any local sealed files that were not uploaded, only once loaded.
	if err := w.loadSealedLocked(ctx, store); err != nil {
		scoped.Log(ctx).Error(err, "failed to load sealed files during recovery", "stream", w.streamID)
	} else if err := w.uploadPendingSealedLocked(ctx, store.backend); err != nil {
		scoped.Log(ctx).Info("failed to upload pending sealed files during recovery", "stream", w.streamID, "err", err)
	}

	// 4. Catch up missing records from aggregated log, keeping the first
	// occurrence of each sequence in ascending StreamSeq order.
	var missingRecords []*wal.LogRecord
	seen := make(map[uint64]struct{})
	for _, record := range aggRecords {
		if record.StreamID != w.streamID || record.StreamSeq <= w.lastSeq {
			continue
		}
		if _, exists := seen[record.StreamSeq]; exists {
			continue
		}
		seen[record.StreamSeq] = struct{}{}
		missingRecords = append(missingRecords, record)
	}
	sort.Slice(missingRecords, func(i, j int) bool {
		return missingRecords[i].StreamSeq < missingRecords[j].StreamSeq
	})
	w.pending = append(w.pending, missingRecords...)
	return w.flushPendingLocked()
}

// ReadRecordsFromOffset reads valid LogRecords from path starting at startOffset, returning records and nextOffset.
func ReadRecordsFromOffset(path string, startOffset int64, opts ...wal.ScanOption) ([]*wal.LogRecord, int64, error) {
	var opt wal.ScanOptions
	for _, o := range opts {
		o(&opt)
	}

	f, err := os.Open(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, startOffset, nil
		}
		return nil, startOffset, err
	}
	defer errutil.CloseAndLog(f, fmt.Sprintf("stream file %s", path))

	nextOffset := startOffset
	if startOffset == 0 {
		_, hdrOffset, err := wal.ReadSegmentHeader(f, opt.AcceptUnversioned)
		if err != nil {
			if errors.Is(err, io.EOF) {
				return nil, 0, nil
			}
			return nil, 0, err
		}
		nextOffset = hdrOffset
	} else {
		if _, err := f.Seek(startOffset, io.SeekStart); err != nil {
			return nil, startOffset, err
		}
	}

	var records []*wal.LogRecord
	for {
		rec, err := wal.DecodeLogRecord(f)
		if err != nil {
			break
		}
		records = append(records, rec)
		nextOffset += int64(wal.LogHeaderSize + len(rec.Payload))
	}
	return records, nextOffset, nil
}

// StreamStore manages per-stream WAL files on local disk and object storage.
type StreamStore struct {
	mu                sync.RWMutex
	dataDir           string
	backend           objectstore.Backend
	sealInterval      time.Duration
	sealBytes         int64
	acceptUnversioned bool

	streams     map[string]*streamWriter
	writeNotify chan struct{}

	// listingsMu guards listings.
	listingsMu sync.Mutex
	// listings holds the remote listing of every stream listed successfully
	// in this process, by stream ID. Entries are never removed.
	listings        map[string]*remoteListing
	coverageMu      sync.Mutex
	segmentReqs     map[string]map[string]uint64 // segPath -> streamID string -> maxSeq
	coveredSegments map[string]struct{}          // segment paths already covered by coverage.json

	localStore *wal.LogSegmentStore
	evictHook  func(context.Context)
}

// SetAcceptUnversioned configures whether unversioned segments/streams are accepted during recovery.
func (s *StreamStore) SetAcceptUnversioned(accept bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.acceptUnversioned = accept
}

// SetLocalStore registers the local aggregated log segment store so segment GC
// deletes the local closed segment file alongside its object in permanent storage.
func (s *StreamStore) SetLocalStore(localStore *wal.LogSegmentStore) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.localStore = localStore
}

// SetEvictHook registers a callback invoked on each idle eviction pass before writers are evicted.
func (s *StreamStore) SetEvictHook(hook func(context.Context)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.evictHook = hook
}

// NewStreamStore creates and initializes a StreamStore.
func NewStreamStore(dataDir string, backend objectstore.Backend, sealInterval time.Duration, sealBytes int64) *StreamStore {
	if sealInterval <= 0 {
		sealInterval = DefaultStreamSealInterval
	}
	if sealBytes <= 0 {
		sealBytes = DefaultStreamSealBytes
	}
	return &StreamStore{
		dataDir:         dataDir,
		backend:         backend,
		sealInterval:    sealInterval,
		sealBytes:       sealBytes,
		streams:         make(map[string]*streamWriter),
		listings:        make(map[string]*remoteListing),
		writeNotify:     make(chan struct{}, 1),
		segmentReqs:     make(map[string]map[string]uint64),
		coveredSegments: make(map[string]struct{}),
	}
}

// Run implements lifecycle.Runnable, periodically flushing pending per-stream
// records, sealing open stream files, running aggregated segment GC, and
// evicting idle stream writers until ctx is cancelled.
func (s *StreamStore) Run(ctx context.Context) error {
	tickInterval := s.sealInterval
	if tickInterval > 50*time.Millisecond && tickInterval > time.Second {
		tickInterval = time.Second
	} else if tickInterval > 50*time.Millisecond {
		tickInterval = 50 * time.Millisecond
	}
	sealTicker := time.NewTicker(tickInterval)
	defer sealTicker.Stop()

	flushTicker := time.NewTicker(10 * time.Millisecond)
	defer flushTicker.Stop()

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-s.writeNotify:
			s.flushAllPending(ctx)
		case <-flushTicker.C:
			s.flushAllPending(ctx)
		case <-sealTicker.C:
			sealCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
			s.checkSealsAndGC(sealCtx)
			cancel()
		}
	}
}

func (s *StreamStore) allWriters() []*streamWriter {
	s.mu.RLock()
	defer s.mu.RUnlock()
	res := make([]*streamWriter, 0, len(s.streams))
	for _, w := range s.streams {
		res = append(res, w)
	}
	return res
}

func (s *StreamStore) flushAllPending(ctx context.Context) {
	for _, w := range s.allWriters() {
		w.mu.Lock()
		if len(w.pending) > 0 {
			if err := w.flushPendingLocked(); err != nil {
				scoped.Log(ctx).Info("failed to flush pending records", "stream", w.streamID, "err", err)
			}
		}
		w.mu.Unlock()
	}
}

func (s *StreamStore) checkSealsAndGC(ctx context.Context) {
	for _, w := range s.allWriters() {
		w.mu.Lock()
		if w.listing == nil {
			if err := w.loadSealedLocked(ctx, s); err != nil {
				scoped.Log(ctx).Error(err, "failed to load sealed files", "stream", w.streamID)
				w.mu.Unlock()
				continue
			}
		}
		if err := w.flushPendingLocked(); err != nil {
			scoped.Log(ctx).Info("failed to flush pending records", "stream", w.streamID, "err", err)
		}
		if err := w.uploadPendingSealedLocked(ctx, s.backend); err != nil {
			scoped.Log(ctx).Info("failed to upload pending sealed files", "stream", w.streamID, "err", err)
		}
		if (w.recCount > 0) && (w.fileSize >= s.sealBytes || (!w.openTime.IsZero() && time.Since(w.openTime) >= s.sealInterval)) {
			if _, err := w.sealLocked(ctx, s.backend); err != nil {
				scoped.Log(ctx).Info("failed to seal stream", "stream", w.streamID, "err", err)
			}
		}
		w.mu.Unlock()
	}

	if _, err := s.CheckSegmentGC(ctx); err != nil {
		scoped.Log(ctx).Info("failed to run aggregated segment GC", "err", err)
	}

	s.mu.Lock()
	evictHook := s.evictHook
	s.mu.Unlock()

	if evictHook != nil {
		evictHook(ctx)
	}

	s.mu.Lock()
	s.evictIdleWritersLocked()
	s.mu.Unlock()

	s.saveCoverage(ctx)
}

func (s *StreamStore) canEvictStream(streamID uuid.UUID, witnessSeq, s3Seq uint64) bool {
	s.mu.RLock()
	w := s.streams[streamID.String()]
	s.mu.RUnlock()
	if w == nil {
		return true
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if len(w.pending) > 0 || w.recCount > 0 || w.sealedSinceLastPass || w.hasPendingSealedUploadsLocked() {
		return false
	}
	return witnessSeq <= w.uploadedTo && s3Seq <= w.uploadedTo
}

func (s *StreamStore) evictIdleWritersLocked() {
	for sid, w := range s.streams {
		w.mu.Lock()
		canEvict := len(w.pending) == 0 && w.recCount == 0 && !w.sealedSinceLastPass && !w.hasPendingSealedUploadsLocked()
		if canEvict {
			w.evicted = true
			delete(s.streams, sid)
		} else {
			w.sealedSinceLastPass = false
		}
		w.mu.Unlock()
	}
}

// remoteListingFor returns the stream's remote listing, listing the object
// store the first time the stream is asked for. This is the only place that
// lists a stream's sealed objects. A failed listing is returned and nothing is
// kept, so the stream stays unlisted and the next call lists again.
func (s *StreamStore) remoteListingFor(ctx context.Context, streamID uuid.UUID) (*remoteListing, error) {
	streamKey := streamID.String()
	s.listingsMu.Lock()
	listing := s.listings[streamKey]
	s.listingsMu.Unlock()
	if listing != nil {
		return listing, nil
	}

	listing = &remoteListing{}
	if s.backend != nil {
		for entry, err := range s.backend.ListObjects(ctx, "", fmt.Sprintf("streams/%s/", streamKey)) {
			if err != nil {
				return nil, fmt.Errorf("failed to list remote sealed objects for stream %s: %w", streamKey, err)
			}
			from, to, sealed, err := wal.ParseStreamPath(entry.Key)
			if err != nil || !sealed {
				continue
			}
			listing.add(from, to, entry.Key)
		}
	}

	s.listingsMu.Lock()
	defer s.listingsMu.Unlock()
	if existing := s.listings[streamKey]; existing != nil {
		return existing, nil
	}
	s.listings[streamKey] = listing
	return listing, nil
}

// EnsureDiscovered loads the stream's sealed files if its writer has not yet,
// returning the highest uploaded sequence. It fails if the stream has never
// been listed in this process and the listing fails.
func (s *StreamStore) EnsureDiscovered(ctx context.Context, streamID uuid.UUID) (uint64, error) {
	w := s.getOrCreateStream(streamID)
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.listing == nil {
		if err := w.loadSealedLocked(ctx, s); err != nil {
			return 0, err
		}
	}
	return w.uploadedTo, nil
}

func (s *StreamStore) getOrCreateStream(streamID uuid.UUID) *streamWriter {
	s.mu.Lock()
	defer s.mu.Unlock()
	sid := streamID.String()
	w, exists := s.streams[sid]
	if !exists {
		w = &streamWriter{
			streamID: streamID,
			dir:      filepath.Join(s.dataDir, "streams", sid),
		}
		s.streams[sid] = w
	}
	return w
}

func (s *StreamStore) getStream(streamID uuid.UUID) *streamWriter {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.streams[streamID.String()]
}

// AppendRecords enqueues records to their respective per-stream in-memory buffers.
// Disk I/O is performed strictly off the critical path.
func (s *StreamStore) AppendRecords(records []*wal.LogRecord) {
	if len(records) == 0 {
		return
	}
	byStream := make(map[uuid.UUID][]*wal.LogRecord)
	for _, rec := range records {
		byStream[rec.StreamID] = append(byStream[rec.StreamID], rec)
	}

	for streamID, recs := range byStream {
		for {
			w := s.getOrCreateStream(streamID)
			if w.appendRecords(recs) {
				break
			}
		}
	}

	select {
	case s.writeNotify <- struct{}{}:
	default:
	}
}

// SealStream seals and uploads the open file for streamID.
func (s *StreamStore) SealStream(ctx context.Context, streamID uuid.UUID) (*StreamMeta, error) {
	w := s.getOrCreateStream(streamID)
	w.mu.Lock()
	if w.listing == nil {
		if err := w.loadSealedLocked(ctx, s); err != nil {
			w.mu.Unlock()
			scoped.Log(ctx).Error(err, "failed to load sealed files", "stream", streamID)
			return nil, err
		}
	}
	if err := w.uploadPendingSealedLocked(ctx, s.backend); err != nil {
		scoped.Log(ctx).Info("failed to upload pending sealed files", "stream", streamID, "err", err)
	}
	meta, err := w.sealLocked(ctx, s.backend)
	w.mu.Unlock()
	s.saveCoverage(ctx)
	return meta, err
}

// SealAll flushes, seals, and uploads all active streams with records.
func (s *StreamStore) SealAll(ctx context.Context) ([]*StreamMeta, error) {
	var sealed []*StreamMeta
	var errs []error
	for _, w := range s.allWriters() {
		w.mu.Lock()
		if w.listing == nil {
			if err := w.loadSealedLocked(ctx, s); err != nil {
				w.mu.Unlock()
				scoped.Log(ctx).Error(err, "failed to load sealed files", "stream", w.streamID)
				errs = append(errs, err)
				continue
			}
		}
		if err := w.uploadPendingSealedLocked(ctx, s.backend); err != nil {
			errs = append(errs, err)
		}
		meta, err := w.sealLocked(ctx, s.backend)
		w.mu.Unlock()
		if err != nil {
			errs = append(errs, err)
		}
		if meta != nil {
			sealed = append(sealed, meta)
		}
	}
	s.saveCoverage(ctx)
	return sealed, errors.Join(errs...)
}

// StreamCoverage describes the covered position below which all known stream records are in sealed files.
type StreamCoverage struct {
	CoveredPos uint64 `json:"covered_position"`
}

func (s *StreamStore) writeCoverageFile(cov StreamCoverage) error {
	data, err := json.Marshal(cov)
	if err != nil {
		return fmt.Errorf("failed to marshal coverage index: %w", err)
	}
	p := filepath.Join(s.dataDir, "coverage.json")
	if err := os.WriteFile(p, data, 0644); err != nil {
		return fmt.Errorf("failed to write coverage index %s: %w", p, err)
	}
	return nil
}

func (s *StreamStore) saveCoverage(ctx context.Context) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var minPos uint64
	hasRecords := false
	for _, w := range s.streams {
		w.mu.Lock()
		upPos := w.uploadedPos
		fPos := w.firstPos
		w.mu.Unlock()

		if fPos == 0 && upPos == 0 {
			continue // idle stream with no records
		}

		covPos := upPos
		if covPos == 0 && fPos > 0 {
			covPos = fPos - 1
		}

		if !hasRecords || covPos < minPos {
			minPos = covPos
			hasRecords = true
		}
	}
	if hasRecords {
		cov := StreamCoverage{
			CoveredPos: minPos,
		}
		if err := s.writeCoverageFile(cov); err != nil {
			scoped.Log(ctx).Info("failed to persist stream coverage", "err", err)
		}
	}
}

// LoadCoverage loads the persisted coverage index from dataDir.
// If coverage.json does not exist, it returns 0, nil.
func (s *StreamStore) LoadCoverage() (uint64, error) {
	covPath := filepath.Join(s.dataDir, "coverage.json")
	data, err := os.ReadFile(covPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return 0, nil
		}
		return 0, fmt.Errorf("failed to read coverage index %s: %w", covPath, err)
	}

	var cov StreamCoverage
	if err := json.Unmarshal(data, &cov); err != nil {
		return 0, fmt.Errorf("failed to unmarshal coverage index %s: %w", covPath, err)
	}

	return cov.CoveredPos, nil
}

// TrackSegmentCoverage records the highest stream sequences contained in an aggregated segment.
func (s *StreamStore) TrackSegmentCoverage(segPath string, records []*wal.LogRecord) {
	s.coverageMu.Lock()
	defer s.coverageMu.Unlock()

	if _, covered := s.coveredSegments[segPath]; covered {
		return
	}

	reqs := make(map[string]uint64)
	for _, rec := range records {
		sid := rec.StreamID.String()
		if rec.StreamSeq > reqs[sid] {
			reqs[sid] = rec.StreamSeq
		}
	}
	s.segmentReqs[segPath] = reqs
}

// TrackCoveredSegment registers an aggregated segment already covered by sealed
// per-stream files so checkSegmentGC deletes it.
func (s *StreamStore) TrackCoveredSegment(segmentPath string) {
	s.coverageMu.Lock()
	defer s.coverageMu.Unlock()

	delete(s.segmentReqs, segmentPath)
	s.coveredSegments[segmentPath] = struct{}{}
}

// CheckSegmentGC deletes aggregated segments from object storage once all streams
// in the segment have sealed and uploaded files past their respective sequences in that segment.
func (s *StreamStore) CheckSegmentGC(ctx context.Context) ([]string, error) {
	_, deleted, err := s.checkSegmentGC(ctx)
	return deleted, err
}

func (s *StreamStore) deleteAggregatedSegment(ctx context.Context, segmentPath string) error {
	log := scoped.Log(ctx)

	s.mu.RLock()
	localStore := s.localStore
	s.mu.RUnlock()
	if localStore != nil {
		if err := localStore.DeleteSegment(filepath.Base(segmentPath)); err != nil {
			log.Error(err, "failed to delete local aggregated segment", "segment", segmentPath)
			return err
		}
	}
	if s.backend != nil {
		if err := s.backend.DeleteObject(ctx, "", segmentPath); err != nil {
			log.Error(err, "failed to delete covered aggregated segment", "segment", segmentPath)
			return err
		}
	}
	log.Info("deleted aggregated WAL segment covered by per-stream files", "segment", segmentPath)
	return nil
}

func (s *StreamStore) checkSegmentGC(ctx context.Context) (int, []string, error) {
	s.coverageMu.Lock()
	defer s.coverageMu.Unlock()

	checked := len(s.segmentReqs) + len(s.coveredSegments)
	var deleted []string
	var errs []error
	for segmentPath := range s.coveredSegments {
		if err := s.deleteAggregatedSegment(ctx, segmentPath); err != nil {
			errs = append(errs, err)
			continue
		}
		delete(s.coveredSegments, segmentPath)
		deleted = append(deleted, segmentPath)
	}
	for segPath, reqs := range s.segmentReqs {
		allCovered := true
		for sid, maxSeq := range reqs {
			id, err := uuid.Parse(sid)
			if err != nil {
				continue
			}
			w := s.getStream(id)
			if w == nil {
				allCovered = false
				break
			}
			w.mu.Lock()
			listed := w.listing != nil
			upTo := w.uploadedTo
			w.mu.Unlock()
			if !listed || upTo < maxSeq {
				allCovered = false
				break
			}
		}
		if allCovered && len(reqs) > 0 {
			if err := s.deleteAggregatedSegment(ctx, segPath); err != nil {
				errs = append(errs, err)
				continue
			}
			delete(s.segmentReqs, segPath)
			deleted = append(deleted, segPath)
		}
	}
	return checked, deleted, errors.Join(errs...)
}

// Recover scans local per-stream directories, recovers torn records, discovers
// remote sealed objects, and replays missing records from the aggregated log.
func (s *StreamStore) Recover(ctx context.Context, aggRecords []*wal.LogRecord) (err error) {
	ctx, span := scoped.StartSpan(ctx, spanStartupStreamRecover)
	var streamsCount int64
	defer func() {
		span.SetAttributes(
			attribute.Int64(attributeStreamRecoverStreams, streamsCount),
			attribute.Int64(attributeStreamRecoverAggregatedRecords, int64(len(aggRecords))),
		)
		scoped.EndSpan(span, &err)
	}()

	streamIDs := make(map[uuid.UUID]struct{})
	streamsDir := filepath.Join(s.dataDir, "streams")
	entries, err := os.ReadDir(streamsDir)
	if err != nil && !os.IsNotExist(err) {
		return fmt.Errorf("failed to read streams directory %s: %w", streamsDir, err)
	}
	for _, e := range entries {
		if e.IsDir() {
			id, err := uuid.Parse(e.Name())
			if err != nil {
				scoped.Log(ctx).Info("ignoring non-UUID directory", "directory", streamsDir, "name", e.Name(), "err", err)
				continue
			}
			streamIDs[id] = struct{}{}
		}
	}
	for _, rec := range aggRecords {
		streamIDs[rec.StreamID] = struct{}{}
	}
	s.mu.RLock()
	for sid := range s.streams {
		id, err := uuid.Parse(sid)
		if err != nil {
			s.mu.RUnlock()
			return fmt.Errorf("invalid stream UUID %q in stream store: %w", sid, err)
		}
		streamIDs[id] = struct{}{}
	}
	s.mu.RUnlock()

	streamsCount = int64(len(streamIDs))
	var errs []error
	for id := range streamIDs {
		w := s.getOrCreateStream(id)
		if err := w.recoverStream(ctx, s, aggRecords, wal.WithAcceptUnversioned(s.acceptUnversioned)); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// TrimStreamHistory deletes sealed per-stream files in object storage (and any
// matching local cached sealed files on disk) whose records are all <= trimSeq,
// strictly guarded by snapshotSeq. The newest uploaded sealed file is always
// retained so object storage preserves the stream's durable watermark across
// server restarts.
func (s *StreamStore) TrimStreamHistory(ctx context.Context, streamID uuid.UUID, trimSeq, snapshotSeq uint64) ([]string, error) {
	return s.trimStreamHistory(ctx, streamID, trimSeq, snapshotSeq, nil)
}

func (s *StreamStore) trimStreamHistory(ctx context.Context, streamID uuid.UUID, trimSeq, snapshotSeq uint64, beforeDelete func() error) ([]string, error) {
	if snapshotSeq == 0 || trimSeq == 0 {
		return nil, nil
	}
	if trimSeq > snapshotSeq {
		trimSeq = snapshotSeq
	}

	candidates, listing, err := s.collectTrimCandidates(ctx, streamID, trimSeq)
	if err != nil || len(candidates) == 0 {
		return nil, err
	}

	deletedKeys, deletedSet, localRemovedSet, trimErr := s.deleteTrimCandidates(ctx, streamID, candidates, listing, beforeDelete)
	s.applyTrimResults(streamID, deletedSet, localRemovedSet)
	return deletedKeys, trimErr
}

func (s *StreamStore) collectTrimCandidates(ctx context.Context, streamID uuid.UUID, trimSeq uint64) ([]StreamMeta, *remoteListing, error) {
	var writer *streamWriter
	for {
		writer = s.getStream(streamID)
		if writer == nil {
			if s.backend == nil {
				return nil, nil, nil
			}
			writer = s.getOrCreateStream(streamID)
		}
		writer.mu.Lock()
		if writer.evicted {
			writer.mu.Unlock()
			continue
		}
		break
	}

	if writer.listing == nil && s.backend != nil {
		if err := writer.loadSealedLocked(ctx, s); err != nil {
			writer.mu.Unlock()
			return nil, nil, err
		}
	}

	var maxUploadedTo uint64
	for _, meta := range writer.sealed {
		if meta.Key != "" && meta.ToSeq > maxUploadedTo {
			maxUploadedTo = meta.ToSeq
		}
	}

	var candidates []StreamMeta
	for _, meta := range writer.sealed {
		if meta.Key != "" && meta.ToSeq <= trimSeq && meta.ToSeq < maxUploadedTo {
			candidates = append(candidates, *meta)
		}
	}
	listing := writer.listing
	writer.mu.Unlock()

	sort.Slice(candidates, func(i, j int) bool {
		if candidates[i].FromSeq != candidates[j].FromSeq {
			return candidates[i].FromSeq < candidates[j].FromSeq
		}
		return candidates[i].ToSeq < candidates[j].ToSeq
	})
	return candidates, listing, nil
}

func (s *StreamStore) deleteTrimCandidates(
	ctx context.Context,
	streamID uuid.UUID,
	candidates []StreamMeta,
	listing *remoteListing,
	beforeDelete func() error,
) ([]string, map[string]struct{}, map[string]struct{}, error) {
	var deletedKeys []string
	deletedSet := make(map[string]struct{}, len(candidates))
	localRemovedSet := make(map[string]struct{}, len(candidates))

	for _, candidate := range candidates {
		if beforeDelete != nil {
			if err := beforeDelete(); err != nil {
				return deletedKeys, deletedSet, localRemovedSet, err
			}
		}
		// Remove the local cached file before deleting from object storage so a
		// restart or reload cannot rediscover and re-upload a deleted object.
		if candidate.Path != "" {
			if err := os.Remove(candidate.Path); err != nil && !os.IsNotExist(err) {
				scoped.Log(ctx).Error(err, "failed to remove local trimmed stream file", "stream", streamID, "path", candidate.Path)
				return deletedKeys, deletedSet, localRemovedSet, err
			}
			localRemovedSet[candidate.Key] = struct{}{}
		}
		if s.backend != nil {
			if err := s.backend.DeleteObject(ctx, "", candidate.Key); err != nil && !errors.Is(err, objectstore.ErrNotFound) {
				scoped.Log(ctx).Error(err, "failed to delete trimmed stream object", "stream", streamID, "key", candidate.Key)
				return deletedKeys, deletedSet, localRemovedSet, err
			}
		}
		if listing != nil {
			listing.remove(candidate.Key)
		}
		deletedSet[candidate.Key] = struct{}{}
		deletedKeys = append(deletedKeys, candidate.Key)
	}
	return deletedKeys, deletedSet, localRemovedSet, nil
}

func (s *StreamStore) applyTrimResults(streamID uuid.UUID, deletedSet, localRemovedSet map[string]struct{}) {
	if len(deletedSet) == 0 && len(localRemovedSet) == 0 {
		return
	}
	writer := s.getStream(streamID)
	if writer == nil {
		return
	}
	writer.mu.Lock()
	defer writer.mu.Unlock()

	remaining := make([]*StreamMeta, 0, len(writer.sealed))
	for _, meta := range writer.sealed {
		if _, deleted := deletedSet[meta.Key]; deleted {
			continue
		}
		if _, removedLocal := localRemovedSet[meta.Key]; removedLocal {
			meta.Path = ""
		}
		remaining = append(remaining, meta)
	}
	writer.sealed = remaining
}

// flushPending flushes pending in-memory records across all stream writers.
func (s *StreamStore) flushPending() error {
	var firstErr error
	for _, w := range s.allWriters() {
		w.mu.Lock()
		if err := w.flushPendingLocked(); err != nil && firstErr == nil {
			firstErr = err
		}
		w.mu.Unlock()
	}
	return firstErr
}
