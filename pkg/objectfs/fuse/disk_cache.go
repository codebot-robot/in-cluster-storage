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

package fuse

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	pb "github.com/gke-labs/in-cluster-storage/pkg/api/objectfs/v1alpha1"
	"github.com/gke-labs/in-cluster-storage/pkg/scoped"
	"golang.org/x/sync/singleflight"
	_ "modernc.org/sqlite"
)

const (
	defaultAsyncPutMaxItems    = 512
	defaultAsyncPutMaxBytes    = 32 * 1024 * 1024 // 32 MiB
	defaultAccessFlushInterval = 5 * time.Second
	defaultAccessMaxPending    = 4096
)

type asyncPutItem struct {
	ctx  context.Context
	data []byte
}

// DiskBlobCache implements a persistent on-disk blob cache backed by a local
// SQLite index. Blobs are content-addressed by their SHA256 hex string and verified
// on write. Clean data is served from disk and evicted via LRU size capping.
type DiskBlobCache struct {
	dir        string
	blobsDir   string
	tmpDir     string
	db         *sql.DB
	maxBytes   int64
	curBytes   int64
	sf         singleflight.Group
	mu         sync.Mutex
	closed     atomic.Bool
	wrapWriter func(io.WriteCloser) io.WriteCloser

	tempSequence  atomic.Uint64
	asyncMu       sync.Mutex
	asyncQueue    chan asyncPutItem
	asyncBytes    int64
	asyncMaxItems int
	asyncMaxBytes int64
	asyncClosed   bool
	asyncWorkers  sync.WaitGroup

	accessMu            sync.Mutex
	pendingAccess       map[string]int64
	accessStop          chan struct{}
	accessFlushSignal   chan struct{}
	accessFlushInterval time.Duration
	accessMaxPending    int
	accessClosed        bool
	accessWorkers       sync.WaitGroup
}

const spanDiskCacheOpen = "objectfs.fuse.disk_cache.open"

// NewDiskBlobCache initializes or opens an on-disk blob cache in dir.
func NewDiskBlobCache(ctx context.Context, dir string, maxBytes int64) (diskCache *DiskBlobCache, err error) {
	ctx, span := scoped.StartSpan(ctx, spanDiskCacheOpen)
	defer scoped.EndSpan(span, &err)

	if dir == "" {
		dir = "/var/cache/objectfs"
	}
	if maxBytes <= 0 {
		maxBytes = 10 * 1024 * 1024 * 1024 // 10 GiB default
	}

	blobsDir := filepath.Join(dir, "blobs")
	tmpDir := filepath.Join(dir, "tmp")

	if err := os.MkdirAll(blobsDir, 0755); err != nil {
		return nil, fmt.Errorf("failed to create blobs directory %s: %w", blobsDir, err)
	}
	if err := os.MkdirAll(tmpDir, 0755); err != nil {
		return nil, fmt.Errorf("failed to create tmp directory %s: %w", tmpDir, err)
	}

	// Clean up stale tmp files left from previous crashes or interrupted fetches
	tmpEntries, err := os.ReadDir(tmpDir)
	if err == nil {
		for _, e := range tmpEntries {
			if remErr := os.Remove(filepath.Join(tmpDir, e.Name())); remErr != nil {
				scoped.Log(ctx).V(4).Info("DiskBlobCache: error removing stale tmp entry", "entry", e.Name(), "err", remErr)
			}
		}
	} else if !os.IsNotExist(err) {
		scoped.Log(ctx).V(4).Info("DiskBlobCache: error reading tmp dir", "dir", tmpDir, "err", err)
	}

	dbPath := filepath.Join(dir, "index.db")
	db, err := sql.Open("sqlite", dbPath+"?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)&_pragma=synchronous(NORMAL)")
	if err != nil {
		return nil, fmt.Errorf("failed to open sqlite index at %s: %w", dbPath, err)
	}
	db.SetMaxOpenConns(1)

	schema := `
	CREATE TABLE IF NOT EXISTS blobs (
		sha256 TEXT PRIMARY KEY,
		size INTEGER NOT NULL,
		is_cached INTEGER NOT NULL DEFAULT 0,
		last_access INTEGER NOT NULL
	);
	CREATE INDEX IF NOT EXISTS idx_blobs_cached_lru ON blobs (is_cached, last_access);
	`
	if _, err := db.Exec(schema); err != nil {
		if closeErr := db.Close(); closeErr != nil {
			scoped.Log(ctx).V(4).Info("DiskBlobCache: error closing db after schema init failure", "err", closeErr)
		}
		return nil, fmt.Errorf("failed to initialize sqlite index schema: %w", err)
	}

	cache := &DiskBlobCache{
		dir:      dir,
		blobsDir: blobsDir,
		tmpDir:   tmpDir,
		db:       db,
		maxBytes: maxBytes,

		asyncMaxItems:       defaultAsyncPutMaxItems,
		asyncMaxBytes:       defaultAsyncPutMaxBytes,
		accessFlushInterval: defaultAccessFlushInterval,
		accessMaxPending:    defaultAccessMaxPending,
	}

	if err := cache.reconcileDiskState(ctx); err != nil {
		scoped.Log(ctx).Info("DiskBlobCache: error reconciling disk state", "err", err)
	}

	return cache, nil
}

// reconcileDiskState reconciles files present in blobsDir with the SQLite index.
func (c *DiskBlobCache) reconcileDiskState(ctx context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	entries, err := os.ReadDir(c.blobsDir)
	if err != nil {
		return err
	}

	now := time.Now().UnixNano()
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		if len(name) != 64 {
			continue
		}
		info, err := entry.Info()
		if err != nil {
			continue
		}
		size := info.Size()
		_, err = c.db.Exec(`
			INSERT INTO blobs (sha256, size, is_cached, last_access)
			VALUES (?, ?, 1, ?)
			ON CONFLICT(sha256) DO UPDATE SET
				is_cached = 1,
				size = excluded.size
		`, name, size, now)
		if err != nil {
			scoped.Log(ctx).Info("DiskBlobCache: failed indexing disk entry", "entry", name, "err", err)
		}
	}

	var totalBytes int64
	row := c.db.QueryRow("SELECT COALESCE(SUM(size), 0) FROM blobs WHERE is_cached = 1")
	if err := row.Scan(&totalBytes); err != nil {
		return err
	}
	c.curBytes = totalBytes

	c.evictIfNeededLocked(ctx)
	return nil
}

// HasBlob returns true if the blob file exists on disk and is recorded in cache.
func (c *DiskBlobCache) HasBlob(digest [32]byte) bool {
	if digest == [32]byte{} {
		return false
	}
	p := filepath.Join(c.blobsDir, hex.EncodeToString(digest[:]))
	info, err := os.Stat(p)
	return err == nil && !info.IsDir()
}

// ReadBlob reads a blob directly from disk and updates its access time.
func (c *DiskBlobCache) ReadBlob(ctx context.Context, digest [32]byte) ([]byte, error) {
	if digest == [32]byte{} {
		return nil, fmt.Errorf("sha256 is required")
	}
	sha := hex.EncodeToString(digest[:])
	p := filepath.Join(c.blobsDir, sha)
	data, err := os.ReadFile(p)
	if err != nil {
		return nil, err
	}

	c.recordAccess(sha, time.Now().UnixNano())

	return data, nil
}

func (c *DiskBlobCache) recordAccess(sha string, accessTime int64) {
	if c.closed.Load() {
		return
	}
	c.accessMu.Lock()
	defer c.accessMu.Unlock()

	if c.accessClosed || c.accessMaxPending <= 0 {
		return
	}
	if c.accessStop == nil {
		c.accessStop = make(chan struct{})
		c.accessFlushSignal = make(chan struct{}, 1)
		c.accessWorkers.Add(1)
		go c.runAccessFlushWorker(c.accessStop, c.accessFlushSignal, c.accessFlushInterval)
	}
	if c.pendingAccess == nil {
		c.pendingAccess = make(map[string]int64)
	}
	if existing, ok := c.pendingAccess[sha]; (ok && accessTime > existing) || (!ok && len(c.pendingAccess) < c.accessMaxPending) {
		c.pendingAccess[sha] = accessTime
	}
	if len(c.pendingAccess) >= c.accessMaxPending {
		select {
		case c.accessFlushSignal <- struct{}{}:
		default:
		}
	}
}

func (c *DiskBlobCache) runAccessFlushWorker(stop, signal <-chan struct{}, interval time.Duration) {
	defer c.accessWorkers.Done()
	if interval <= 0 {
		interval = defaultAccessFlushInterval
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	ctx := context.Background()
	for {
		select {
		case <-ticker.C:
			c.flushPendingAccess(ctx)
		case <-signal:
			c.flushPendingAccess(ctx)
		case <-stop:
			c.flushPendingAccess(ctx)
			return
		}
	}
}

func (c *DiskBlobCache) flushPendingAccess(ctx context.Context) {
	c.accessMu.Lock()
	empty := len(c.pendingAccess) == 0
	c.accessMu.Unlock()
	if empty {
		return
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	c.flushPendingAccessLocked(ctx)
}

func (c *DiskBlobCache) flushPendingAccessLocked(ctx context.Context) {
	if c.db == nil {
		return
	}
	c.accessMu.Lock()
	batch := c.pendingAccess
	c.pendingAccess = nil
	c.accessMu.Unlock()
	if len(batch) == 0 {
		return
	}
	if err := c.commitAccessBatchLocked(batch); err != nil {
		scoped.Log(ctx).V(4).Info("DiskBlobCache: failed flushing last_access batch", "count", len(batch), "err", err)
	}
}

func (c *DiskBlobCache) commitAccessBatchLocked(batch map[string]int64) (err error) {
	tx, err := c.db.Begin()
	if err != nil {
		return err
	}
	defer func() {
		if rollbackErr := tx.Rollback(); rollbackErr != nil && !errors.Is(rollbackErr, sql.ErrTxDone) {
			err = errors.Join(err, rollbackErr)
		}
	}()

	statement, err := tx.Prepare("UPDATE blobs SET last_access = ? WHERE sha256 = ? AND last_access < ?")
	if err != nil {
		return err
	}
	defer func() {
		if closeErr := statement.Close(); closeErr != nil {
			err = errors.Join(err, closeErr)
		}
	}()

	for sha, accessTime := range batch {
		if _, execErr := statement.Exec(accessTime, sha, accessTime); execErr != nil {
			return execErr
		}
	}
	return tx.Commit()
}

// PutBlob stores data directly into the blob cache under its sha256 digest,
// verifying the content hash before renaming into place.
func (c *DiskBlobCache) PutBlob(ctx context.Context, digest [32]byte, data []byte) error {
	if digest == [32]byte{} {
		return fmt.Errorf("sha256 is required")
	}
	if c.closed.Load() {
		return fmt.Errorf("cache is closed")
	}

	// Verify hash
	sum := sha256.Sum256(data)
	if sum != digest {
		return fmt.Errorf("sha256 mismatch: got %x, want %x", sum, digest)
	}

	return c.putBlob(ctx, digest, data)
}

// PutBlobAsync enqueues a copy of data for best-effort background caching.
// It never blocks on disk or SQLite I/O and returns false if the cache is
// closed, data is empty, or the pending item/byte cap would be exceeded.
func (c *DiskBlobCache) PutBlobAsync(ctx context.Context, data []byte) bool {
	if len(data) == 0 || c.closed.Load() {
		return false
	}
	itemBytes := int64(len(data))
	itemContext := context.Background()
	if ctx != nil {
		itemContext = context.WithoutCancel(ctx)
	}

	c.asyncMu.Lock()
	defer c.asyncMu.Unlock()

	if c.asyncClosed || c.asyncMaxItems <= 0 || c.asyncMaxBytes <= 0 || c.asyncBytes+itemBytes > c.asyncMaxBytes {
		return false
	}
	if c.asyncQueue == nil {
		c.asyncQueue = make(chan asyncPutItem, c.asyncMaxItems)
		c.asyncWorkers.Add(1)
		go c.runAsyncPutWorker(c.asyncQueue)
	}
	if len(c.asyncQueue) >= cap(c.asyncQueue) {
		return false
	}

	copied := slices.Clone(data)
	c.asyncBytes += itemBytes
	c.asyncQueue <- asyncPutItem{ctx: itemContext, data: copied}
	return true
}

func (c *DiskBlobCache) runAsyncPutWorker(queue <-chan asyncPutItem) {
	defer c.asyncWorkers.Done()
	for item := range queue {
		c.asyncMu.Lock()
		c.asyncBytes -= int64(len(item.data))
		c.asyncMu.Unlock()

		digest := sha256.Sum256(item.data)
		if c.HasBlob(digest) {
			continue
		}
		if err := c.putBlob(item.ctx, digest, item.data); err != nil {
			scoped.Log(item.ctx).V(4).Info("DiskBlobCache: async PutBlob failed", "err", err)
		}
	}
}

func (c *DiskBlobCache) putBlob(ctx context.Context, digest [32]byte, data []byte) error {
	sha := hex.EncodeToString(digest[:])
	tmpPath := filepath.Join(c.tmpDir, fmt.Sprintf("%s-%d-%d.tmp", sha, time.Now().UnixNano(), c.tempSequence.Add(1)))
	if err := os.WriteFile(tmpPath, data, 0644); err != nil {
		return fmt.Errorf("failed writing tmp blob %s: %w", tmpPath, err)
	}

	if err := c.commitBlob(ctx, tmpPath, sha, int64(len(data))); err != nil {
		if remErr := os.Remove(tmpPath); remErr != nil && !os.IsNotExist(remErr) {
			scoped.Log(ctx).V(4).Info("DiskBlobCache: failed removing tmp file", "path", tmpPath, "err", remErr)
		}
		return err
	}
	return nil
}

func (c *DiskBlobCache) commitBlob(ctx context.Context, tempPath, sha string, size int64) error {
	finalPath := filepath.Join(c.blobsDir, sha)
	c.mu.Lock()
	defer c.mu.Unlock()

	if err := os.Rename(tempPath, finalPath); err != nil {
		return fmt.Errorf("failed renaming tmp blob to %s: %w", finalPath, err)
	}

	var wasCached int
	var previousSize int64
	queryErr := c.db.QueryRow("SELECT is_cached, size FROM blobs WHERE sha256 = ?", sha).Scan(&wasCached, &previousSize)
	if queryErr != nil && !errors.Is(queryErr, sql.ErrNoRows) {
		scoped.Log(ctx).Info("DiskBlobCache: failed querying blob state in SQLite", "sha", sha, "err", queryErr)
	}

	now := time.Now().UnixNano()
	if _, err := c.db.Exec(`
		INSERT INTO blobs (sha256, size, is_cached, last_access)
		VALUES (?, ?, 1, ?)
		ON CONFLICT(sha256) DO UPDATE SET
			is_cached = 1,
			size = excluded.size,
			last_access = excluded.last_access
	`, sha, size, now); err != nil {
		scoped.Log(ctx).Info("DiskBlobCache: failed recording blob in SQLite", "sha", sha, "err", err)
		return nil
	}

	switch {
	case queryErr == nil && wasCached == 1:
		c.curBytes += size - previousSize
	case queryErr == nil || errors.Is(queryErr, sql.ErrNoRows):
		c.curBytes += size
	}
	c.evictIfNeededLocked(ctx)
	return nil
}

// FetchBlob fetches a blob from the controller via GetBlob RPC, writes it to a
// temp file, verifies its sha256, renames it into place, and records it in SQLite.
// Concurrent calls for the same sha256 are coalesced via singleflight.
// volumeID and packTimeUnixNano are lookup hints for the controller and are
// not part of the local cache key.
func (c *DiskBlobCache) FetchBlob(ctx context.Context, client pb.ObjectFSControllerClient, volumeID string, digest [32]byte, packTimeUnixNano int64) ([]byte, error) {
	if digest == [32]byte{} {
		return nil, fmt.Errorf("sha256 is required")
	}

	if c.HasBlob(digest) {
		return c.ReadBlob(ctx, digest)
	}

	sha := hex.EncodeToString(digest[:])
	res, err, _ := c.sf.Do(sha, func() (any, error) {
		// Double check if another call completed it
		if c.HasBlob(digest) {
			return c.ReadBlob(ctx, digest)
		}

		if client == nil {
			return nil, fmt.Errorf("controller client not configured")
		}

		stream, err := client.GetBlob(ctx, &pb.GetBlobRequest{
			VolumeId:         volumeID,
			Sha256:           digest[:],
			PackTimeUnixNano: packTimeUnixNano,
		})
		if err != nil {
			return nil, fmt.Errorf("GetBlob RPC failed for sha %s: %w", sha, err)
		}

		tmpPath := filepath.Join(c.tmpDir, fmt.Sprintf("%s-%d.tmp", sha, time.Now().UnixNano()))
		tmpFile, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0644)
		if err != nil {
			return nil, fmt.Errorf("failed creating tmp file %s: %w", tmpPath, err)
		}

		success := false
		defer func() {
			if !success {
				if remErr := os.Remove(tmpPath); remErr != nil && !os.IsNotExist(remErr) {
					scoped.Log(ctx).V(4).Info("DiskBlobCache: error removing tmp file", "path", tmpPath, "err", remErr)
				}
			}
		}()

		var writerCloser io.WriteCloser = tmpFile
		if c.wrapWriter != nil {
			writerCloser = c.wrapWriter(tmpFile)
		}

		hasher := sha256.New()
		writer := io.MultiWriter(writerCloser, hasher)

		var totalBytes int64
		for {
			chunkResp, rErr := stream.Recv()
			if rErr == io.EOF {
				break
			}
			if rErr != nil {
				closeErr := writerCloser.Close()
				return nil, errors.Join(fmt.Errorf("failed receiving blob %s stream: %w", sha, rErr), closeErr)
			}
			data := chunkResp.GetData()
			if len(data) > 0 {
				n, wErr := writer.Write(data)
				if wErr != nil {
					closeErr := writerCloser.Close()
					return nil, errors.Join(fmt.Errorf("failed writing blob %s to tmp: %w", sha, wErr), closeErr)
				}
				totalBytes += int64(n)
			}
		}

		if err := writerCloser.Close(); err != nil {
			return nil, fmt.Errorf("failed closing tmp file %s: %w", tmpPath, err)
		}

		actualSum := hasher.Sum(nil)
		if !bytes.Equal(actualSum, digest[:]) {
			return nil, fmt.Errorf("sha256 mismatch for blob %s: computed %x", sha, actualSum)
		}

		if err := c.commitBlob(ctx, tmpPath, sha, totalBytes); err != nil {
			return nil, err
		}

		success = true
		return c.ReadBlob(ctx, digest)
	})

	if err != nil {
		return nil, err
	}
	return res.([]byte), nil
}

// EnsureBlob ensures the blob is present on disk, fetching it via client if missing.
func (c *DiskBlobCache) EnsureBlob(ctx context.Context, client pb.ObjectFSControllerClient, volumeID string, digest [32]byte, packTimeUnixNano int64) error {
	if digest == [32]byte{} {
		return nil
	}
	if c.HasBlob(digest) {
		return nil
	}
	_, err := c.FetchBlob(ctx, client, volumeID, digest, packTimeUnixNano)
	return err
}

// RecordKnownBlobs inserts known sha256 digests into the SQLite index without fetching them.
func (c *DiskBlobCache) RecordKnownBlobs(ctx context.Context, digests [][32]byte) {
	if len(digests) == 0 || c.closed.Load() {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()

	now := time.Now().UnixNano()
	for _, digest := range digests {
		if digest == [32]byte{} {
			continue
		}
		sha := hex.EncodeToString(digest[:])
		if _, err := c.db.Exec(`
			INSERT OR IGNORE INTO blobs (sha256, size, is_cached, last_access)
			VALUES (?, 0, 0, ?)
		`, sha, now); err != nil {
			scoped.Log(ctx).V(4).Info("DiskBlobCache: error inserting known blob", "sha", sha, "err", err)
		}
	}
}

// evictIfNeededLocked evicts least recently accessed cached blobs when curBytes exceeds maxBytes.
func (c *DiskBlobCache) evictIfNeededLocked(ctx context.Context) {
	if c.curBytes <= c.maxBytes {
		return
	}

	c.flushPendingAccessLocked(ctx)

	target := c.maxBytes * 9 / 10 // target 90% of max capacity
	for c.curBytes > target {
		rows, err := c.db.Query(`
			SELECT sha256, size
			FROM blobs
			WHERE is_cached = 1
			ORDER BY last_access ASC
			LIMIT 50
		`)
		if err != nil {
			scoped.Log(ctx).Info("DiskBlobCache: eviction query failed", "err", err)
			break
		}

		type toEvict struct {
			sha  string
			size int64
		}
		var batch []toEvict
		for rows.Next() {
			var e toEvict
			if err := rows.Scan(&e.sha, &e.size); err != nil {
				scoped.Log(ctx).V(4).Info("DiskBlobCache: eviction scan error", "err", err)
				continue
			}
			batch = append(batch, e)
		}
		if err := rows.Close(); err != nil {
			scoped.Log(ctx).V(4).Info("DiskBlobCache: error closing eviction rows", "err", err)
		}
		if err := rows.Err(); err != nil {
			scoped.Log(ctx).V(4).Info("DiskBlobCache: eviction rows error", "err", err)
		}

		if len(batch) == 0 {
			break
		}

		for _, item := range batch {
			p := filepath.Join(c.blobsDir, item.sha)
			if err := os.Remove(p); err != nil && !os.IsNotExist(err) {
				scoped.Log(ctx).V(4).Info("DiskBlobCache: failed removing evicted file", "path", p, "err", err)
			}
			if _, err := c.db.Exec("UPDATE blobs SET is_cached = 0 WHERE sha256 = ?", item.sha); err != nil {
				scoped.Log(ctx).V(4).Info("DiskBlobCache: failed updating evicted entry", "sha", item.sha, "err", err)
			}
			c.curBytes -= item.size
			if c.curBytes <= target {
				break
			}
		}
	}
}

// CurrentBytes returns the current byte count of cached blobs on disk.
func (c *DiskBlobCache) CurrentBytes() int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.curBytes
}

// MaxBytes returns the maximum byte limit of the cache.
func (c *DiskBlobCache) MaxBytes() int64 {
	return c.maxBytes
}

// Close drains pending async cache writes and access updates, then closes the underlying SQLite database.
func (c *DiskBlobCache) Close() error {
	if c.closed.Swap(true) {
		return nil
	}
	c.asyncMu.Lock()
	c.asyncClosed = true
	if c.asyncQueue != nil {
		close(c.asyncQueue)
	}
	c.asyncMu.Unlock()
	c.asyncWorkers.Wait()

	c.accessMu.Lock()
	c.accessClosed = true
	accessStop := c.accessStop
	c.accessMu.Unlock()
	if accessStop != nil {
		close(accessStop)
	}
	c.accessWorkers.Wait()

	c.mu.Lock()
	defer c.mu.Unlock()
	if c.db != nil {
		return c.db.Close()
	}
	return nil
}
