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
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"iter"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gke-labs/in-cluster-storage/pkg/errutil"
	"github.com/gke-labs/in-cluster-storage/pkg/scoped"
	"github.com/gke-labs/in-cluster-storage/pkg/tempfile"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"golang.org/x/sync/errgroup"
	"golang.org/x/sync/singleflight"
)

const (
	// defaultPackTableReadSize covers a v2 pack header and a default-size slot
	// table in a single ranged read (32 + 1024*48 = 49,184 bytes).
	defaultPackTableReadSize int64 = PackV2HeaderSize + int64(DefaultPackSlots)*PackV2SlotSize

	// refreshIndexConcurrency bounds how many pack tables RefreshIndexes reads
	// in parallel. 16 matches Volume.ReadFile's backend fan-out, keeps peak
	// in-flight table buffers under 1 MiB (16 * 48 KiB), and stays well within
	// object-store connection and rate limits.
	refreshIndexConcurrency = 16

	spanRefreshIndexes = "blob.RefreshIndexes"

	attributeRefreshObjectsListed       = "blob.refresh.objects_listed"
	attributeRefreshPacksListed         = "blob.refresh.packs_listed"
	attributeRefreshPackTablesFromCache = "blob.refresh.pack_tables_from_cache"
	attributeRefreshPackTablesFromStore = "blob.refresh.pack_tables_from_store"
	attributeRefreshPacksIndexed        = "blob.refresh.packs_indexed"
	attributeRefreshBlobsIndexed        = "blob.refresh.blobs_indexed"

	eventBlobLookup        = "blob.lookup"
	attributeLookupOutcome = "blob.lookup.outcome"

	lookupOutcomeRange      = "range"
	lookupOutcomeRelist     = "relist"
	lookupOutcomeNoHint     = "no_hint"
	lookupOutcomeHintMissed = "hint_missed"
)

// ErrNotFound is returned when a requested blob does not exist in the store.
var ErrNotFound = errors.New("blob not found")

// ErrObjectNotFound is returned by an ObjectStorageBackend when a requested
// object key does not exist. It is distinct from ErrNotFound so that a missing
// backing object for an indexed pack or blob is never mistaken for an absent blob.
var ErrObjectNotFound = errors.New("object not found")

// ObjectVersion identifies the content and change tag of an object
// reported by PutObject and GetObject.
type ObjectVersion struct {
	// SHA256 is the lowercase hex-encoded SHA-256 digest of the object
	// bytes written by PutObject or read by a whole-object GetObject
	// (offset == 0 and length == 0). Empty for ranged GetObject reads.
	SHA256 string
	// ChangeTag is an opaque store-provided tag (S3 ETag, GCS generation,
	// or backend equivalent) matching ObjectEntry.ChangeTag, used only to
	// detect whether an object has changed since a previous read or listing.
	// Empty means unknown.
	ChangeTag string
}

// ObjectEntry represents an object entry returned by ListObjects.
type ObjectEntry struct {
	Key          string
	Size         int64
	LastModified time.Time
	// ChangeTag is an opaque store-provided tag (S3 ETag, GCS generation,
	// or backend equivalent) used only to detect whether the object has
	// changed since it was last read. Empty means unknown.
	ChangeTag string
}

// ObjectStorageBackend is the interface required for blob persistence.
type ObjectStorageBackend interface {
	PutObject(ctx context.Context, volumeID, key string, stream ByteStream) (ObjectVersion, error)
	GetObject(ctx context.Context, volumeID, key string, offset, length int64, w io.Writer) (ObjectVersion, error)
	DeleteObject(ctx context.Context, volumeID, key string) error
	GetRedirectURL(ctx context.Context, volumeID, key string) (string, error)
	ListObjects(ctx context.Context, volumeID, prefix string) iter.Seq2[ObjectEntry, error]
}

// BlobLocation describes where a blob can be fetched from.
type BlobLocation struct {
	IsStandalone bool
	PackKey      string
	PackVersion  uint8
	Entry        BlobEntry
}

// Clock supplies the current time.
type Clock interface {
	Now() time.Time
}

type systemClock struct{}

func (systemClock) Now() time.Time {
	return time.Now()
}

// indexedPack stores the decoded version and entry table for an indexed packfile.
type indexedPack struct {
	version uint8
	open    bool
	entries []BlobEntry
}

// Store manages reading and writing blobs and packfiles.
type Store struct {
	backend        ObjectStorageBackend
	largeThreshold int64

	// clock supplies time for pack read and upload timestamps; set once before use.
	clock Clock

	mu                 sync.RWMutex
	packIndexes        map[string]indexedPack      // packKey -> version and entries
	shaToLocation      map[[32]byte]BlobLocation   // sha256 -> location
	localPacks         map[string]*IncrementalPack // packKey -> local open or sealed pack
	volumePacks        map[string][]packRange      // volumeID -> sorted by first, last, key
	tableCache         *packTableCache
	keyResolver        PackKeyResolver
	packCipherMetadata map[string]packCipherMetadata // packKey -> cached encryption header and size

	compactMu         sync.Mutex
	compactingVolumes map[string]chan struct{}

	refreshGroup singleflight.Group
}

// NewStore creates a new Blob Store with the given backend and threshold.
func NewStore(backend ObjectStorageBackend, largeThreshold int64) *Store {
	if largeThreshold <= 0 {
		largeThreshold = DefaultLargeBlobThreshold
	}
	return &Store{
		backend:            backend,
		largeThreshold:     largeThreshold,
		clock:              systemClock{},
		packIndexes:        make(map[string]indexedPack),
		shaToLocation:      make(map[[32]byte]BlobLocation),
		localPacks:         make(map[string]*IncrementalPack),
		volumePacks:        make(map[string][]packRange),
		packCipherMetadata: make(map[string]packCipherMetadata),
	}
}

// SetPackTableCacheDirectory configures a local directory for caching pack
// tables across restarts. An empty directory disables the disk cache.
func (s *Store) SetPackTableCacheDirectory(directory string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if directory == "" {
		s.tableCache = nil
		return
	}
	s.tableCache = &packTableCache{directory: directory}
}

func (s *Store) indexPackLocked(packKey string, packVersion uint8, entries []BlobEntry) {
	s.packIndexes[packKey] = indexedPack{version: packVersion, entries: entries}
	for _, entry := range entries {
		s.shaToLocation[entry.SHA256] = BlobLocation{
			IsStandalone: false,
			PackKey:      packKey,
			PackVersion:  packVersion,
			Entry:        entry,
		}
	}
}

// SetClock sets the clock used for pack read and upload timestamps.
func (s *Store) SetClock(clock Clock) {
	if clock != nil {
		s.clock = clock
	}
}

// Now returns the current time from the store's clock.
func (s *Store) Now() time.Time {
	return s.now()
}

func (s *Store) now() time.Time {
	if s.clock != nil {
		return s.clock.Now()
	}
	return time.Now()
}

func (s *Store) blobKey(digest [32]byte) string {
	return path.Join("blobs", hex.EncodeToString(digest[:]))
}

func parseSHA256Hex(sha256Hex string) ([32]byte, error) {
	var digest [32]byte
	if len(sha256Hex) != sha256.Size*2 {
		return digest, fmt.Errorf("invalid sha256 %q: expected %d hex characters, got %d", sha256Hex, sha256.Size*2, len(sha256Hex))
	}
	var encoded [sha256.Size * 2]byte
	copy(encoded[:], sha256Hex)
	if _, err := hex.Decode(digest[:], encoded[:]); err != nil {
		return digest, fmt.Errorf("invalid sha256 %q: %w", sha256Hex, err)
	}
	return digest, nil
}

// PackFileName returns the basename of a sealed packfile covering the inclusive
// Unix-nanosecond range [first, last] with the given content hash.
func PackFileName(first, last time.Time, hash string) string {
	return fmt.Sprintf("%019d-%019d-%s.pack", first.UnixNano(), last.UnixNano(), hash)
}

// PackKey returns the object storage key for a volume packfile covering the
// inclusive Unix-nanosecond range [first, last] with the given content hash.
func PackKey(volumeID string, first, last time.Time, hash string) string {
	return path.Join("packs", volumeID, PackFileName(first, last, hash))
}

// ParsePackFileName parses a sealed pack basename "<first>-<last>-<hash>.pack".
// It validates non-negative Unix-nanosecond timestamps with first <= last and a
// non-empty hash segment.
func ParsePackFileName(fileName string) (first, last int64, hash string, ok bool) {
	if strings.Contains(fileName, "/") {
		return 0, 0, "", false
	}
	stem, hasSuffix := strings.CutSuffix(fileName, ".pack")
	if !hasSuffix {
		return 0, 0, "", false
	}
	parts := strings.SplitN(stem, "-", 3)
	if len(parts) != 3 || parts[2] == "" {
		return 0, 0, "", false
	}
	firstValue, firstErr := strconv.ParseInt(parts[0], 10, 64)
	lastValue, lastErr := strconv.ParseInt(parts[1], 10, 64)
	if firstErr != nil || lastErr != nil || firstValue < 0 || lastValue < firstValue {
		return 0, 0, "", false
	}
	return firstValue, lastValue, parts[2], true
}

// RegisterLocalPack indexes a sealed local packfile and retains localPack for
// immediate local reads without uploading it to object storage.
// If localPack is non-nil, its last-read timestamp is initialized and it is
// retained in localPacks until UnregisterLocalPack is called.
func (s *Store) RegisterLocalPack(packKey string, entries []BlobEntry, localPack *IncrementalPack) {
	s.mu.Lock()
	s.indexPackLocked(packKey, VersionV2, entries)
	s.recordPackRangeLocked(packKey)
	if localPack != nil {
		localPack.RecordRead(s.now())
		s.localPacks[packKey] = localPack
	}
	s.mu.Unlock()
}

// RegisterOpenLocalPack registers a live open local IncrementalPack under
// packKey so blobs appended to it can be served immediately via GetBlob and
// GetBlobByPackTime before the pack is sealed. Any entries already present in
// localPack are indexed immediately; subsequent appends are indexed via
// RegisterOpenPackEntry.
func (s *Store) RegisterOpenLocalPack(packKey string, localPack *IncrementalPack) {
	if packKey == "" || localPack == nil {
		return
	}
	entries := localPack.Entries()
	s.mu.Lock()
	defer s.mu.Unlock()
	localPack.RecordRead(s.now())
	s.localPacks[packKey] = localPack
	s.packIndexes[packKey] = indexedPack{version: VersionV2, open: true, entries: entries}
	for _, entry := range entries {
		s.shaToLocation[entry.SHA256] = BlobLocation{
			IsStandalone: false,
			PackKey:      packKey,
			PackVersion:  VersionV2,
			Entry:        entry,
		}
	}
}

// RegisterOpenPackEntry indexes a newly appended entry on a previously
// registered open local pack so reads resolve directly to localPack.
func (s *Store) RegisterOpenPackEntry(packKey string, entry BlobEntry) {
	if packKey == "" {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	indexed, ok := s.packIndexes[packKey]
	if !ok || !indexed.open {
		return
	}
	if _, hasLocal := s.localPacks[packKey]; !hasLocal {
		return
	}
	existing, hasExisting := s.shaToLocation[entry.SHA256]
	if !hasExisting || existing.IsStandalone || existing.PackKey != packKey || existing.Entry != entry {
		indexed.entries = append(indexed.entries, entry)
		s.packIndexes[packKey] = indexed
	}
	s.shaToLocation[entry.SHA256] = BlobLocation{
		IsStandalone: false,
		PackKey:      packKey,
		PackVersion:  VersionV2,
		Entry:        entry,
	}
}

// PromoteOpenLocalPack atomically re-keys a live open local pack from
// openPackKey to its final deterministic sealedPackKey. It removes openPackKey
// from localPacks, packIndexes, and volumePacks, indexes entries under
// sealedPackKey (recording its [first, last] range in volumePacks), retains
// localPack under sealedPackKey if non-nil, and restores or removes any
// shaToLocation entries from openPackKey that are absent from entries.
func (s *Store) PromoteOpenLocalPack(openPackKey, sealedPackKey string, entries []BlobEntry, localPack *IncrementalPack) {
	if sealedPackKey == "" {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	var removed indexedPack
	var hadOpen bool
	if openPackKey != "" && openPackKey != sealedPackKey {
		removed, hadOpen = s.packIndexes[openPackKey]
		delete(s.localPacks, openPackKey)
		delete(s.packIndexes, openPackKey)
		s.removePackRangeLocked(openPackKey)
	}

	s.indexPackLocked(sealedPackKey, VersionV2, entries)
	s.recordPackRangeLocked(sealedPackKey)
	if localPack != nil {
		localPack.RecordRead(s.now())
		s.localPacks[sealedPackKey] = localPack
	}

	if hadOpen {
		s.restoreOrphanedLocationsLocked(openPackKey, removed.entries)
	}
}

// HasLocalPack reports whether key is currently retained as a local pack.
func (s *Store) HasLocalPack(key string) bool {
	s.mu.RLock()
	_, ok := s.localPacks[key]
	s.mu.RUnlock()
	return ok
}

// UnregisterLocalPack removes local pack retention for the given key.
func (s *Store) UnregisterLocalPack(key string) {
	s.mu.Lock()
	delete(s.localPacks, key)
	s.mu.Unlock()
}

// RemoveLocalOnlyPack completely removes a pack that was never uploaded to
// object storage from localPacks, packIndexes, volumePacks, and shaToLocation,
// restoring any orphaned SHA-256 entry that still exists in a surviving pack.
func (s *Store) RemoveLocalOnlyPack(packKey string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	removed, existed := s.packIndexes[packKey]
	delete(s.localPacks, packKey)
	delete(s.packIndexes, packKey)
	delete(s.packCipherMetadata, packKey)
	s.removePackRangeLocked(packKey)

	if !existed {
		return
	}
	s.restoreOrphanedLocationsLocked(packKey, removed.entries)
}

func (s *Store) restoreOrphanedLocationsLocked(removedPackKey string, removedEntries []BlobEntry) {
	orphaned := make(map[[32]byte]struct{})
	for _, entry := range removedEntries {
		if location, ok := s.shaToLocation[entry.SHA256]; ok && !location.IsStandalone && location.PackKey == removedPackKey {
			delete(s.shaToLocation, entry.SHA256)
			orphaned[entry.SHA256] = struct{}{}
		}
	}
	if len(orphaned) == 0 {
		return
	}

	for otherPackKey, otherPack := range s.packIndexes {
		for _, entry := range otherPack.entries {
			if _, needsRestore := orphaned[entry.SHA256]; needsRestore {
				s.shaToLocation[entry.SHA256] = BlobLocation{
					IsStandalone: false,
					PackKey:      otherPackKey,
					PackVersion:  otherPack.version,
					Entry:        entry,
				}
				delete(orphaned, entry.SHA256)
				if len(orphaned) == 0 {
					return
				}
			}
		}
	}
}

// UploadPackFile uploads an already-constructed packfile stream to object storage at packKey
// without modifying in-memory pack indexes or local pack retention.
// If packKey is already retained in localPacks, its last-read timestamp is updated to the upload time.
func (s *Store) UploadPackFile(ctx context.Context, packKey string, stream ByteStream) error {
	if _, err := s.putPackObject(ctx, packKey, stream); err != nil {
		return fmt.Errorf("failed to write packfile %s to backend: %w", packKey, err)
	}
	s.mu.RLock()
	localPack := s.localPacks[packKey]
	s.mu.RUnlock()
	if localPack != nil {
		localPack.RecordRead(s.now())
	}
	return nil
}

// PutPackFile uploads an already-constructed packfile stream to object storage at packKey and indexes its entries.
// If localPack is non-nil, it is retained for local reads to avoid round-tripping through object storage.
func (s *Store) PutPackFile(ctx context.Context, packKey string, stream ByteStream, entries []BlobEntry, localPack *IncrementalPack) error {
	if err := s.UploadPackFile(ctx, packKey, stream); err != nil {
		return err
	}
	s.RegisterLocalPack(packKey, entries, localPack)
	return nil
}

// PutBlobs writes a batch of blobs: large blobs are written standalone loose blobs and smaller blobs are grouped into a packfile.
func (s *Store) PutBlobs(ctx context.Context, volumeID string, packTime time.Time, blobs map[[32]byte]ByteStream) error {
	if len(blobs) == 0 {
		return nil
	}
	if volumeID == "" {
		return errors.New("volumeID is required")
	}
	if packTime.UnixNano() < 0 {
		return fmt.Errorf("pack time %v must not precede the Unix epoch", packTime)
	}

	encryptVolume, err := s.isVolumeEncryptionActive(ctx, volumeID)
	if err != nil {
		return fmt.Errorf("check volume encryption for %s: %w", volumeID, err)
	}

	var smallInputs []*EncodedBlob
	for _, stream := range blobs {
		prep, err := EncodeBlob(ctx, stream, true)
		if err != nil {
			return fmt.Errorf("failed to encode blob: %w", err)
		}

		if !encryptVolume && stream.Length() > s.largeThreshold {
			looseStream, err := EncodeLooseBlob(prep)
			if err != nil {
				errutil.CloseAndLog(prep, "encoded blob")
				return fmt.Errorf("failed to encode loose blob %x: %w", prep.SHA256, err)
			}

			key := s.blobKey(prep.SHA256)
			if _, err := s.backend.PutObject(ctx, "", key, looseStream); err != nil {
				errutil.CloseAndLog(looseStream, "loose blob stream")
				return fmt.Errorf("failed to write standalone loose blob %s: %w", key, err)
			}
			if err := looseStream.Close(); err != nil {
				return fmt.Errorf("failed to close loose blob stream %s: %w", key, err)
			}

			s.mu.Lock()
			s.shaToLocation[prep.SHA256] = BlobLocation{
				IsStandalone: true,
			}
			s.mu.Unlock()
		} else {
			smallInputs = append(smallInputs, prep)
		}
	}

	if len(smallInputs) == 0 {
		return nil
	}

	tempPackFile, err := tempfile.Create("", "objectfs-pack-write-*")
	if err != nil {
		return fmt.Errorf("failed to create temp file for packfile: %w", err)
	}
	defer tempPackFile.CloseAndLog(ctx)

	packFile, err := WritePackfile(ctx, tempPackFile.File, smallInputs)
	if err != nil {
		return fmt.Errorf("failed to write packfile: %w", err)
	}

	if _, err := tempPackFile.Seek(0, io.SeekStart); err != nil {
		return fmt.Errorf("failed to seek temp packfile: %w", err)
	}
	packHasher := sha256.New()
	packSize, err := io.Copy(packHasher, tempPackFile.File)
	if err != nil {
		return fmt.Errorf("failed to hash temp packfile: %w", err)
	}
	if _, err := tempPackFile.Seek(0, io.SeekStart); err != nil {
		return fmt.Errorf("failed to seek temp packfile: %w", err)
	}

	packHash := fmt.Sprintf("%x", packHasher.Sum(nil))
	packStream := NewByteStreamFromReadSeekCloser(tempPackFile, packSize)
	packFileKey := PackKey(volumeID, packTime, packTime, packHash)
	if _, err := s.putPackObject(ctx, packFileKey, packStream); err != nil {
		return fmt.Errorf("failed to write packfile %s to backend: %w", packFileKey, err)
	}
	if err := packStream.Close(); err != nil {
		return fmt.Errorf("failed to close packfile stream %s: %w", packFileKey, err)
	}

	s.mu.Lock()
	s.indexPackLocked(packFileKey, packFile.Version, packFile.Entries)
	s.recordPackRangeLocked(packFileKey)
	s.mu.Unlock()

	return nil
}

// RefreshIndexes discovers all packfiles in the backend and loads their packed headers and tables.
// At most one refresh runs at a time; concurrent callers share the in-flight refresh while
// honoring their own context cancellation.
func (s *Store) RefreshIndexes(ctx context.Context) error {
	refreshCtx := context.WithoutCancel(ctx)
	results := s.refreshGroup.DoChan("refresh", func() (any, error) {
		return nil, s.refreshIndexes(refreshCtx)
	})
	select {
	case result := <-results:
		return result.Err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *Store) refreshIndexes(ctx context.Context) (err error) {
	ctx, span := scoped.StartSpan(ctx, spanRefreshIndexes)
	var objectsListed int64
	var packsListed int64
	var packTablesFromCache int64
	var packTablesFromStore atomic.Int64
	defer func() {
		s.mu.RLock()
		packsIndexed := int64(len(s.packIndexes))
		blobsIndexed := int64(len(s.shaToLocation))
		s.mu.RUnlock()
		span.SetAttributes(
			attribute.Int64(attributeRefreshObjectsListed, objectsListed),
			attribute.Int64(attributeRefreshPacksListed, packsListed),
			attribute.Int64(attributeRefreshPackTablesFromCache, packTablesFromCache),
			attribute.Int64(attributeRefreshPackTablesFromStore, packTablesFromStore.Load()),
			attribute.Int64(attributeRefreshPacksIndexed, packsIndexed),
			attribute.Int64(attributeRefreshBlobsIndexed, blobsIndexed),
		)
		scoped.EndSpan(span, &err)
	}()

	var blobObjects []ObjectEntry
	for objectEntry, listErr := range s.backend.ListObjects(ctx, "", "blobs/") {
		if listErr != nil {
			scoped.Log(ctx).Error(listErr, "failed to list blobs during RefreshIndexes")
			return fmt.Errorf("failed to list blobs: %w", listErr)
		}
		blobObjects = append(blobObjects, objectEntry)
	}
	var packObjects []ObjectEntry
	for objectEntry, listErr := range s.backend.ListObjects(ctx, "", "packs/") {
		if listErr != nil {
			scoped.Log(ctx).Error(listErr, "failed to list packs during RefreshIndexes")
			return fmt.Errorf("failed to list packs: %w", listErr)
		}
		packObjects = append(packObjects, objectEntry)
	}
	objectsListed = int64(len(blobObjects) + len(packObjects))

	s.mu.Lock()
	cache := s.tableCache
	var activeCacheKeys map[string]struct{}
	if cache != nil {
		activeCacheKeys = make(map[string]struct{}, objectsListed)
	}
	var pendingPacks []string
	recordPack := func(objectKey string, objectSize int64) {
		packsListed++
		s.recordPackSizeLocked(objectKey, objectSize)
		if cache != nil {
			activeCacheKeys[path.Base(objectKey)] = struct{}{}
		}
		if _, exists := s.packIndexes[objectKey]; !exists {
			pendingPacks = append(pendingPacks, objectKey)
		}
	}
	for _, objectEntry := range blobObjects {
		objectKey := objectEntry.Key
		if strings.HasSuffix(objectKey, ".pack") {
			recordPack(objectKey, objectEntry.Size)
			continue
		}
		baseName := strings.TrimPrefix(objectKey, "blobs/")
		baseName = strings.TrimPrefix(baseName, "/")
		digest, parseErr := parseSHA256Hex(baseName)
		if parseErr != nil {
			scoped.Log(ctx).V(2).Info("skipping non-blob object during RefreshIndexes", "path", objectKey, "err", parseErr)
			continue
		}
		if _, exists := s.shaToLocation[digest]; !exists {
			s.shaToLocation[digest] = BlobLocation{
				IsStandalone: true,
			}
		}
	}
	for _, objectEntry := range packObjects {
		if strings.HasSuffix(objectEntry.Key, ".pack") {
			recordPack(objectEntry.Key, objectEntry.Size)
			s.recordPackRangeLocked(objectEntry.Key)
		}
	}
	s.mu.Unlock()

	if cache != nil {
		defer cache.prune(ctx, activeCacheKeys)

		uncached := pendingPacks[:0]
		for _, packKey := range pendingPacks {
			cacheKey := path.Base(packKey)
			cachedPack, cacheErr := cache.load(cacheKey)
			if cacheErr == nil {
				s.installPackTable(packKey, cachedPack)
				packTablesFromCache++
				continue
			}
			if !errors.Is(cacheErr, os.ErrNotExist) {
				scoped.Log(ctx).Info("cached pack table unreadable or corrupt; refetching from backend", "path", packKey, "cacheKey", cacheKey, "err", cacheErr)
			}
			uncached = append(uncached, packKey)
		}
		pendingPacks = uncached
	}

	if len(pendingPacks) == 0 {
		return nil
	}

	var group errgroup.Group
	group.SetLimit(refreshIndexConcurrency)
	packErrors := make([]error, len(pendingPacks))
	var cancelErr error

	for index, packKey := range pendingPacks {
		if err := ctx.Err(); err != nil {
			cancelErr = err
			break
		}
		group.Go(func() error {
			if err := ctx.Err(); err != nil {
				return err
			}
			packFile, rawTable, loadErr := s.loadPackTable(ctx, packKey)
			if loadErr != nil {
				if !errors.Is(loadErr, ErrKeyUnavailable) {
					packErrors[index] = loadErr
				}
				return nil
			}
			if cache != nil && !s.isPackEncrypted(packKey) {
				cache.store(ctx, path.Base(packKey), rawTable)
			}
			s.installPackTable(packKey, packFile)
			packTablesFromStore.Add(1)
			return nil
		})
	}
	waitErr := group.Wait()

	joined := errors.Join(packErrors...)
	for _, extraErr := range []error{waitErr, cancelErr} {
		if extraErr != nil && !errors.Is(joined, extraErr) {
			joined = errors.Join(joined, extraErr)
		}
	}
	return joined
}

func (s *Store) loadPackTable(ctx context.Context, packKey string) (*PackFile, []byte, error) {
	initialReadSize := int64(defaultPackTableReadSize)
	if s.packKeyResolver() != nil {
		initialReadSize = max(initialReadSize, int64(encryptedPackTableInitialReadSize))
	}

	var tableBuffer bytes.Buffer
	if _, err := s.backend.GetObject(ctx, "", packKey, 0, initialReadSize, &tableBuffer); err != nil {
		scoped.Log(ctx).Error(err, "failed reading table for packfile", "path", packKey)
		return nil, nil, fmt.Errorf("read table for packfile %s: %w", packKey, err)
	}
	if isEncryptedPackHeader(tableBuffer.Bytes()) {
		return s.loadEncryptedPackTable(ctx, packKey, tableBuffer.Bytes(), initialReadSize)
	}
	if s.packKeyResolver() != nil {
		if _, err := s.parseAndCachePackMetadata(ctx, packKey, tableBuffer.Bytes(), 0); err != nil {
			return nil, nil, err
		}
	}

	totalTableSize, err := packTableSize(packKey, tableBuffer.Bytes())
	if err != nil {
		scoped.Log(ctx).Error(err, "invalid packfile header", "path", packKey)
		return nil, nil, err
	}

	if readBytes := int64(tableBuffer.Len()); totalTableSize > readBytes && readBytes >= initialReadSize {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
		if _, err := s.backend.GetObject(ctx, "", packKey, readBytes, totalTableSize-readBytes, &tableBuffer); err != nil {
			scoped.Log(ctx).Error(err, "failed reading tables for packfile", "path", packKey)
			return nil, nil, fmt.Errorf("read table for packfile %s: %w", packKey, err)
		}
	}
	if int64(tableBuffer.Len()) < totalTableSize {
		shortErr := fmt.Errorf("short table for packfile %s: got %d bytes, want %d", packKey, tableBuffer.Len(), totalTableSize)
		scoped.Log(ctx).Error(shortErr, "failed reading tables for packfile", "path", packKey)
		return nil, nil, shortErr
	}

	rawTable := tableBuffer.Bytes()[:totalTableSize]
	packFile, err := DecodePackTable(bytes.NewReader(rawTable))
	if err != nil {
		scoped.Log(ctx).Error(err, "failed to decode table for packfile", "path", packKey)
		return nil, nil, fmt.Errorf("decode table for packfile %s: %w", packKey, err)
	}
	return packFile, rawTable, nil
}

func (s *Store) installPackTable(packKey string, packFile *PackFile) {
	s.mu.Lock()
	s.indexPackLocked(packKey, packFile.Version, packFile.Entries)
	s.mu.Unlock()
}

// ListBlobsOptions specifies filtering and pagination options for ListBlobs.
type ListBlobsOptions struct {
	FromSHA   string
	Limit     int
	SHAPrefix string
}

// ListBlobs returns the list of blob SHA256 digests available in the store matching the given options.
func (s *Store) ListBlobs(ctx context.Context, opts ListBlobsOptions) ([][32]byte, bool, error) {
	if err := s.RefreshIndexes(ctx); err != nil {
		return nil, false, err
	}

	s.mu.RLock()
	defer s.mu.RUnlock()

	var matching [][32]byte
	for digest := range s.shaToLocation {
		if opts.SHAPrefix != "" || opts.FromSHA != "" {
			sha256Hex := hex.EncodeToString(digest[:])
			if opts.SHAPrefix != "" && !strings.HasPrefix(sha256Hex, opts.SHAPrefix) {
				continue
			}
			if opts.FromSHA != "" && sha256Hex <= opts.FromSHA {
				continue
			}
		}
		matching = append(matching, digest)
	}
	slices.SortFunc(matching, func(left, right [32]byte) int {
		return bytes.Compare(left[:], right[:])
	})

	if opts.Limit <= 0 || len(matching) <= opts.Limit {
		return matching, true, nil
	}

	return matching[:opts.Limit], false, nil
}

// readLocatedBlob reads and verifies a blob whose location is already known.
func (s *Store) readLocatedBlob(ctx context.Context, digest [32]byte, location BlobLocation, localPack *IncrementalPack) (ByteStream, error) {
	if localPack != nil {
		localPack.RecordRead(s.now())
		stream, err := localPack.ReadBlob(ctx, location.Entry)
		if err != nil {
			sha256Hex := hex.EncodeToString(digest[:])
			if errors.Is(err, ErrPackClosed) {
				scoped.Log(ctx).V(2).Info("local pack closed during read of blob, falling back to backend", "pack", location.PackKey, "blob", sha256Hex, "err", err)
			} else {
				scoped.Log(ctx).Info("failed to read blob from local pack, falling back to backend", "blob", sha256Hex, "pack", location.PackKey, "err", err)
			}
		} else {
			return stream, nil
		}
	}

	if location.IsStandalone {
		var buffer bytes.Buffer
		if _, err := s.backend.GetObject(ctx, "", s.blobKey(digest), 0, 0, &buffer); err != nil {
			return nil, fmt.Errorf("failed to read standalone blob %x: %w", digest, err)
		}
		stream, _, err := DecodeLooseBlob(ctx, &buffer)
		return stream, err
	}

	// Read range from packfile. Skip GetObject when StoredLength is 0 because
	// backends interpret a 0 length as "read to end of object".
	var slice []byte
	if location.Entry.StoredLength > 0 {
		var err error
		slice, err = s.readPackSlice(ctx, location.PackKey, int64(location.Entry.DataOffset), int64(location.Entry.StoredLength))
		if err != nil {
			return nil, err
		}
	}
	buffer := bytes.NewBuffer(slice)
	if location.PackVersion == VersionV1 {
		return DecodeBlobFromPayload(ctx, buffer, location.Entry)
	}
	if int64(buffer.Len()) != int64(location.Entry.StoredLength) {
		return nil, fmt.Errorf("corrupt packfile entry in %s for sha256 %s at offset %d: expected stored length %d, got %d",
			location.PackKey, location.Entry.SHA256Hex(), location.Entry.DataOffset, location.Entry.StoredLength, buffer.Len())
	}
	stream, err := decodePayloadToByteStream(ctx, buffer, location.Entry.Encoding, int64(location.Entry.FinalLength))
	if err != nil {
		return nil, fmt.Errorf("corrupt packfile entry in %s for sha256 %s at offset %d: %w",
			location.PackKey, location.Entry.SHA256Hex(), location.Entry.DataOffset, err)
	}
	if location.Entry.SHA256 != [32]byte{} {
		actualSHA, err := computeStreamSHA256(stream)
		if err != nil {
			errutil.CloseAndLog(stream, "decoded stream")
			return nil, fmt.Errorf("corrupt packfile entry in %s for sha256 %s at offset %d: %w",
				location.PackKey, location.Entry.SHA256Hex(), location.Entry.DataOffset, err)
		}
		if actualSHA != location.Entry.SHA256 {
			errutil.CloseAndLog(stream, "decoded stream")
			return nil, fmt.Errorf("corrupt packfile entry in %s for sha256 %s at offset %d: checksum mismatch: got %x, expected %x",
				location.PackKey, location.Entry.SHA256Hex(), location.Entry.DataOffset, actualSHA, location.Entry.SHA256)
		}
	}
	return stream, nil
}

func recordLookupOutcome(ctx context.Context, outcome string) {
	if span := trace.SpanFromContext(ctx); span.IsRecording() {
		span.AddEvent(eventBlobLookup, trace.WithAttributes(attribute.String(attributeLookupOutcome, outcome)))
	}
}

// GetBlob retrieves a blob as a ByteStream directly.
func (s *Store) GetBlob(ctx context.Context, digest [32]byte) (ByteStream, error) {
	return s.GetBlobByPackTime(ctx, "", digest, 0)
}

// GetBlobByPackTime retrieves a blob, first searching packs under
// packs/<volumeID>/ whose key range contains packTimeUnixNano. On a miss it
// checks the in-memory SHA-256 map before re-listing packs/<volumeID>/ once;
// otherwise it falls back to today's path.
func (s *Store) GetBlobByPackTime(ctx context.Context, volumeID string, digest [32]byte, packTimeUnixNano int64) (ByteStream, error) {
	fallbackOutcome := lookupOutcomeNoHint
	if volumeID != "" && packTimeUnixNano > 0 {
		if stream, rangeOutcome := s.getBlobByPackRange(ctx, volumeID, digest, packTimeUnixNano); stream != nil {
			recordLookupOutcome(ctx, rangeOutcome)
			return stream, nil
		}
		fallbackOutcome = lookupOutcomeHintMissed
	}
	stream, err := s.getBlobFallback(ctx, digest)
	if err == nil {
		recordLookupOutcome(ctx, fallbackOutcome)
	}
	return stream, err
}

type packRange struct {
	first, last int64
	key         string
}

func parsePackKey(key string) (string, packRange, bool) {
	rest, ok := strings.CutPrefix(key, "packs/")
	volumeID, fileName, hasSlash := strings.Cut(rest, "/")
	if !ok || !hasSlash || volumeID == "" {
		return "", packRange{}, false
	}
	first, last, _, ok := ParsePackFileName(fileName)
	if !ok {
		return "", packRange{}, false
	}
	return volumeID, packRange{first: first, last: last, key: key}, true
}

func comparePackRanges(left, right packRange) int {
	return cmp.Or(cmp.Compare(left.first, right.first), cmp.Compare(left.last, right.last), strings.Compare(left.key, right.key))
}

func (s *Store) recordPackRangeLocked(packKey string) {
	volumeID, item, ok := parsePackKey(packKey)
	if !ok {
		return
	}
	ranges := s.volumePacks[volumeID]
	if index, found := slices.BinarySearchFunc(ranges, item, comparePackRanges); !found {
		s.volumePacks[volumeID] = slices.Insert(ranges, index, item)
	}
}

func (s *Store) removePackRangeLocked(packKey string) {
	volumeID, item, ok := parsePackKey(packKey)
	if !ok {
		return
	}
	ranges := s.volumePacks[volumeID]
	if index, found := slices.BinarySearchFunc(ranges, item, comparePackRanges); found {
		ranges = slices.Delete(ranges, index, index+1)
		if len(ranges) == 0 {
			delete(s.volumePacks, volumeID)
		} else {
			s.volumePacks[volumeID] = ranges
		}
	}
}

func (s *Store) candidatePackKeys(volumeID string, packTimeUnixNano int64) []string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var candidates []string
	for _, item := range s.volumePacks[volumeID] {
		if item.first > packTimeUnixNano {
			break
		}
		if item.last >= packTimeUnixNano {
			candidates = append(candidates, item.key)
		}
	}
	return candidates
}

func (s *Store) listVolumePacks(ctx context.Context, volumeID string) error {
	var ranges []packRange
	var sizes []struct {
		key  string
		size int64
	}
	for objectEntry, err := range s.backend.ListObjects(ctx, "", "packs/"+volumeID+"/") {
		if err != nil {
			return fmt.Errorf("list packs for volume %s: %w", volumeID, err)
		}
		if parsedVolume, item, ok := parsePackKey(objectEntry.Key); ok && parsedVolume == volumeID {
			ranges = append(ranges, item)
			sizes = append(sizes, struct {
				key  string
				size int64
			}{key: objectEntry.Key, size: objectEntry.Size})
		}
	}
	slices.SortFunc(ranges, comparePackRanges)
	s.mu.Lock()
	for _, entry := range sizes {
		s.recordPackSizeLocked(entry.key, entry.size)
	}
	if len(ranges) == 0 {
		delete(s.volumePacks, volumeID)
	} else {
		s.volumePacks[volumeID] = ranges
	}
	for packKey := range s.localPacks {
		if s.packIndexes[packKey].open {
			continue
		}
		if parsedVolume, _, ok := parsePackKey(packKey); ok && parsedVolume == volumeID {
			s.recordPackRangeLocked(packKey)
		}
	}
	s.mu.Unlock()
	return nil
}

func (s *Store) loadCandidatePackTable(ctx context.Context, packKey string) (*PackFile, *IncrementalPack, error) {
	s.mu.RLock()
	indexed, ok := s.packIndexes[packKey]
	localPack := s.localPacks[packKey]
	cache := s.tableCache
	s.mu.RUnlock()
	if ok {
		return &PackFile{Version: indexed.version, Entries: indexed.entries}, localPack, nil
	}
	var packFile *PackFile
	if cache != nil {
		if cachedPack, err := cache.load(path.Base(packKey)); err == nil {
			packFile = cachedPack
		} else if !errors.Is(err, os.ErrNotExist) {
			scoped.Log(ctx).Info("cached pack table unreadable; refetching", "path", packKey, "err", err)
		}
	}
	if packFile == nil {
		var rawTable []byte
		var err error
		if packFile, rawTable, err = s.loadPackTable(ctx, packKey); err != nil {
			return nil, localPack, err
		}
		if cache != nil && !s.isPackEncrypted(packKey) {
			cache.store(ctx, path.Base(packKey), rawTable)
		}
	}
	s.installPackTable(packKey, packFile)
	return packFile, localPack, nil
}

func (s *Store) lookupLocation(digest [32]byte) (BlobLocation, *IncrementalPack, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	location, found := s.shaToLocation[digest]
	if !found {
		return BlobLocation{}, nil, false
	}
	return location, s.localPacks[location.PackKey], true
}

func (s *Store) getBlobByPackRange(ctx context.Context, volumeID string, digest [32]byte, packTimeUnixNano int64) (ByteStream, string) {
	for _, outcome := range []string{lookupOutcomeRange, lookupOutcomeRelist} {
		for _, packKey := range s.candidatePackKeys(volumeID, packTimeUnixNano) {
			packFile, localPack, err := s.loadCandidatePackTable(ctx, packKey)
			if err != nil {
				scoped.Error(ctx, err, "candidate pack table unreadable", "pack", packKey, "blob", hex.EncodeToString(digest[:]))
				continue
			}
			entry, found := packFile.Lookup(digest)
			if !found {
				continue
			}
			stream, err := s.readLocatedBlob(ctx, digest, BlobLocation{PackKey: packKey, PackVersion: packFile.Version, Entry: entry}, localPack)
			if err != nil {
				scoped.Error(ctx, err, "candidate pack blob unreadable", "pack", packKey, "blob", hex.EncodeToString(digest[:]))
				continue
			}
			return stream, outcome
		}
		if outcome == lookupOutcomeRelist {
			break
		}
		if location, localPack, found := s.lookupLocation(digest); found {
			stream, err := s.readLocatedBlob(ctx, digest, location, localPack)
			if err == nil {
				return stream, lookupOutcomeHintMissed
			}
			scoped.Log(ctx).V(2).Info("in-memory blob location unreadable; relisting volume packs", "blob", hex.EncodeToString(digest[:]), "pack", location.PackKey, "err", err)
		}
		if err := s.listVolumePacks(ctx, volumeID); err != nil {
			return nil, ""
		}
	}
	return nil, ""
}

func (s *Store) getBlobFallback(ctx context.Context, digest [32]byte) (ByteStream, error) {
	if location, localPack, found := s.lookupLocation(digest); found {
		stream, err := s.readLocatedBlob(ctx, digest, location, localPack)
		if err != nil && errors.Is(err, ErrObjectNotFound) {
			if refreshed, refreshedLocal, ok := s.lookupLocation(digest); ok && refreshed.PackKey != location.PackKey {
				return s.readLocatedBlob(ctx, digest, refreshed, refreshedLocal)
			}
		}
		return stream, err
	}

	// 1. Try standalone loose blob directly
	standaloneKey := s.blobKey(digest)
	var looseBuffer bytes.Buffer
	var looseDecodeErr error
	if _, err := s.backend.GetObject(ctx, "", standaloneKey, 0, 0, &looseBuffer); err != nil {
		if !errors.Is(err, ErrObjectNotFound) {
			return nil, fmt.Errorf("failed to probe loose blob %x: %w", digest, err)
		}
	} else {
		stream, _, err := DecodeLooseBlob(ctx, &looseBuffer)
		if err != nil {
			scoped.Log(ctx).Error(err, "failed to decode standalone loose blob", "path", standaloneKey)
			looseDecodeErr = fmt.Errorf("failed to decode standalone loose blob %x: %w", digest, err)
		} else {
			s.mu.Lock()
			s.shaToLocation[digest] = BlobLocation{IsStandalone: true}
			s.mu.Unlock()
			return stream, nil
		}
	}

	// 2. Try refreshing pack indexes
	// TODO: cache miss rate limiting to avoid refreshing on every unknown blob
	refreshErr := s.RefreshIndexes(ctx)

	if location, localPack, found := s.lookupLocation(digest); found {
		if location.IsStandalone && looseDecodeErr != nil {
			return nil, looseDecodeErr
		}
		return s.readLocatedBlob(ctx, digest, location, localPack)
	}

	if refreshErr != nil {
		return nil, fmt.Errorf("failed to refresh blob indexes for %x: %w", digest, refreshErr)
	}
	if looseDecodeErr != nil {
		return nil, looseDecodeErr
	}

	return nil, fmt.Errorf("blob %x: %w", digest, ErrNotFound)
}

const packTableCacheChecksumSize = 4

type packTableCache struct {
	directory string
}

func (c *packTableCache) load(cacheKey string) (*PackFile, error) {
	data, err := os.ReadFile(filepath.Join(c.directory, cacheKey))
	if err != nil {
		return nil, err
	}
	if len(data) < packTableCacheChecksumSize {
		return nil, fmt.Errorf("short cache entry: %d bytes", len(data))
	}
	tableBytes := data[:len(data)-packTableCacheChecksumSize]
	if got, want := crc32.ChecksumIEEE(tableBytes), binary.BigEndian.Uint32(data[len(tableBytes):]); got != want {
		return nil, fmt.Errorf("cache checksum mismatch: got %08x, want %08x", got, want)
	}
	reader := bytes.NewReader(tableBytes)
	packFile, err := DecodePackTable(reader)
	if err != nil {
		return nil, err
	}
	if reader.Len() != 0 {
		return nil, fmt.Errorf("unexpected %d trailing bytes in cache entry", reader.Len())
	}
	return packFile, nil
}

func (c *packTableCache) store(ctx context.Context, cacheKey string, tableBytes []byte) {
	if err := c.writeEntry(ctx, cacheKey, tableBytes); err != nil {
		scoped.Log(ctx).Error(err, "failed to cache pack table", "directory", c.directory, "cacheKey", cacheKey)
	}
}

func (c *packTableCache) writeEntry(ctx context.Context, cacheKey string, tableBytes []byte) error {
	if err := os.MkdirAll(c.directory, 0755); err != nil {
		return err
	}
	temporaryFile, err := tempfile.Create(c.directory, ".tmp-*")
	if err != nil {
		return err
	}
	defer temporaryFile.CloseAndLog(ctx)

	var checksum [packTableCacheChecksumSize]byte
	binary.BigEndian.PutUint32(checksum[:], crc32.ChecksumIEEE(tableBytes))
	if _, err := temporaryFile.Write(tableBytes); err != nil {
		return err
	}
	if _, err := temporaryFile.Write(checksum[:]); err != nil {
		return err
	}
	if err := temporaryFile.RenameTo(filepath.Join(c.directory, cacheKey)); err != nil {
		return err
	}
	return temporaryFile.Close()
}

func (c *packTableCache) prune(ctx context.Context, activeKeys map[string]struct{}) {
	directoryEntries, err := os.ReadDir(c.directory)
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			scoped.Log(ctx).Error(err, "failed to list pack table cache directory", "directory", c.directory)
		}
		return
	}
	for _, directoryEntry := range directoryEntries {
		name := directoryEntry.Name()
		if directoryEntry.IsDir() || !strings.HasSuffix(name, ".pack") {
			continue
		}
		if _, keep := activeKeys[name]; keep {
			continue
		}
		stalePath := filepath.Join(c.directory, name)
		if err := os.Remove(stalePath); err != nil && !errors.Is(err, os.ErrNotExist) {
			scoped.Log(ctx).Error(err, "failed to remove stale pack table cache entry", "path", stalePath)
		}
	}
}
