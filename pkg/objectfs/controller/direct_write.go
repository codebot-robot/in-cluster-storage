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

package controller

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"path/filepath"
	"syscall"
	"time"

	pb "github.com/gke-labs/in-cluster-storage/pkg/api/objectfs/v1alpha1"
	"github.com/gke-labs/in-cluster-storage/pkg/errutil"
	"github.com/gke-labs/in-cluster-storage/pkg/grpcutil"
	"github.com/gke-labs/in-cluster-storage/pkg/objectfs/blob"
	"github.com/gke-labs/in-cluster-storage/pkg/scoped"
	"github.com/gke-labs/in-cluster-storage/pkg/sds"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	// defaultMaxLocalPackBytes is the byte cap at which an open local pack on
	// BLOB_DURABILITY_LOCAL or BLOB_DURABILITY_NONE volumes seals eagerly.
	defaultMaxLocalPackBytes int64 = 64 * 1024 * 1024
)

var errDirectWriteConflict = errors.New("inode metadata changed during direct write")

// inodeWriteLock serializes concurrent WriteFile operations on the same inode
// without holding v.mu or v.stagingMu across disk or object-store I/O.
type inodeWriteLock struct {
	token chan struct{}
	refs  int
}

type directChunkPayload struct {
	index int
	data  []byte
}

type directWrittenChunk struct {
	index            int
	sha256           string
	packTimeUnixNano int64
}

type directChunkExpectation struct {
	sha256     string
	hasInline  bool
	inlineLen  int
	inlineHash [32]byte
}

type directChunkWritePlan struct {
	currentSize       int64
	chunkSize         int64
	calculatedSize    int64
	startChunk        int
	endChunk          int
	baseChunks        map[int][]byte
	expectedChunks    map[int]directChunkExpectation
	promoteChunk0Data []byte
	promoteChunk0Hash [32]byte
	missing           []chunkBlobRequest
}

func isDirectWriteBlobDurability(durability pb.BlobDurability) bool {
	return durability == pb.BlobDurability_BLOB_DURABILITY_LOCAL ||
		durability == pb.BlobDurability_BLOB_DURABILITY_NONE
}

// lockInodeWrite acquires a per-inode write lock respecting ctx cancellation.
// Lock order: must be called with neither v.mu nor v.stagingMu held.
func (v *Volume) lockInodeWrite(ctx context.Context, inodeID uint64) (func(), error) {
	v.inodeWriteMu.Lock()
	if v.inodeWriteLocks == nil {
		v.inodeWriteLocks = make(map[uint64]*inodeWriteLock)
	}
	lock, ok := v.inodeWriteLocks[inodeID]
	if !ok {
		lock = &inodeWriteLock{token: make(chan struct{}, 1)}
		lock.token <- struct{}{}
		v.inodeWriteLocks[inodeID] = lock
	}
	lock.refs++
	v.inodeWriteMu.Unlock()

	select {
	case <-lock.token:
		return func() {
			lock.token <- struct{}{}
			v.releaseInodeWriteLockRef(inodeID, lock)
		}, nil
	case <-ctx.Done():
		v.releaseInodeWriteLockRef(inodeID, lock)
		return nil, ctx.Err()
	}
}

func (v *Volume) releaseInodeWriteLockRef(inodeID uint64, lock *inodeWriteLock) {
	v.inodeWriteMu.Lock()
	lock.refs--
	if lock.refs == 0 && v.inodeWriteLocks[inodeID] == lock {
		delete(v.inodeWriteLocks, inodeID)
	}
	v.inodeWriteMu.Unlock()
}

// openLocalPackBytesLocked returns the unuploaded byte size of the volume's
// current non-empty open local pack (0 if none or if not accounted for upload).
// Requires v.stagingMu held.
func (v *Volume) openLocalPackBytesLocked() int64 {
	if v.activePack == nil || v.activePack.Count() == 0 {
		return 0
	}
	info := v.packs[v.activePackID]
	if info == nil || info.openKey == "" || info.unuploadedBytes <= 0 {
		return 0
	}
	return info.unuploadedBytes
}

// armOpenPackSealTimerLocked schedules a background pack seal on BLOB_DURABILITY_LOCAL
// volumes after syncCoalesceWindow if no timer is currently armed.
// Requires v.stagingMu held.
func (v *Volume) armOpenPackSealTimerLocked() {
	if v.openPackSealTimer != nil || v.stagingClosed || v.stopping {
		return
	}
	window := v.coalesce.coalesceWindow
	if window <= 0 {
		window = time.Second
	}
	v.openPackSealTimer = time.AfterFunc(window, v.runOpenPackSealTimer)
}

// stopOpenPackSealTimerLocked stops and clears the open-pack seal timer if armed.
// Requires v.stagingMu held.
func (v *Volume) stopOpenPackSealTimerLocked() {
	if v.openPackSealTimer != nil {
		v.openPackSealTimer.Stop()
		v.openPackSealTimer = nil
	}
}

func (v *Volume) runOpenPackSealTimer() {
	v.stagingMu.Lock()
	v.openPackSealTimer = nil
	if v.stagingClosed || v.stopping {
		v.stagingMu.Unlock()
		return
	}
	packID, pack, ok := v.detachOpenLocalPackLocked()
	if !ok {
		v.stagingMu.Unlock()
		return
	}
	sealCtx := v.uploadContext
	v.stagingMu.Unlock()

	if err := v.sealDetachedLocalPack(sealCtx, packID, pack, pb.BlobDurability_BLOB_DURABILITY_LOCAL); err != nil &&
		!errors.Is(err, context.Canceled) && !errors.Is(err, ErrVolumeStopping) {
		scoped.Log(sealCtx).Error(err, "background open pack seal failed", "volume", v.volumeID, "packID", packID)
	}
}

// detachOpenLocalPackLocked detaches a non-empty open local pack for sealing,
// records its sealedAt bound (>= lastAppendAt >= openedAt), marks it as
// localPersisting, and increments uploadWaitGroup so Close waits for sealing.
// Callers receiving ok==true must invoke sealDetachedLocalPack exactly once.
// Requires v.stagingMu held.
func (v *Volume) detachOpenLocalPackLocked() (uint64, *blob.IncrementalPack, bool) {
	v.stopOpenPackSealTimerLocked()
	if v.stagingClosed || v.activePack == nil || v.activePack.Count() == 0 {
		return 0, nil, false
	}
	packID := v.activePackID
	pack := v.activePack
	info := v.packs[packID]
	v.activePack = nil
	v.activePackID = 0
	if info == nil {
		return 0, nil, false
	}

	sealedAt := v.now()
	if sealedAt.Before(info.lastAppendAt) {
		sealedAt = info.lastAppendAt
	}
	if sealedAt.Before(info.openedAt) {
		sealedAt = info.openedAt
	}
	info.sealedAt = sealedAt
	info.sealError = nil
	info.localPersisting = true
	v.uploadWaitGroup.Add(1)
	return packID, pack, true
}

// detachAndSealOpenLocalPackAsyncLocked detaches the active open local pack and
// seals it in a background goroutine on v.uploadContext tracked by uploadWaitGroup.
// Requires v.stagingMu held.
func (v *Volume) detachAndSealOpenLocalPackAsyncLocked(blobDurability pb.BlobDurability) (uint64, bool) {
	packID, pack, ok := v.detachOpenLocalPackLocked()
	if !ok {
		return 0, false
	}
	v.startDetachedPackSealLocked(packID, pack, blobDurability)
	return packID, true
}

// startDetachedPackSealLocked launches sealDetachedLocalPack on v.uploadContext
// for a pack whose uploadWaitGroup count has already been incremented.
// Requires v.stagingMu held.
func (v *Volume) startDetachedPackSealLocked(packID uint64, pack *blob.IncrementalPack, blobDurability pb.BlobDurability) {
	sealCtx := v.uploadContext
	go func() {
		if err := v.sealDetachedLocalPack(sealCtx, packID, pack, blobDurability); err != nil &&
			!errors.Is(err, context.Canceled) && !errors.Is(err, ErrVolumeStopping) {
			scoped.Log(sealCtx).Error(err, "async open pack seal failed", "volume", v.volumeID, "packID", packID)
		}
	}()
}

// sealDetachedLocalPack seals a detached open local pack on disk, promotes its
// blobStore registration from openKey to its deterministic sealed key, and
// enqueues background upload on LOCAL. Balances uploadWaitGroup.Add(1).
// Requires no volume locks held.
func (v *Volume) sealDetachedLocalPack(ctx context.Context, packID uint64, pack *blob.IncrementalPack, blobDurability pb.BlobDurability) error {
	defer v.uploadWaitGroup.Done()

	if err := pack.Seal(ctx); err != nil {
		v.failDetachedPackSeal(packID, fmt.Errorf("failed sealing open local pack %d: %w", packID, err))
		return fmt.Errorf("failed sealing open local pack %d: %w", packID, err)
	}
	prepared, err := v.prepareSealedPack(packID, blobDurability)
	if err != nil {
		v.failDetachedPackSeal(packID, err)
		return err
	}
	errutil.CloseAndLog(prepared.file, "pack file")

	packBytes, packEntries, err := v.finishSealedLocalPack(packID, prepared.packKey, blobDurability)
	if err != nil {
		return err
	}
	if blobDurability == pb.BlobDurability_BLOB_DURABILITY_LOCAL {
		scoped.Log(ctx).Info("sealed local pack", "volume", v.volumeID, "pack", prepared.packKey, "bytes", packBytes, "entries", packEntries)
	} else {
		scoped.Log(ctx).Info("registered local pack", "volume", v.volumeID, "pack", prepared.packKey, "bytes", packBytes, "entries", packEntries)
	}
	return nil
}

func (v *Volume) failDetachedPackSeal(packID uint64, sealErr error) {
	v.stagingMu.Lock()
	if info, ok := v.packs[packID]; ok && info != nil {
		info.sealError = sealErr
		info.localPersisting = false
	}
	v.syncCond.Broadcast()
	v.stagingMu.Unlock()
}

func (v *Volume) finishSealedLocalPack(packID uint64, packKey string, blobDurability pb.BlobDurability) (int64, int, error) {
	v.stagingMu.Lock()
	defer v.stagingMu.Unlock()

	if v.stagingClosed {
		if info, ok := v.packs[packID]; ok && info != nil {
			info.localPersisting = false
		}
		v.syncCond.Broadcast()
		return 0, 0, ErrVolumeStopping
	}
	info, ok := v.packs[packID]
	if !ok || info == nil || info.pack == nil {
		v.syncCond.Broadcast()
		return 0, 0, nil
	}

	v.registerSealedPackInBlobStoreLocked(info, packKey)
	info.key = packKey
	info.sealError = nil
	info.localPersisting = false
	if blobDurability == pb.BlobDurability_BLOB_DURABILITY_LOCAL {
		info.directorySynced = true
		info.localDurable = true
		v.reconcilePackUnuploadedBytesLocked(info)
		v.startPackUploadLocked(packID, pb.BlobDurability_BLOB_DURABILITY_LOCAL)
	} else {
		info.state = packLocalOnly
		info.uploadError = nil
	}
	v.syncCond.Broadcast()
	return info.pack.ByteSize(), info.pack.Count(), nil
}

// sealOpenLocalPack detaches any non-empty open local pack (and retries any
// previously failed seal), sealing asynchronously on v.uploadContext so caller
// ctx cancellation cannot orphan a detached pack, then waits for completion.
// Requires no locks held.
func (v *Volume) sealOpenLocalPack(ctx context.Context, blobDurability pb.BlobDurability) error {
	v.stagingMu.Lock()
	if v.stagingClosed {
		v.stagingMu.Unlock()
		return ErrVolumeStopping
	}
	var watchedPackIDs []uint64
	if packID, ok := v.detachAndSealOpenLocalPackAsyncLocked(blobDurability); ok {
		watchedPackIDs = append(watchedPackIDs, packID)
	}
	for packID, info := range v.packs {
		if info == nil || info.pack == nil || info.localPersisting || info.localDurable || info.state == packLocalOnly || info.openKey == "" || packID == v.activePackID {
			continue
		}
		info.sealError = nil
		info.localPersisting = true
		v.uploadWaitGroup.Add(1)
		v.startDetachedPackSealLocked(packID, info.pack, blobDurability)
		watchedPackIDs = append(watchedPackIDs, packID)
	}
	v.stagingMu.Unlock()

	return v.waitForLocalPersistingPacks(ctx, watchedPackIDs)
}

func (v *Volume) waitForLocalPersistingPacks(ctx context.Context, watchedPackIDs []uint64) error {
	defer v.watchSyncCancel(ctx)()

	v.stagingMu.Lock()
	defer v.stagingMu.Unlock()
	for {
		if v.stagingClosed {
			return ErrVolumeStopping
		}
		persisting := false
		for _, info := range v.packs {
			if info != nil && info.localPersisting {
				persisting = true
				break
			}
		}
		if !persisting {
			for _, packID := range watchedPackIDs {
				if info := v.packs[packID]; info != nil && info.sealError != nil {
					return info.sealError
				}
			}
			return nil
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := v.uploadContext.Err(); err != nil {
			return err
		}
		v.syncCond.Wait()
	}
}

// wakeLocalUploadsLocked nudges any retrying LOCAL pack upload loops out of backoff.
// Requires v.stagingMu held.
func (v *Volume) wakeLocalUploadsLocked() {
	for _, info := range v.packs {
		if info != nil && info.state == packUploading && info.retryWake != nil {
			select {
			case info.retryWake <- struct{}{}:
			default:
			}
		}
	}
}

// ensureOpenLocalPackLocked creates and registers a new open local pack if none is active.
// Requires v.stagingMu held.
func (v *Volume) ensureOpenLocalPackLocked(ctx context.Context, isLocalDurability bool) (*packInfo, error) {
	if v.activePack != nil {
		return v.packs[v.activePackID], nil
	}
	openedAt := v.now()
	if openedAt.UnixNano() < 0 {
		return nil, fmt.Errorf("pack open time %v must not precede the Unix epoch", openedAt)
	}
	v.nextPackID++
	packID := v.nextPackID
	packPath := v.scratchPackPath(packID)
	pack, err := blob.NewIncrementalPack(ctx, packPath, blob.DefaultPackSlots)
	if err != nil {
		return nil, fmt.Errorf("failed creating open local pack %s: %w", packPath, err)
	}
	openKey := "local/" + v.volumeID + "/" + filepath.Base(packPath)
	info := &packInfo{
		pack:           pack,
		state:          packNotStarted,
		openKey:        openKey,
		openedAt:       openedAt,
		lastAppendAt:   openedAt,
		requiresUpload: isLocalDurability,
	}
	v.packs[packID] = info
	v.activePack = pack
	v.activePackID = packID
	if v.blobStore != nil {
		v.blobStore.RegisterOpenLocalPack(openKey, pack)
	}
	return info, nil
}

// appendChunksToOpenLocalPack appends chunk payloads to the volume's readable open
// local IncrementalPack, registers entries in blobStore, accounts unuploaded bytes
// on LOCAL volumes, arms the seal timer, and triggers eager sealing at slot/byte cap.
// Requires no locks held; acquires v.stagingMu.
func (v *Volume) appendChunksToOpenLocalPack(ctx context.Context, payloads []directChunkPayload, writeDataBytes int64, blobDurability pb.BlobDurability) ([]directWrittenChunk, error) {
	v.stagingMu.Lock()
	defer v.stagingMu.Unlock()

	if err := v.rejectMutationLocked(); err != nil {
		return nil, err
	}
	isLocalDurability := blobDurability == pb.BlobDurability_BLOB_DURABILITY_LOCAL
	if isLocalDurability && v.limits.maxStagingBytes > 0 && v.stagedBytes+v.unuploadedPackBytes+writeDataBytes > v.limits.maxStagingBytes {
		return nil, syscall.ENOSPC
	}

	written := make([]directWrittenChunk, 0, len(payloads))
	for _, payload := range payloads {
		info, err := v.ensureOpenLocalPackLocked(ctx, isLocalDurability)
		if err != nil {
			return nil, err
		}
		entry, err := v.activePack.Append(ctx, payload.data)
		if err != nil {
			return nil, fmt.Errorf("failed appending chunk %d to open local pack: %w", payload.index, err)
		}

		appendTime := v.now()
		if appendTime.Before(info.openedAt) {
			appendTime = info.openedAt
		}
		if appendTime.After(info.lastAppendAt) {
			info.lastAppendAt = appendTime
		}
		if v.blobStore != nil && info.openKey != "" {
			v.blobStore.RegisterOpenPackEntry(info.openKey, entry)
		}
		if isLocalDurability {
			info.openPayloadBytes += int64(len(payload.data))
			v.reconcilePackUnuploadedBytesLocked(info)
			v.armOpenPackSealTimerLocked()
		}

		written = append(written, directWrittenChunk{
			index:            payload.index,
			sha256:           entry.SHA256Hex(),
			packTimeUnixNano: appendTime.UnixNano(),
		})
		if v.activePack.Count() >= int(blob.DefaultPackSlots) ||
			(v.limits.maxPackBytes > 0 && v.activePack.ByteSize() >= v.limits.maxPackBytes) {
			v.slotSeals++
			v.detachAndSealOpenLocalPackAsyncLocked(blobDurability)
		}
	}
	return written, nil
}

// writeFileDirect commits a WriteFile directly into controller metadata (and
// into the open local IncrementalPack for chunked files) on BLOB_DURABILITY_LOCAL
// and BLOB_DURABILITY_NONE volumes without staging in v.stagedFiles.
func (v *Volume) writeFileDirect(ctx context.Context, inodeID uint64, offset int64, data []byte, blobDurability pb.BlobDurability) (int64, int64, time.Time, uint64, error) {
	if offset < 0 {
		return 0, 0, time.Time{}, 0, fmt.Errorf("invalid offset %d: %w", offset, syscall.EINVAL)
	}
	unlockInode, err := v.lockInodeWrite(ctx, inodeID)
	if err != nil {
		return 0, 0, time.Time{}, 0, err
	}
	defer unlockInode()

	dataLength := int64(len(data))
	prefetchedBlobs := make(map[string][]byte)
	for attempt := 0; ; attempt++ {
		if err := v.rejectMutation(); err != nil {
			return 0, 0, time.Time{}, 0, err
		}
		currentSize, modTime, isInline, plan, err := v.inspectDirectWrite(ctx, inodeID, offset, dataLength, prefetchedBlobs)
		if err != nil {
			return 0, 0, time.Time{}, 0, err
		}
		if dataLength == 0 {
			return 0, currentSize, modTime, 0, nil
		}

		var (
			newSize   int64
			commitSeq uint64
			missing   []chunkBlobRequest
		)
		if isInline {
			newSize, modTime, commitSeq, missing, err = v.writeFileDirectInline(ctx, inodeID, offset, data, prefetchedBlobs)
		} else if len(plan.missing) > 0 {
			missing = plan.missing
		} else {
			newSize, modTime, commitSeq, err = v.executeDirectChunkedWrite(ctx, inodeID, offset, data, blobDurability, plan)
		}

		if errors.Is(err, errDirectWriteConflict) || len(missing) > 0 {
			if attempt >= maxChunkBlobFetches {
				return 0, 0, time.Time{}, 0, grpcutil.ResendStatus("file changed concurrently", 20*time.Millisecond)
			}
			if len(missing) > 0 {
				if fetchErr := v.fetchChunkBlobs(ctx, missing, prefetchedBlobs); fetchErr != nil {
					return 0, 0, time.Time{}, 0, fetchErr
				}
			}
			continue
		}
		if err != nil {
			return 0, 0, time.Time{}, 0, err
		}
		return dataLength, newSize, modTime, commitSeq, nil
	}
}

func (v *Volume) inspectDirectWrite(ctx context.Context, inodeID uint64, offset, dataLength int64, prefetchedBlobs map[string][]byte) (int64, time.Time, bool, *directChunkWritePlan, error) {
	v.mu.RLock()
	defer v.mu.RUnlock()

	inodeRow, err := v.getInodeRowLocked(ctx, nil, inodeID)
	if err != nil {
		return 0, time.Time{}, false, nil, err
	}
	if inodeRow.GetIsDir() {
		return 0, time.Time{}, false, nil, fmt.Errorf("cannot write to directory: %w", syscall.EISDIR)
	}
	currentSize := inodeRow.GetSize()
	if dataLength == 0 {
		modifiedTime := time.Now()
		if inodeRow.GetMtime() != nil {
			modifiedTime = inodeRow.GetMtime().AsTime()
		}
		return currentSize, modifiedTime, false, nil, nil
	}
	calculatedSize := max(currentSize, offset+dataLength)
	if calculatedSize <= v.maxInlineLen {
		return currentSize, time.Time{}, true, nil, nil
	}
	plan, err := v.planDirectChunkedWriteLocked(ctx, inodeRow, offset, dataLength, calculatedSize, prefetchedBlobs)
	return currentSize, time.Time{}, false, plan, err
}

func (v *Volume) planDirectChunkedWriteLocked(ctx context.Context, inodeRow *pb.Inode, offset, dataLength, calculatedSize int64, prefetchedBlobs map[string][]byte) (*directChunkWritePlan, error) {
	inodeID := inodeRow.GetIno()
	chunkSize := v.effectiveChunkSizeLocked(inodeRow)
	startChunk := int(offset / chunkSize)
	endChunk := int((offset + dataLength - 1) / chunkSize)
	plan := &directChunkWritePlan{
		currentSize:    inodeRow.GetSize(),
		chunkSize:      chunkSize,
		calculatedSize: calculatedSize,
		startChunk:     startChunk,
		endChunk:       endChunk,
		baseChunks:     make(map[int][]byte),
		expectedChunks: make(map[int]directChunkExpectation),
	}

	for i := startChunk; i <= endChunk; i++ {
		writeStart, writeEnd, expectedLength := chunkWriteBounds(i, offset, dataLength, chunkSize, calculatedSize)
		if writeStart == 0 && writeEnd == expectedLength {
			continue
		}
		expectation, err := v.chunkExpectationLocked(ctx, inodeID, uint32(i))
		if err != nil {
			return nil, err
		}
		plan.expectedChunks[i] = expectation
		baseData, request, err := v.readPrefetchedChunkRowLocked(ctx, nil, inodeRow, i, prefetchedBlobs)
		if err != nil {
			return nil, err
		}
		if request.sha256 != "" {
			plan.missing = append(plan.missing, request)
			continue
		}
		if len(baseData) > 0 {
			plan.baseChunks[i] = baseData
		}
	}

	if len(plan.missing) == 0 && plan.currentSize > 0 && startChunk > 0 {
		chunk0, found, err := v.getFileChunkLocked(ctx, nil, inodeID, 0)
		if err != nil {
			return nil, fmt.Errorf("read chunk: inode %d chunk 0: %w", inodeID, err)
		}
		if found && len(chunk0.GetInlineData()) > 0 {
			plan.promoteChunk0Data = append([]byte(nil), chunk0.GetInlineData()...)
			plan.promoteChunk0Hash = sha256.Sum256(plan.promoteChunk0Data)
		}
	}
	return plan, nil
}

func (v *Volume) chunkExpectationLocked(ctx context.Context, inodeID uint64, chunkIndex uint32) (directChunkExpectation, error) {
	chunkRow, found, err := v.getFileChunkLocked(ctx, nil, inodeID, chunkIndex)
	if err != nil {
		return directChunkExpectation{}, fmt.Errorf("read chunk: inode %d chunk %d: %w", inodeID, chunkIndex, err)
	}
	if !found {
		return directChunkExpectation{}, nil
	}
	if inline := chunkRow.GetInlineData(); len(inline) > 0 {
		return directChunkExpectation{
			hasInline:  true,
			inlineLen:  len(inline),
			inlineHash: sha256.Sum256(inline),
		}, nil
	}
	return directChunkExpectation{sha256: chunkRow.GetSha256()}, nil
}

func chunkWriteBounds(chunkIndex int, offset, dataLength, chunkSize, calculatedSize int64) (writeStart, writeEnd, expectedLength int64) {
	chunkStart := int64(chunkIndex) * chunkSize
	writeStart = max(int64(0), offset-chunkStart)
	writeEnd = min(chunkSize, offset+dataLength-chunkStart)
	expectedLength = chunkSize
	if int64(chunkIndex+1)*chunkSize > calculatedSize {
		expectedLength = calculatedSize - chunkStart
	}
	return writeStart, writeEnd, expectedLength
}

func buildDirectChunkPayloads(offset int64, data []byte, plan *directChunkWritePlan) []directChunkPayload {
	dataLength := int64(len(data))
	payloads := make([]directChunkPayload, 0, (plan.endChunk-plan.startChunk+1)+1)
	if len(plan.promoteChunk0Data) > 0 {
		payloads = append(payloads, directChunkPayload{index: 0, data: plan.promoteChunk0Data})
	}
	for i := plan.startChunk; i <= plan.endChunk; i++ {
		chunkStart := int64(i) * plan.chunkSize
		writeStart, writeEnd, expectedLength := chunkWriteBounds(i, offset, dataLength, plan.chunkSize, plan.calculatedSize)
		dataStart := max(int64(0), chunkStart-offset)
		dataEnd := min(dataLength, chunkStart+plan.chunkSize-offset)

		chunkData := plan.baseChunks[i]
		if int64(len(chunkData)) < expectedLength {
			resized := make([]byte, expectedLength)
			copy(resized, chunkData)
			chunkData = resized
		}
		copy(chunkData[writeStart:writeEnd], data[dataStart:dataEnd])
		payloads = append(payloads, directChunkPayload{index: i, data: chunkData})
	}
	return payloads
}

func (v *Volume) executeDirectChunkedWrite(ctx context.Context, inodeID uint64, offset int64, data []byte, blobDurability pb.BlobDurability, plan *directChunkWritePlan) (int64, time.Time, uint64, error) {
	if blobDurability == pb.BlobDurability_BLOB_DURABILITY_LOCAL && v.server != nil {
		stagingBytesNeeded := int64(plan.endChunk-plan.startChunk+1) * plan.chunkSize
		if err := v.server.diskLimits.wait(ctx, v.volumeID, stagingBytesNeeded, v.server.triggerStagedVolumesSync); err != nil {
			return 0, time.Time{}, 0, err
		}
	}
	payloads := buildDirectChunkPayloads(offset, data, plan)
	writtenChunks, err := v.appendChunksToOpenLocalPack(ctx, payloads, int64(len(data)), blobDurability)
	if err != nil {
		return 0, time.Time{}, 0, err
	}
	return v.commitDirectChunkedWrite(ctx, inodeID, plan, writtenChunks)
}

// commitDirectWrite runs the shared lock/tx/inode-lookup/backpressure preamble,
// invokes mutate to apply inline or chunked changes, commits the transaction,
// awaits metadata durability via makeMetadataWaitFn, and broadcasts EVENT_MODIFIED.
func (v *Volume) commitDirectWrite(
	ctx context.Context,
	inodeID uint64,
	mutate func(tx *sds.Tx, node *CachedInode, now, ctime time.Time) (int64, []chunkBlobRequest, error),
) (int64, time.Time, uint64, []chunkBlobRequest, error) {
	newSize, modTime, commitSeq, attr, waitFn, missing, err := v.commitDirectWriteTx(ctx, inodeID, mutate)
	if err != nil || len(missing) > 0 {
		return 0, time.Time{}, 0, missing, err
	}
	if waitFn != nil {
		if err := waitFn(ctx); err != nil {
			return 0, time.Time{}, 0, nil, err
		}
	}
	if v.broadcaster != nil && attr != nil {
		v.broadcaster.Broadcast(v.volumeID, &pb.WatchVolumeResponse{
			EventType:      pb.WatchEventType_EVENT_MODIFIED,
			Attr:           attr,
			Inode:          attr.GetInode().GetIno(),
			StreamPosition: commitSeq,
		})
	}
	return newSize, modTime, commitSeq, nil, nil
}

func (v *Volume) commitDirectWriteTx(
	ctx context.Context,
	inodeID uint64,
	mutate func(tx *sds.Tx, node *CachedInode, now, ctime time.Time) (int64, []chunkBlobRequest, error),
) (int64, time.Time, uint64, *pb.EntryAttr, func(context.Context) error, []chunkBlobRequest, error) {
	if err := v.rejectMutation(); err != nil {
		return 0, time.Time{}, 0, nil, nil, nil, err
	}
	v.mu.Lock()
	defer v.mu.Unlock()

	tx := v.beginTxLocked("WriteFile")
	if err := v.checkBackpressureLocked(ctx); err != nil {
		return 0, time.Time{}, 0, nil, nil, nil, err
	}
	node, err := v.getOrLoadInodeLocked(ctx, tx, inodeID)
	if err != nil {
		return 0, time.Time{}, 0, nil, nil, nil, err
	}
	if node.Row.GetIsDir() {
		return 0, time.Time{}, 0, nil, nil, nil, fmt.Errorf("cannot write to directory: %w", syscall.EISDIR)
	}

	now := time.Now()
	ctime := now
	if existingCtime := node.Row.GetCtime(); existingCtime != nil && existingCtime.AsTime().After(ctime) {
		ctime = existingCtime.AsTime()
	}
	newSize, missing, err := mutate(tx, node, now, ctime)
	if err != nil || len(missing) > 0 {
		return 0, time.Time{}, 0, nil, nil, missing, err
	}
	if _, err := tx.Update(ctx, node.Row); err != nil {
		return 0, time.Time{}, 0, nil, nil, nil, fmt.Errorf("failed to log inode update: %w", err)
	}
	commitSeq, err := v.commitTxLocked(ctx, tx)
	if err != nil {
		return 0, time.Time{}, 0, nil, nil, nil, fmt.Errorf("failed to commit direct write: %w", err)
	}
	return newSize, now, commitSeq, v.toEntryAttr(node.Row, "", node.RedirectURL), v.makeMetadataWaitFn(commitSeq), nil, nil
}

func (v *Volume) writeFileDirectInline(ctx context.Context, inodeID uint64, offset int64, data []byte, prefetchedBlobs map[string][]byte) (int64, time.Time, uint64, []chunkBlobRequest, error) {
	dataLength := int64(len(data))
	return v.commitDirectWrite(ctx, inodeID, func(tx *sds.Tx, node *CachedInode, now, ctime time.Time) (int64, []chunkBlobRequest, error) {
		calculatedSize := max(node.Row.GetSize(), offset+dataLength)
		if calculatedSize > v.maxInlineLen {
			return 0, nil, errDirectWriteConflict
		}
		baseData, request, err := v.readPrefetchedChunkRowLocked(ctx, tx, node.Row, 0, prefetchedBlobs)
		if err != nil {
			return 0, nil, err
		}
		if request.sha256 != "" {
			return 0, []chunkBlobRequest{request}, nil
		}

		inlineData := make([]byte, calculatedSize)
		copy(inlineData, baseData)
		copy(inlineData[offset:offset+dataLength], data)

		chunkSize := v.effectiveChunkSizeLocked(node.Row)
		node.InlineData = inlineData
		node.Chunks = nil
		if _, err := tx.Insert(ctx, &pb.FileChunk{
			Ino:        proto.Uint64(inodeID),
			Index:      proto.Uint32(0),
			InlineData: append([]byte(nil), inlineData...),
		}); err != nil {
			return 0, nil, fmt.Errorf("failed to log inline FileChunk: %w", err)
		}
		node.mutate(func(row *pb.Inode) {
			row.ChunkSize = uint32(chunkSize)
			row.Mtime = timestamppb.New(now)
			row.Ctime = timestamppb.New(ctime)
			row.Size = calculatedSize
			row.ContentSha256 = fmt.Sprintf("%x", sha256.Sum256(inlineData))
			row.Sha256 = ""
			row.ManifestSha256 = ""
		})
		return calculatedSize, nil, nil
	})
}

func (v *Volume) commitDirectChunkedWrite(ctx context.Context, inodeID uint64, plan *directChunkWritePlan, writtenChunks []directWrittenChunk) (int64, time.Time, uint64, error) {
	newSize, modTime, commitSeq, _, err := v.commitDirectWrite(ctx, inodeID, func(tx *sds.Tx, node *CachedInode, now, ctime time.Time) (int64, []chunkBlobRequest, error) {
		if !v.verifyDirectWriteExpectationsLocked(node, plan, writtenChunks) {
			return 0, nil, errDirectWriteConflict
		}
		node.InlineData = nil
		if node.Chunks == nil {
			node.Chunks = make(map[uint32]CachedChunk)
		}
		for _, writtenChunk := range writtenChunks {
			node.Chunks[uint32(writtenChunk.index)] = CachedChunk{
				Sha256:           writtenChunk.sha256,
				PackTimeUnixNano: writtenChunk.packTimeUnixNano,
			}
			if _, err := tx.Insert(ctx, &pb.FileChunk{
				Ino:              proto.Uint64(inodeID),
				Index:            proto.Uint32(uint32(writtenChunk.index)),
				Sha256:           writtenChunk.sha256,
				PackTimeUnixNano: writtenChunk.packTimeUnixNano,
			}); err != nil {
				return 0, nil, fmt.Errorf("failed to log FileChunk: %w", err)
			}
		}
		manifestHex, err := encodeChunkManifestSHA256(node.Chunks, plan.chunkSize, plan.calculatedSize)
		if err != nil {
			return 0, nil, err
		}
		node.mutate(func(row *pb.Inode) {
			row.ChunkSize = uint32(plan.chunkSize)
			row.Mtime = timestamppb.New(now)
			row.Ctime = timestamppb.New(ctime)
			row.Size = plan.calculatedSize
			row.ContentSha256 = ""
			row.Sha256 = ""
			if manifestHex != "" {
				row.ManifestSha256 = manifestHex
			}
		})
		return plan.calculatedSize, nil, nil
	})
	return newSize, modTime, commitSeq, err
}

func (v *Volume) verifyDirectWriteExpectationsLocked(node *CachedInode, plan *directChunkWritePlan, writtenChunks []directWrittenChunk) bool {
	if node.Row.GetSize() != plan.currentSize || v.effectiveChunkSizeLocked(node.Row) != plan.chunkSize {
		return false
	}
	if len(plan.promoteChunk0Data) > 0 {
		if len(node.InlineData) != len(plan.promoteChunk0Data) || sha256.Sum256(node.InlineData) != plan.promoteChunk0Hash {
			return false
		}
	} else if len(node.InlineData) > 0 {
		if _, ok := plan.expectedChunks[0]; !ok && !containsChunkIndex(writtenChunks, 0) {
			return false
		}
	}
	for index, expectation := range plan.expectedChunks {
		if index == 0 && len(node.InlineData) > 0 {
			if !expectation.hasInline || len(node.InlineData) != expectation.inlineLen || sha256.Sum256(node.InlineData) != expectation.inlineHash {
				return false
			}
			continue
		}
		if expectation.hasInline || node.Chunks[uint32(index)].Sha256 != expectation.sha256 {
			return false
		}
	}
	return true
}

func containsChunkIndex(writtenChunks []directWrittenChunk, target int) bool {
	for _, writtenChunk := range writtenChunks {
		if writtenChunk.index == target {
			return true
		}
	}
	return false
}
