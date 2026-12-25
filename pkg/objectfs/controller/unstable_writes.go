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
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"sync/atomic"
	"syscall"
	"time"

	pb "github.com/gke-labs/in-cluster-storage/pkg/api/objectfs/v1alpha1"
	"github.com/gke-labs/in-cluster-storage/pkg/scoped"
	"github.com/gke-labs/in-cluster-storage/pkg/sds"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

var errUnstableFlushRequired = errors.New("inode has pending unstable writes")

type writeFileResult struct {
	bytesWritten      int64
	newSize           int64
	modTime           time.Time
	streamPosition    uint64
	writeVerifier     uint64
	writeToken        uint64
	durableWriteToken uint64
}

type pendingUnstableWrite struct {
	token      uint64
	inodeID    uint64
	packIDs    []uint64
	chunks     []directWrittenChunk
	size       int64
	chunkSize  uint32
	mtime      time.Time
	ctime      time.Time
	applyMtime bool
	dropped    bool
}

type unstableInodeOverlay struct {
	committedSize int64
	size          int64
	chunkSize     uint32
	mtime         time.Time
	ctime         time.Time
	hasMtime      bool
	chunks        map[uint32]CachedChunk
	pendingCount  int
}

// unstableWriteState tracks BLOB_DURABILITY_LOCAL chunked WriteFile updates
// whose blobs are in local packs awaiting object-store upload before WAL commit.
// All fields except pendingCount are guarded by Volume.mu.
type unstableWriteState struct {
	nextToken    uint64
	pending      []*pendingUnstableWrite
	inodes       map[uint64]*unstableInodeOverlay
	pendingCount atomic.Int64
}

func newWriteVerifier() uint64 {
	var buffer [8]byte
	for {
		if _, err := rand.Read(buffer[:]); err != nil {
			panic(fmt.Sprintf("objectfs: failed reading random write verifier: %v", err))
		}
		if verifier := binary.LittleEndian.Uint64(buffer[:]); verifier != 0 {
			return verifier
		}
	}
}

// WriteVerifier returns the non-zero verifier identifying this loaded volume instance.
func (v *Volume) WriteVerifier() uint64 {
	return v.writeVerifier
}

// DurableWriteToken returns the highest write_token durable in object storage and WAL.
func (v *Volume) DurableWriteToken() uint64 {
	return v.durableWriteToken.Load()
}

func (overlay *unstableInodeOverlay) fold(entry *pendingUnstableWrite) {
	if entry.size > overlay.size {
		overlay.size = entry.size
	}
	if entry.chunkSize > 0 {
		overlay.chunkSize = entry.chunkSize
	}
	if entry.applyMtime {
		overlay.mtime = entry.mtime
		overlay.hasMtime = true
	}
	if entry.ctime.After(overlay.ctime) {
		overlay.ctime = entry.ctime
	}
	overlay.pendingCount++
	if overlay.chunks == nil {
		overlay.chunks = make(map[uint32]CachedChunk, len(entry.chunks))
	}
	for _, writtenChunk := range entry.chunks {
		overlay.chunks[uint32(writtenChunk.index)] = CachedChunk{
			Sha256:           writtenChunk.sha256,
			PackTimeUnixNano: writtenChunk.packTimeUnixNano,
		}
	}
}

func (overlay *unstableInodeOverlay) applyToInode(row *pb.Inode) *pb.Inode {
	updated := proto.CloneOf(row)
	if overlay.size > updated.GetSize() {
		updated.Size = overlay.size
	}
	if overlay.chunkSize > 0 {
		updated.ChunkSize = overlay.chunkSize
	}
	if overlay.hasMtime {
		updated.Mtime = timestamppb.New(overlay.mtime)
	}
	if updated.GetCtime() == nil || overlay.ctime.After(updated.GetCtime().AsTime()) {
		updated.Ctime = timestamppb.New(overlay.ctime)
	}
	updated.ContentSha256 = nil
	return updated
}

func (u *unstableWriteState) hasPendingLocked() bool {
	return len(u.pending) > 0
}

func (u *unstableWriteState) hasInodeLocked(inodeID uint64) bool {
	return u.inodes != nil && u.inodes[inodeID] != nil
}

func (u *unstableWriteState) resetLocked() {
	u.pending = nil
	u.inodes = nil
	u.pendingCount.Store(0)
}

func (u *unstableWriteState) overlayInodeRowLocked(row *pb.Inode) *pb.Inode {
	if row == nil || u.inodes == nil {
		return row
	}
	overlay := u.inodes[row.GetIno()]
	if overlay == nil {
		return row
	}
	return overlay.applyToInode(row)
}

func (u *unstableWriteState) overlayFileChunkLocked(inodeID uint64, chunkIndex uint32) (*pb.FileChunk, bool) {
	if u.inodes == nil {
		return nil, false
	}
	overlay := u.inodes[inodeID]
	if overlay == nil {
		return nil, false
	}
	cachedChunk, ok := overlay.chunks[chunkIndex]
	if !ok {
		return nil, false
	}
	return &pb.FileChunk{
		Ino:              proto.Uint64(inodeID),
		Index:            proto.Uint32(chunkIndex),
		Sha256:           sha256Bytes(cachedChunk.Sha256),
		PackTimeUnixNano: cachedChunk.PackTimeUnixNano,
	}, true
}

func (u *unstableWriteState) applyChunksToNodeLocked(node *CachedInode) {
	if node == nil || node.Row == nil || u.inodes == nil {
		return
	}
	overlay := u.inodes[node.Row.GetIno()]
	if overlay == nil {
		return
	}
	node.InlineData = nil
	if node.Chunks == nil {
		node.Chunks = make(map[uint32]CachedChunk, len(overlay.chunks))
	}
	for index, cachedChunk := range overlay.chunks {
		node.Chunks[index] = cachedChunk
	}
}

func (u *unstableWriteState) applyStatsLocked(stats *pb.VolumeStats) {
	if stats == nil || len(u.inodes) == 0 {
		return
	}
	for _, overlay := range u.inodes {
		if delta := overlay.size - overlay.committedSize; delta > 0 {
			stats.LogicalBytes += delta
		}
	}
}

func (u *unstableWriteState) collectLiveBlobsLocked(liveBlobs map[[32]byte]struct{}) {
	for _, entry := range u.pending {
		if entry.dropped {
			continue
		}
		for _, chunk := range entry.chunks {
			liveBlobs[chunk.sha256] = struct{}{}
		}
	}
}

func (u *unstableWriteState) overrideInodeMtimeLocked(inodeID uint64) {
	if u.inodes == nil {
		return
	}
	overlay := u.inodes[inodeID]
	if overlay == nil {
		return
	}
	overlay.hasMtime = false
	for _, entry := range u.pending {
		if entry.inodeID == inodeID && !entry.dropped {
			entry.applyMtime = false
		}
	}
}

func (u *unstableWriteState) blockingInfoForInodeLocked(inodeID uint64) (uint64, []uint64) {
	if u.inodes == nil || u.inodes[inodeID] == nil {
		return 0, nil
	}
	lastIndex := -1
	for index := len(u.pending) - 1; index >= 0; index-- {
		if u.pending[index].inodeID == inodeID && !u.pending[index].dropped {
			lastIndex = index
			break
		}
	}
	if lastIndex < 0 {
		return 0, nil
	}
	return u.pending[lastIndex].token, collectPendingPackIDs(u.pending[:lastIndex+1])
}

func collectPendingPackIDs(entries []*pendingUnstableWrite) []uint64 {
	var seen map[uint64]struct{}
	var packIDs []uint64
	for _, entry := range entries {
		if entry.dropped {
			continue
		}
		for _, packID := range entry.packIDs {
			if seen == nil {
				seen = make(map[uint64]struct{}, len(entries))
			}
			if _, ok := seen[packID]; ok {
				continue
			}
			seen[packID] = struct{}{}
			packIDs = append(packIDs, packID)
		}
	}
	return packIDs
}

func (u *unstableWriteState) rebuildInodeOverlayLocked(inodeID uint64, committedSize int64) {
	var overlay *unstableInodeOverlay
	for _, entry := range u.pending {
		if entry.dropped || entry.inodeID != inodeID {
			continue
		}
		if overlay == nil {
			overlay = &unstableInodeOverlay{committedSize: committedSize}
		}
		overlay.fold(entry)
	}
	if overlay == nil {
		delete(u.inodes, inodeID)
		return
	}
	if u.inodes == nil {
		u.inodes = make(map[uint64]*unstableInodeOverlay)
	}
	u.inodes[inodeID] = overlay
}

// dropUnstableForInodeLocked drops all pending unstable writes for a deleted inode.
// Requires v.mu held for writing.
func (v *Volume) dropUnstableForInodeLocked(inodeID uint64) {
	if v.unstable.inodes == nil || v.unstable.inodes[inodeID] == nil {
		return
	}
	delete(v.unstable.inodes, inodeID)
	for _, entry := range v.unstable.pending {
		if entry.inodeID == inodeID {
			entry.dropped = true
			entry.packIDs = nil
			entry.chunks = nil
		}
	}
	v.bumpInodeContentGenerationLocked(inodeID)
	if len(v.unstable.pending) > 0 && v.unstable.pending[0].dropped {
		v.stagingMu.Lock()
		v.triggerBackgroundUnstableCommitLocked()
		v.stagingMu.Unlock()
	}
}

// triggerBackgroundUnstableCommitLocked coalesces background unstable commit
// runs into a single worker under v.uploadWaitGroup. Requires v.stagingMu held.
func (v *Volume) triggerBackgroundUnstableCommitLocked() {
	if v.stagingClosed || v.uploadContext == nil {
		return
	}
	if v.unstableCommitRunning {
		v.unstableCommitPending = true
		return
	}
	v.unstableCommitRunning = true
	uploadContext := v.uploadContext
	v.uploadWaitGroup.Add(1)
	go func() {
		defer v.uploadWaitGroup.Done()
		for {
			v.commitReadyUnstableWritesWithRetry(uploadContext)
			v.stagingMu.Lock()
			if !v.unstableCommitPending || v.stagingClosed {
				v.unstableCommitRunning = false
				v.unstableCommitPending = false
				v.stagingMu.Unlock()
				return
			}
			v.unstableCommitPending = false
			v.stagingMu.Unlock()
		}
	}()
}

func (v *Volume) releaseInFlightLocalWrite() {
	v.stagingMu.Lock()
	if v.inFlightLocalWrites > 0 {
		v.inFlightLocalWrites--
	}
	v.stagingMu.Unlock()
}

// recordUnstableChunkedWrite records a BLOB_DURABILITY_LOCAL chunked WriteFile
// in the uncommitted overlay without appending to v.stream yet. It returns
// inFlightReleased == true once inFlightTracked has been decremented under
// v.stagingMu so the caller only falls back to releaseInFlightLocalWrite on error.
func (v *Volume) recordUnstableChunkedWrite(ctx context.Context, inodeID uint64, plan *directChunkWritePlan, writtenChunks []directWrittenChunk, dataLength int64, inFlightTracked bool) (writeFileResult, bool, error) {
	v.mu.Lock()
	entry, attr, err := v.appendUnstableEntryLocked(ctx, inodeID, plan, writtenChunks)
	if err != nil {
		v.mu.Unlock()
		return writeFileResult{}, false, err
	}
	durableToken := v.durableWriteToken.Load()
	v.stagingMu.Lock()
	if inFlightTracked && v.inFlightLocalWrites > 0 {
		v.inFlightLocalWrites--
	}
	if v.arePackIDsUploadedLocked(entry.packIDs) {
		v.triggerBackgroundUnstableCommitLocked()
	}
	v.stagingMu.Unlock()
	v.mu.Unlock()

	if v.broadcaster != nil && attr != nil {
		v.broadcaster.BroadcastFromContext(ctx, v.volumeID, &pb.WatchVolumeResponse{
			EventType:     pb.WatchEventType_EVENT_MODIFIED,
			Inode:         inodeID,
			Attr:          attr,
			WriteVerifier: v.writeVerifier,
			WriteToken:    entry.token,
		})
	}
	return writeFileResult{
		bytesWritten:      dataLength,
		newSize:           plan.calculatedSize,
		modTime:           entry.mtime,
		writeVerifier:     v.writeVerifier,
		writeToken:        entry.token,
		durableWriteToken: durableToken,
	}, true, nil
}

func uniqueWrittenPackIDs(writtenChunks []directWrittenChunk) []uint64 {
	var packIDs []uint64
	for _, writtenChunk := range writtenChunks {
		if writtenChunk.packID != 0 && !slices.Contains(packIDs, writtenChunk.packID) {
			packIDs = append(packIDs, writtenChunk.packID)
		}
	}
	return packIDs
}

func (v *Volume) appendUnstableEntryLocked(ctx context.Context, inodeID uint64, plan *directChunkWritePlan, writtenChunks []directWrittenChunk) (*pendingUnstableWrite, *pb.EntryAttr, error) {
	if err := v.rejectMutation(); err != nil {
		return nil, nil, err
	}
	if v.inodeContentGenerationLocked(inodeID) != plan.contentGen {
		return nil, nil, errDirectWriteConflict
	}
	committedMessage, exists, err := v.getSQLiteRowLocked(ctx, nil, InodeTypeName, pb.InodeKey(inodeID))
	if err != nil {
		return nil, nil, err
	}
	if !exists {
		return nil, nil, syscall.ENOENT
	}
	committedRow := committedMessage.(*pb.Inode)
	if committedRow.GetIsDir() {
		return nil, nil, fmt.Errorf("cannot write to directory: %w", syscall.EISDIR)
	}

	now := time.Now()
	ctime := now
	if existingCtime := committedRow.GetCtime(); existingCtime != nil && existingCtime.AsTime().After(ctime) {
		ctime = existingCtime.AsTime()
	}
	if existingOverlay := v.unstable.inodes[inodeID]; existingOverlay != nil && existingOverlay.ctime.After(ctime) {
		ctime = existingOverlay.ctime
	}

	v.unstable.nextToken++
	entry := &pendingUnstableWrite{
		token:      v.unstable.nextToken,
		inodeID:    inodeID,
		packIDs:    uniqueWrittenPackIDs(writtenChunks),
		chunks:     writtenChunks,
		size:       plan.calculatedSize,
		chunkSize:  uint32(plan.chunkSize),
		mtime:      now,
		ctime:      ctime,
		applyMtime: true,
	}
	v.unstable.pending = append(v.unstable.pending, entry)
	v.unstable.pendingCount.Store(int64(len(v.unstable.pending)))

	if v.unstable.inodes == nil {
		v.unstable.inodes = make(map[uint64]*unstableInodeOverlay)
	}
	overlay := v.unstable.inodes[inodeID]
	if overlay == nil {
		overlay = &unstableInodeOverlay{committedSize: committedRow.GetSize()}
		v.unstable.inodes[inodeID] = overlay
	}
	overlay.fold(entry)
	v.bumpInodeContentGenerationLocked(inodeID)
	return entry, v.toEntryAttr(committedRow, "", ""), nil
}

// arePackIDsUploadedLocked reports whether all packIDs have finished uploading.
// Requires v.stagingMu held.
func (v *Volume) arePackIDsUploadedLocked(packIDs []uint64) bool {
	for _, packID := range packIDs {
		if _, ok := v.uploadedPackIDs[packID]; !ok {
			return false
		}
	}
	return true
}

func (v *Volume) advanceDurableWriteToken(token, streamPos uint64) {
	if token == 0 || token <= v.durableWriteToken.Load() {
		return
	}
	v.durableWriteToken.Store(token)
	if v.broadcaster != nil {
		v.broadcaster.Broadcast(v.volumeID, &pb.WatchVolumeResponse{
			EventType:         pb.WatchEventType_EVENT_BOOKMARK,
			StreamPosition:    streamPos,
			WriteVerifier:     v.writeVerifier,
			DurableWriteToken: token,
		})
	}
}

func (v *Volume) commitReadyUnstableWritesWithRetry(ctx context.Context) {
	initialBackoff := v.initialLocalUploadBackoff()
	maxBackoff := max(initialBackoff, localUploadMaxBackoff)
	backoff := initialBackoff
	for {
		err := v.commitReadyUnstableWrites(ctx)
		if err == nil || ctx.Err() != nil || errors.Is(err, ErrVolumeStopping) {
			return
		}
		scoped.Log(ctx).Error(err, "failed committing uploaded unstable writes to WAL; retrying",
			"volume", v.volumeID, "backoff", backoff)
		timer := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
		backoff = min(backoff*2, maxBackoff)
	}
}

// commitReadyUnstableWrites commits the longest prefix of pending unstable
// writes whose required local packs have all finished uploading to object
// storage, strictly in write_token order, waits for v.stream durability,
// advances durable_write_token, and broadcasts EVENT_BOOKMARK.
// Acquires v.unstableCommitMu -> v.mu -> v.stagingMu; never holds v.mu or
// v.stagingMu across v.stream durability waits.
func (v *Volume) commitReadyUnstableWrites(ctx context.Context) error {
	v.unstableCommitMu.Lock()
	defer v.unstableCommitMu.Unlock()

	for {
		if v.unstableCommittedToken > v.durableWriteToken.Load() {
			if err := v.waitForSequence(ctx, v.unstableCommittedSeq); err != nil {
				return err
			}
			v.advanceDurableWriteToken(v.unstableCommittedToken, v.unstableCommittedSeq)
		}

		commitSeq, maxToken, didCommit, err := v.commitReadyUnstableBatch(ctx)
		if err != nil {
			return err
		}
		if !didCommit {
			return nil
		}
		if commitSeq == 0 {
			v.advanceDurableWriteToken(maxToken, v.Position())
			continue
		}
		v.unstableCommittedToken = maxToken
		v.unstableCommittedSeq = commitSeq
		if err := v.waitForSequence(ctx, commitSeq); err != nil {
			return err
		}
		v.advanceDurableWriteToken(maxToken, commitSeq)
	}
}

func (v *Volume) readyUnstableCountLocked() (int, error) {
	v.stagingMu.Lock()
	defer v.stagingMu.Unlock()
	if v.stagingClosed {
		return 0, ErrVolumeStopping
	}
	readyCount := 0
	for _, entry := range v.unstable.pending {
		if !entry.dropped && !v.arePackIDsUploadedLocked(entry.packIDs) {
			break
		}
		readyCount++
	}
	return readyCount, nil
}

func coalesceUnstableBatch(batch []*pendingUnstableWrite) ([]uint64, map[uint64]*unstableInodeOverlay) {
	byInode := make(map[uint64]*unstableInodeOverlay)
	var inodeIDs []uint64
	for _, entry := range batch {
		if entry.dropped {
			continue
		}
		coalesced := byInode[entry.inodeID]
		if coalesced == nil {
			coalesced = &unstableInodeOverlay{}
			byInode[entry.inodeID] = coalesced
			inodeIDs = append(inodeIDs, entry.inodeID)
		}
		coalesced.fold(entry)
	}
	slices.Sort(inodeIDs)
	return inodeIDs, byInode
}

func (v *Volume) commitReadyUnstableBatch(ctx context.Context) (uint64, uint64, bool, error) {
	v.mu.Lock()
	defer v.mu.Unlock()

	if v.closed {
		return 0, 0, false, ErrVolumeStopping
	}
	if len(v.unstable.pending) == 0 {
		return 0, 0, false, nil
	}
	readyCount, err := v.readyUnstableCountLocked()
	if err != nil || readyCount == 0 {
		return 0, 0, false, err
	}

	batch := v.unstable.pending[:readyCount]
	maxToken := batch[readyCount-1].token
	inodeIDs, byInode := coalesceUnstableBatch(batch)
	if len(inodeIDs) == 0 {
		v.popCommittedUnstableLocked(readyCount, nil)
		return 0, maxToken, true, nil
	}
	if err := v.checkBackpressureLocked(ctx); err != nil {
		return 0, 0, false, err
	}

	tx := v.beginTxLocked("WriteFileBatch")
	committedRows, chunkIndicesByInode, err := v.readUnstableBatchTargetsLocked(ctx, tx, inodeIDs, byInode)
	if err != nil {
		return 0, 0, false, err
	}
	if len(committedRows) == 0 {
		v.popCommittedUnstableLocked(readyCount, nil)
		return 0, maxToken, true, nil
	}

	committedSizes, err := v.writeUnstableBatchTxLocked(ctx, tx, inodeIDs, byInode, committedRows, chunkIndicesByInode)
	if err != nil {
		return 0, 0, false, err
	}
	commitSeq, err := v.commitTxLocked(ctx, tx)
	if err != nil {
		return 0, 0, false, fmt.Errorf("failed to commit unstable write batch: %w", err)
	}
	v.popCommittedUnstableLocked(readyCount, committedSizes)
	return commitSeq, maxToken, true, nil
}

func (v *Volume) readUnstableBatchTargetsLocked(ctx context.Context, tx *sds.Tx, inodeIDs []uint64, byInode map[uint64]*unstableInodeOverlay) (map[uint64]*pb.Inode, map[uint64][]uint32, error) {
	committedRows := make(map[uint64]*pb.Inode, len(inodeIDs))
	chunkIndicesByInode := make(map[uint64][]uint32, len(inodeIDs))
	for _, inodeID := range inodeIDs {
		row, err := v.getInodeRowLocked(ctx, tx, inodeID)
		if errors.Is(err, syscall.ENOENT) {
			continue
		}
		if err != nil {
			return nil, nil, err
		}
		if row.GetIsDir() {
			continue
		}
		committedRows[inodeID] = row
		coalesced := byInode[inodeID]
		indices := make([]uint32, 0, len(coalesced.chunks))
		for index := range coalesced.chunks {
			indices = append(indices, index)
		}
		slices.Sort(indices)
		chunkIndicesByInode[inodeID] = indices
		for _, index := range indices {
			if _, _, err := v.getFileChunkLocked(ctx, tx, inodeID, index); err != nil {
				return nil, nil, err
			}
		}
	}
	return committedRows, chunkIndicesByInode, nil
}

func (v *Volume) writeUnstableBatchTxLocked(ctx context.Context, tx *sds.Tx, inodeIDs []uint64, byInode map[uint64]*unstableInodeOverlay, committedRows map[uint64]*pb.Inode, chunkIndicesByInode map[uint64][]uint32) (map[uint64]int64, error) {
	committedSizes := make(map[uint64]int64, len(committedRows))
	for _, inodeID := range inodeIDs {
		row := committedRows[inodeID]
		if row == nil {
			continue
		}
		coalesced := byInode[inodeID]
		for _, index := range chunkIndicesByInode[inodeID] {
			cachedChunk := coalesced.chunks[index]
			if _, err := tx.Insert(ctx, &pb.FileChunk{
				Ino:              proto.Uint64(inodeID),
				Index:            proto.Uint32(index),
				Sha256:           sha256Bytes(cachedChunk.Sha256),
				PackTimeUnixNano: cachedChunk.PackTimeUnixNano,
			}); err != nil {
				return nil, fmt.Errorf("failed to log FileChunk: %w", err)
			}
		}
		updated := coalesced.applyToInode(row)
		if _, err := tx.Update(ctx, updated); err != nil {
			return nil, fmt.Errorf("failed to log Inode update: %w", err)
		}
		committedSizes[inodeID] = updated.GetSize()
	}
	return committedSizes, nil
}

func (v *Volume) popCommittedUnstableLocked(count int, committedSizes map[uint64]int64) {
	affected := make(map[uint64]int)
	for _, entry := range v.unstable.pending[:count] {
		if !entry.dropped {
			affected[entry.inodeID]++
		}
	}
	remaining := copy(v.unstable.pending, v.unstable.pending[count:])
	clear(v.unstable.pending[remaining:])
	v.unstable.pending = v.unstable.pending[:remaining]
	v.unstable.pendingCount.Store(int64(len(v.unstable.pending)))

	for inodeID, poppedCount := range affected {
		overlay := v.unstable.inodes[inodeID]
		if overlay == nil {
			continue
		}
		overlay.pendingCount -= poppedCount
		if overlay.pendingCount <= 0 {
			delete(v.unstable.inodes, inodeID)
			continue
		}
		committedSize := overlay.committedSize
		if size, ok := committedSizes[inodeID]; ok {
			committedSize = size
		}
		v.unstable.rebuildInodeOverlayLocked(inodeID, committedSize)
	}

	if len(v.unstable.pending) == 0 {
		v.stagingMu.Lock()
		if v.inFlightLocalWrites == 0 {
			clear(v.uploadedPackIDs)
		}
		v.stagingMu.Unlock()
	}
}

// flushUnstableForInode seals/uploads any blocking local packs and commits all
// pending unstable writes up through the latest unstable write on inodeID.
func (v *Volume) flushUnstableForInode(ctx context.Context, inodeID uint64) error {
	for {
		v.mu.RLock()
		targetToken, packIDs := v.unstable.blockingInfoForInodeLocked(inodeID)
		v.mu.RUnlock()
		if targetToken == 0 {
			return nil
		}
		if err := v.flushUnstablePacksAndCommit(ctx, packIDs); err != nil {
			return err
		}
	}
}

func (v *Volume) flushUnstablePacksAndCommit(ctx context.Context, packIDs []uint64) error {
	v.stagingMu.Lock()
	if v.stagingClosed {
		v.stagingMu.Unlock()
		return ErrVolumeStopping
	}
	if v.activePack != nil && v.activePack.Count() > 0 && slices.Contains(packIDs, v.activePackID) {
		if detachedID, detached := v.detachOpenLocalPackLocked(); detached {
			v.startPackUploadLocked(detachedID, pb.BlobDurability_BLOB_DURABILITY_LOCAL)
		}
	}
	var waitPackIDs []uint64
	for _, packID := range packIDs {
		if _, uploaded := v.uploadedPackIDs[packID]; uploaded {
			continue
		}
		info, ok := v.packs[packID]
		if !ok || info == nil || info.state == packUploaded {
			continue
		}
		if info.state == packNotStarted {
			v.startPackUploadLocked(packID, pb.BlobDurability_BLOB_DURABILITY_LOCAL)
		}
		waitPackIDs = append(waitPackIDs, packID)
	}
	v.wakeLocalUploadsLocked()
	v.stagingMu.Unlock()

	if len(waitPackIDs) > 0 {
		if err := v.waitForLocalPackUploads(ctx, waitPackIDs); err != nil {
			return err
		}
	}
	return v.commitReadyUnstableWrites(ctx)
}
