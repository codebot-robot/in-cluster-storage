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
	var buf [8]byte
	for {
		if _, err := rand.Read(buf[:]); err == nil {
			if verifier := binary.LittleEndian.Uint64(buf[:]); verifier != 0 {
				return verifier
			}
		}
		if verifier := uint64(time.Now().UnixNano()); verifier != 0 {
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
	ov := u.inodes[row.GetIno()]
	if ov == nil {
		return row
	}
	cloned := proto.CloneOf(row)
	if ov.size > cloned.GetSize() {
		cloned.Size = ov.size
	}
	if ov.chunkSize > 0 {
		cloned.ChunkSize = ov.chunkSize
	}
	if ov.hasMtime {
		cloned.Mtime = timestamppb.New(ov.mtime)
	}
	if cloned.GetCtime() == nil || ov.ctime.After(cloned.GetCtime().AsTime()) {
		cloned.Ctime = timestamppb.New(ov.ctime)
	}
	cloned.ContentSha256 = nil
	return cloned
}

func (u *unstableWriteState) overlayFileChunkLocked(inodeID uint64, chunkIndex uint32) (*pb.FileChunk, bool) {
	if u.inodes == nil {
		return nil, false
	}
	ov := u.inodes[inodeID]
	if ov == nil {
		return nil, false
	}
	cc, ok := ov.chunks[chunkIndex]
	if !ok {
		return nil, false
	}
	return &pb.FileChunk{
		Ino:              proto.Uint64(inodeID),
		Index:            proto.Uint32(chunkIndex),
		Sha256:           sha256Bytes(cc.Sha256),
		PackTimeUnixNano: cc.PackTimeUnixNano,
	}, true
}

func (u *unstableWriteState) applyChunksToNodeLocked(node *CachedInode) {
	if node == nil || node.Row == nil || u.inodes == nil {
		return
	}
	ov := u.inodes[node.Row.GetIno()]
	if ov == nil {
		return
	}
	node.InlineData = nil
	if node.Chunks == nil {
		node.Chunks = make(map[uint32]CachedChunk, len(ov.chunks))
	}
	for idx, cc := range ov.chunks {
		node.Chunks[idx] = cc
	}
}

func (u *unstableWriteState) applyStatsLocked(st *pb.VolumeStats) {
	if st == nil || len(u.inodes) == 0 {
		return
	}
	for _, ov := range u.inodes {
		if delta := ov.size - ov.committedSize; delta > 0 {
			st.LogicalBytes += delta
		}
	}
}

func (u *unstableWriteState) collectLiveBlobsLocked(liveBlobs map[[32]byte]struct{}) {
	for _, ov := range u.inodes {
		for _, cc := range ov.chunks {
			if cc.hasSha256() {
				liveBlobs[cc.Sha256] = struct{}{}
			}
		}
	}
	for _, entry := range u.pending {
		if entry.dropped {
			continue
		}
		for _, ch := range entry.chunks {
			liveBlobs[ch.sha256] = struct{}{}
		}
	}
}

func (u *unstableWriteState) overrideInodeMtimeLocked(inodeID uint64) {
	if u.inodes == nil {
		return
	}
	ov := u.inodes[inodeID]
	if ov == nil {
		return
	}
	ov.hasMtime = false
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
	lastIdx := -1
	for i := len(u.pending) - 1; i >= 0; i-- {
		if u.pending[i].inodeID == inodeID && !u.pending[i].dropped {
			lastIdx = i
			break
		}
	}
	if lastIdx < 0 {
		return 0, nil
	}
	return u.pending[lastIdx].token, collectPendingPackIDs(u.pending[:lastIdx+1])
}

func collectPendingPackIDs(entries []*pendingUnstableWrite) []uint64 {
	var seen map[uint64]struct{}
	var packIDs []uint64
	for _, entry := range entries {
		if entry.dropped {
			continue
		}
		for _, pid := range entry.packIDs {
			if seen == nil {
				seen = make(map[uint64]struct{}, len(entries))
			}
			if _, ok := seen[pid]; ok {
				continue
			}
			seen[pid] = struct{}{}
			packIDs = append(packIDs, pid)
		}
	}
	return packIDs
}

func (u *unstableWriteState) rebuildInodeOverlayLocked(inodeID uint64, committedSize int64) {
	var ov *unstableInodeOverlay
	for _, entry := range u.pending {
		if entry.dropped || entry.inodeID != inodeID {
			continue
		}
		if ov == nil {
			ov = &unstableInodeOverlay{
				committedSize: committedSize,
				chunks:        make(map[uint32]CachedChunk, len(entry.chunks)),
			}
		}
		if entry.size > ov.size {
			ov.size = entry.size
		}
		if entry.chunkSize > 0 {
			ov.chunkSize = entry.chunkSize
		}
		if entry.applyMtime {
			ov.mtime = entry.mtime
			ov.hasMtime = true
		}
		if entry.ctime.After(ov.ctime) {
			ov.ctime = entry.ctime
		}
		ov.pendingCount++
		for _, ch := range entry.chunks {
			ov.chunks[uint32(ch.index)] = CachedChunk{
				Sha256:           ch.sha256,
				PackTimeUnixNano: ch.packTimeUnixNano,
			}
		}
	}
	if ov == nil {
		delete(u.inodes, inodeID)
		return
	}
	if u.inodes == nil {
		u.inodes = make(map[uint64]*unstableInodeOverlay)
	}
	u.inodes[inodeID] = ov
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

// triggerBackgroundUnstableCommitLocked schedules a background commit pass under
// v.uploadWaitGroup when ready unstable writes exist. Requires v.stagingMu held.
func (v *Volume) triggerBackgroundUnstableCommitLocked() {
	if v.stagingClosed || v.uploadContext == nil {
		return
	}
	uploadCtx := v.uploadContext
	v.uploadWaitGroup.Add(1)
	go func() {
		defer v.uploadWaitGroup.Done()
		v.commitReadyUnstableWritesWithRetry(uploadCtx)
	}()
}

// recordUnstableChunkedWrite records a BLOB_DURABILITY_LOCAL chunked WriteFile
// in the uncommitted overlay without appending to v.stream yet.
func (v *Volume) recordUnstableChunkedWrite(ctx context.Context, inodeID uint64, plan *directChunkWritePlan, writtenChunks []directWrittenChunk, dataLen int64, releaseInFlight func()) (writeFileResult, error) {
	v.mu.Lock()
	if err := v.rejectMutation(); err != nil {
		v.mu.Unlock()
		return writeFileResult{}, err
	}
	if v.inodeContentGenerationLocked(inodeID) != plan.contentGen {
		v.mu.Unlock()
		return writeFileResult{}, errDirectWriteConflict
	}
	committedMsg, exists, err := v.getSQLiteRowLocked(ctx, nil, InodeTypeName, pb.InodeKey(inodeID))
	if err != nil {
		v.mu.Unlock()
		return writeFileResult{}, err
	}
	if !exists {
		v.mu.Unlock()
		return writeFileResult{}, syscall.ENOENT
	}
	committedRow := committedMsg.(*pb.Inode)
	if committedRow.GetIsDir() {
		v.mu.Unlock()
		return writeFileResult{}, fmt.Errorf("cannot write to directory: %w", syscall.EISDIR)
	}

	now := time.Now()
	ctime := now
	if existingCtime := committedRow.GetCtime(); existingCtime != nil && existingCtime.AsTime().After(ctime) {
		ctime = existingCtime.AsTime()
	}
	if existingOv := v.unstable.inodes[inodeID]; existingOv != nil && existingOv.ctime.After(ctime) {
		ctime = existingOv.ctime
	}
	var packIDs []uint64
	for _, wc := range writtenChunks {
		if wc.packID != 0 && !slices.Contains(packIDs, wc.packID) {
			packIDs = append(packIDs, wc.packID)
		}
	}

	v.unstable.nextToken++
	token := v.unstable.nextToken
	entry := &pendingUnstableWrite{
		token:      token,
		inodeID:    inodeID,
		packIDs:    packIDs,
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
	ov := v.unstable.inodes[inodeID]
	if ov == nil {
		ov = &unstableInodeOverlay{
			committedSize: committedRow.GetSize(),
			chunks:        make(map[uint32]CachedChunk, len(writtenChunks)),
		}
		v.unstable.inodes[inodeID] = ov
	}
	if plan.calculatedSize > ov.size {
		ov.size = plan.calculatedSize
	}
	ov.chunkSize = uint32(plan.chunkSize)
	ov.mtime = now
	ov.ctime = ctime
	ov.hasMtime = true
	ov.pendingCount++
	for _, wc := range writtenChunks {
		ov.chunks[uint32(wc.index)] = CachedChunk{
			Sha256:           wc.sha256,
			PackTimeUnixNano: wc.packTimeUnixNano,
		}
	}
	v.bumpInodeContentGenerationLocked(inodeID)

	attr := v.toEntryAttr(committedRow, "", "")
	durableToken := v.durableWriteToken.Load()

	v.stagingMu.Lock()
	if releaseInFlight != nil {
		releaseInFlight()
	}
	if v.arePackIDsUploadedLocked(packIDs) {
		v.triggerBackgroundUnstableCommitLocked()
	}
	v.stagingMu.Unlock()
	v.mu.Unlock()

	if v.broadcaster != nil && attr != nil {
		v.broadcaster.Broadcast(v.volumeID, &pb.WatchVolumeResponse{
			EventType: pb.WatchEventType_EVENT_MODIFIED,
			Inode:     inodeID,
			Attr:      attr,
		})
	}
	return writeFileResult{
		bytesWritten:      dataLen,
		newSize:           plan.calculatedSize,
		modTime:           now,
		writeVerifier:     v.writeVerifier,
		writeToken:        token,
		durableWriteToken: durableToken,
	}, nil
}

// arePackIDsUploadedLocked reports whether all packIDs have finished uploading.
// Requires v.stagingMu held.
func (v *Volume) arePackIDsUploadedLocked(packIDs []uint64) bool {
	for _, pid := range packIDs {
		if _, ok := v.uploadedPackIDs[pid]; !ok {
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
		// Finish confirming any previously committed batch whose WAL durability
		// wait was interrupted by an earlier caller's context cancellation.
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

type coalescedInodeWrite struct {
	inodeID    uint64
	chunks     map[uint32]directWrittenChunk
	size       int64
	chunkSize  uint32
	mtime      time.Time
	ctime      time.Time
	applyMtime bool
	count      int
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

	v.stagingMu.Lock()
	if v.stagingClosed {
		v.stagingMu.Unlock()
		return 0, 0, false, ErrVolumeStopping
	}
	readyCount := 0
	for _, entry := range v.unstable.pending {
		if !entry.dropped && !v.arePackIDsUploadedLocked(entry.packIDs) {
			break
		}
		readyCount++
	}
	v.stagingMu.Unlock()
	if readyCount == 0 {
		return 0, 0, false, nil
	}

	batch := v.unstable.pending[:readyCount]
	maxToken := batch[readyCount-1].token

	byInode := make(map[uint64]*coalescedInodeWrite)
	var inodeIDs []uint64
	for _, entry := range batch {
		if entry.dropped {
			continue
		}
		cw := byInode[entry.inodeID]
		if cw == nil {
			cw = &coalescedInodeWrite{
				inodeID: entry.inodeID,
				chunks:  make(map[uint32]directWrittenChunk, len(entry.chunks)),
			}
			byInode[entry.inodeID] = cw
			inodeIDs = append(inodeIDs, entry.inodeID)
		}
		if entry.size > cw.size {
			cw.size = entry.size
		}
		if entry.chunkSize > 0 {
			cw.chunkSize = entry.chunkSize
		}
		if entry.applyMtime {
			cw.mtime = entry.mtime
			cw.applyMtime = true
		}
		if entry.ctime.After(cw.ctime) {
			cw.ctime = entry.ctime
		}
		cw.count++
		for _, ch := range entry.chunks {
			cw.chunks[uint32(ch.index)] = ch
		}
	}

	if len(inodeIDs) == 0 {
		v.popCommittedUnstableLocked(readyCount, nil)
		return 0, maxToken, true, nil
	}

	slices.Sort(inodeIDs)
	if err := v.checkBackpressureLocked(ctx); err != nil {
		return 0, 0, false, err
	}

	tx := v.beginTxLocked("WriteFileBatch")

	// Reads phase: read all target inodes and written chunk keys before any writes.
	committedRows := make(map[uint64]*pb.Inode, len(inodeIDs))
	chunkIndicesByInode := make(map[uint64][]uint32, len(inodeIDs))
	for _, ino := range inodeIDs {
		row, err := v.getInodeRowLocked(ctx, tx, ino)
		if errors.Is(err, syscall.ENOENT) {
			continue
		}
		if err != nil {
			return 0, 0, false, err
		}
		if row.GetIsDir() {
			continue
		}
		committedRows[ino] = row
		cw := byInode[ino]
		indices := make([]uint32, 0, len(cw.chunks))
		for idx := range cw.chunks {
			indices = append(indices, idx)
		}
		slices.Sort(indices)
		chunkIndicesByInode[ino] = indices
		for _, idx := range indices {
			if _, _, err := v.getFileChunkLocked(ctx, tx, ino, idx); err != nil {
				return 0, 0, false, err
			}
		}
	}

	if len(committedRows) == 0 {
		v.popCommittedUnstableLocked(readyCount, nil)
		return 0, maxToken, true, nil
	}

	// Writes phase: apply coalesced FileChunk inserts and Inode updates.
	committedSizes := make(map[uint64]int64, len(committedRows))
	for _, ino := range inodeIDs {
		row := committedRows[ino]
		if row == nil {
			continue
		}
		cw := byInode[ino]
		for _, idx := range chunkIndicesByInode[ino] {
			wc := cw.chunks[idx]
			if _, err := tx.Insert(ctx, &pb.FileChunk{
				Ino:              proto.Uint64(ino),
				Index:            proto.Uint32(idx),
				Sha256:           sha256Bytes(wc.sha256),
				PackTimeUnixNano: wc.packTimeUnixNano,
			}); err != nil {
				return 0, 0, false, fmt.Errorf("failed to log FileChunk: %w", err)
			}
		}
		updated := proto.CloneOf(row)
		if cw.chunkSize > 0 {
			updated.ChunkSize = cw.chunkSize
		}
		if cw.size > updated.GetSize() {
			updated.Size = cw.size
		}
		if cw.applyMtime {
			updated.Mtime = timestamppb.New(cw.mtime)
		}
		if updated.GetCtime() == nil || cw.ctime.After(updated.GetCtime().AsTime()) {
			updated.Ctime = timestamppb.New(cw.ctime)
		}
		updated.ContentSha256 = nil
		if _, err := tx.Update(ctx, updated); err != nil {
			return 0, 0, false, fmt.Errorf("failed to log Inode update: %w", err)
		}
		committedSizes[ino] = updated.GetSize()
	}

	commitSeq, err := v.commitTxLocked(ctx, tx)
	if err != nil {
		return 0, 0, false, fmt.Errorf("failed to commit unstable write batch: %w", err)
	}
	v.popCommittedUnstableLocked(readyCount, committedSizes)
	return commitSeq, maxToken, true, nil
}

func (v *Volume) popCommittedUnstableLocked(count int, committedSizes map[uint64]int64) {
	popped := v.unstable.pending[:count]
	affected := make(map[uint64]int)
	for _, entry := range popped {
		if !entry.dropped {
			affected[entry.inodeID]++
		}
	}
	remaining := copy(v.unstable.pending, v.unstable.pending[count:])
	clear(v.unstable.pending[remaining:])
	v.unstable.pending = v.unstable.pending[:remaining]
	v.unstable.pendingCount.Store(int64(len(v.unstable.pending)))

	for ino, poppedCount := range affected {
		ov := v.unstable.inodes[ino]
		if ov == nil {
			continue
		}
		ov.pendingCount -= poppedCount
		if ov.pendingCount <= 0 {
			delete(v.unstable.inodes, ino)
			continue
		}
		committedSize := ov.committedSize
		if sz, ok := committedSizes[ino]; ok {
			committedSize = sz
		}
		v.unstable.rebuildInodeOverlayLocked(ino, committedSize)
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
	for _, pid := range packIDs {
		if _, uploaded := v.uploadedPackIDs[pid]; uploaded {
			continue
		}
		info, ok := v.packs[pid]
		if !ok || info == nil || info.state == packUploaded {
			continue
		}
		if info.state == packNotStarted {
			v.startPackUploadLocked(pid, pb.BlobDurability_BLOB_DURABILITY_LOCAL)
		}
		waitPackIDs = append(waitPackIDs, pid)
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
