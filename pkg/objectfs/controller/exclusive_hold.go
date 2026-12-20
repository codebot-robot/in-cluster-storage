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
	"fmt"
	"sync"
	"time"

	pb "github.com/gke-labs/in-cluster-storage/pkg/api/objectfs/v1alpha1"
	"github.com/gke-labs/in-cluster-storage/pkg/sds"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	// ExclusiveHoldTypeName is the SDS type name for the singleton per-volume exclusive hold row.
	ExclusiveHoldTypeName = "objectfs.v1alpha1.ExclusiveHold"

	defaultExclusiveLeaseTTL = 30 * time.Second
)

// exclusiveHoldState tracks the durable generation and live lease state for a volume's
// exclusive-local hold.
// Lock order: Volume.mu must always be acquired before exclusiveHoldState.mu when both are held.
type exclusiveHoldState struct {
	mu          sync.RWMutex
	generation  uint64
	held        bool
	nodeID      string
	mountID     string
	acquiredAt  time.Time
	leaseExpiry time.Time
}

func (s *exclusiveHoldState) toProtoLocked(volumeID string) *pb.ExclusiveHold {
	if !s.held {
		return nil
	}
	hold := &pb.ExclusiveHold{
		VolumeId:    volumeID,
		NodeId:      s.nodeID,
		MountId:     s.mountID,
		LeaseExpiry: timestamppb.New(s.leaseExpiry),
		Generation:  s.generation,
	}
	if !s.acquiredAt.IsZero() {
		hold.AcquiredAt = timestamppb.New(s.acquiredAt)
	}
	return hold
}

func (s *exclusiveHoldState) clearHolderLocked() {
	s.held = false
	s.nodeID = ""
	s.mountID = ""
	s.acquiredAt = time.Time{}
	s.leaseExpiry = time.Time{}
}

func (s *exclusiveHoldState) resetLocked() {
	s.generation = 0
	s.clearHolderLocked()
}

// tryResolveInMemoryLocked handles the cases that do not require a durable SDS write:
// extending an active lease in memory or rejecting a conflicting caller.
// It returns resolved=false when a new durable hold generation must be persisted.
func (s *exclusiveHoldState) tryResolveInMemoryLocked(
	volumeID, nodeID, mountID string,
	now time.Time,
	leaseTTL time.Duration,
	isRenew bool,
) (*pb.ExclusiveHold, error, bool) {
	if !s.held {
		return nil, nil, false
	}
	sameHolder := s.nodeID == nodeID && s.mountID == mountID
	liveLease := now.Before(s.leaseExpiry)

	if sameHolder && (isRenew || liveLease) {
		s.leaseExpiry = now.Add(leaseTTL)
		return s.toProtoLocked(volumeID), nil, true
	}
	if !liveLease {
		return nil, nil, false
	}
	if isRenew {
		return nil, status.Errorf(codes.FailedPrecondition,
			"cannot renew hold for volume %s: held by node %s (mount %s) until %s",
			volumeID, s.nodeID, s.mountID, s.leaseExpiry.Format(time.RFC3339)), true
	}
	return nil, status.Errorf(codes.Aborted,
		"volume %s is held by node %s (mount %s) until %s",
		volumeID, s.nodeID, s.mountID, s.leaseExpiry.Format(time.RFC3339)), true
}

func (v *Volume) exclusiveLeaseTTLOrDefault() time.Duration {
	if v.exclusiveLeaseTTL > 0 {
		return v.exclusiveLeaseTTL
	}
	return defaultExclusiveLeaseTTL
}

// AcquireExclusive acquires an exclusive-local hold on the volume for (nodeID, mountID),
// incrementing and durably persisting the hold generation whenever a new hold is acquired
// or taken over after lease expiry. Idempotent re-acquire by the active holder extends
// the in-memory lease without changing the generation.
func (v *Volume) AcquireExclusive(ctx context.Context, nodeID, mountID string) (*pb.ExclusiveHold, error) {
	return v.acquireOrRenewExclusive(ctx, "AcquireExclusive", nodeID, mountID, false)
}

// RenewExclusive renews the lease for the current holder in memory, or establishes a new
// durable hold generation when no active hold exists or the previous holder's lease has expired.
func (v *Volume) RenewExclusive(ctx context.Context, nodeID, mountID string) (*pb.ExclusiveHold, error) {
	return v.acquireOrRenewExclusive(ctx, "RenewExclusive", nodeID, mountID, true)
}

func (v *Volume) acquireOrRenewExclusive(
	ctx context.Context,
	operationName, nodeID, mountID string,
	isRenew bool,
) (*pb.ExclusiveHold, error) {
	leaseTTL := v.exclusiveLeaseTTLOrDefault()

	// Fast path: extend lease in memory or reject conflict without taking the volume write lock.
	v.mu.RLock()
	v.exclusiveHold.mu.Lock()
	hold, err, resolved := v.exclusiveHold.tryResolveInMemoryLocked(v.volumeID, nodeID, mountID, time.Now(), leaseTTL, isRenew)
	v.exclusiveHold.mu.Unlock()
	v.mu.RUnlock()
	if resolved {
		return hold, err
	}

	if err := v.rejectMutation(); err != nil {
		return nil, err
	}

	v.mu.Lock()
	now := time.Now()
	v.exclusiveHold.mu.Lock()
	hold, err, resolved = v.exclusiveHold.tryResolveInMemoryLocked(v.volumeID, nodeID, mountID, now, leaseTTL, isRenew)
	if resolved {
		v.exclusiveHold.mu.Unlock()
		v.mu.Unlock()
		return hold, err
	}
	nextGeneration := v.exclusiveHold.generation + 1
	v.exclusiveHold.mu.Unlock()

	row := &pb.ExclusiveHold{
		VolumeId:   v.volumeID,
		NodeId:     nodeID,
		MountId:    mountID,
		AcquiredAt: timestamppb.New(now),
		Generation: nextGeneration,
	}
	waitForDurability, err := v.persistExclusiveHoldLocked(ctx, operationName, row)
	if err != nil {
		v.mu.Unlock()
		return nil, err
	}

	v.exclusiveHold.mu.Lock()
	v.exclusiveHold.generation = nextGeneration
	v.exclusiveHold.held = true
	v.exclusiveHold.nodeID = nodeID
	v.exclusiveHold.mountID = mountID
	v.exclusiveHold.acquiredAt = now
	v.exclusiveHold.leaseExpiry = now.Add(leaseTTL)
	hold = v.exclusiveHold.toProtoLocked(v.volumeID)
	v.exclusiveHold.mu.Unlock()
	v.mu.Unlock()

	if waitForDurability != nil {
		if err := waitForDurability(ctx); err != nil {
			return nil, err
		}
	}
	return hold, nil
}

// ReleaseExclusive clears the active hold if owned by (nodeID, mountID) or expired,
// durably preserving the volume's monotonic generation counter.
func (v *Volume) ReleaseExclusive(ctx context.Context, nodeID, mountID string) error {
	canRelease := func(now time.Time) bool {
		if !v.exclusiveHold.held {
			return false
		}
		if v.exclusiveHold.nodeID == nodeID && (mountID == "" || v.exclusiveHold.mountID == mountID) {
			return true
		}
		return now.After(v.exclusiveHold.leaseExpiry)
	}

	v.mu.RLock()
	v.exclusiveHold.mu.RLock()
	shouldRelease := canRelease(time.Now())
	v.exclusiveHold.mu.RUnlock()
	v.mu.RUnlock()
	if !shouldRelease {
		return nil
	}

	if err := v.rejectMutation(); err != nil {
		return err
	}

	v.mu.Lock()
	v.exclusiveHold.mu.RLock()
	if !canRelease(time.Now()) {
		v.exclusiveHold.mu.RUnlock()
		v.mu.Unlock()
		return nil
	}
	generation := v.exclusiveHold.generation
	v.exclusiveHold.mu.RUnlock()

	row := &pb.ExclusiveHold{
		VolumeId:   v.volumeID,
		Generation: generation,
	}
	waitForDurability, err := v.persistExclusiveHoldLocked(ctx, "ReleaseExclusive", row)
	if err != nil {
		v.mu.Unlock()
		return err
	}

	v.exclusiveHold.mu.Lock()
	v.exclusiveHold.clearHolderLocked()
	v.exclusiveHold.mu.Unlock()
	v.mu.Unlock()

	if waitForDurability != nil {
		return waitForDurability(ctx)
	}
	return nil
}

// GetExclusiveHold returns the active exclusive-local hold for this volume,
// or nil if no hold is active or the lease has expired.
func (v *Volume) GetExclusiveHold() *pb.ExclusiveHold {
	v.exclusiveHold.mu.RLock()
	defer v.exclusiveHold.mu.RUnlock()
	if !v.exclusiveHold.held || time.Now().After(v.exclusiveHold.leaseExpiry) {
		return nil
	}
	return v.exclusiveHold.toProtoLocked(v.volumeID)
}

// persistExclusiveHoldLocked writes the singleton ExclusiveHold row into the volume's
// SDS metadata stream and returns a wait callback for WAL durability.
// Requires v.mu held for writing.
func (v *Volume) persistExclusiveHoldLocked(ctx context.Context, operationName string, row *pb.ExclusiveHold) (func(context.Context) error, error) {
	tx := v.beginTxLocked(operationName)
	key := pb.ExclusiveHoldKey(v.volumeID)
	_, exists, err := v.getSQLiteRowLocked(ctx, tx, ExclusiveHoldTypeName, key)
	if err != nil {
		return nil, fmt.Errorf("failed to read exclusive hold row: %w", err)
	}
	if exists {
		if _, err := tx.Update(ctx, row); err != nil {
			return nil, fmt.Errorf("failed to update exclusive hold row: %w", err)
		}
	} else {
		if _, err := tx.Insert(ctx, row); err != nil {
			return nil, fmt.Errorf("failed to insert exclusive hold row: %w", err)
		}
	}
	commitSequence, err := v.commitTxLocked(ctx, tx)
	if err != nil {
		return nil, fmt.Errorf("failed to commit exclusive hold transaction: %w", err)
	}
	return v.makeWaitFn(commitSequence, v.effective.walDurability), nil
}

func (v *Volume) readExclusiveHoldRowLocked(ctx context.Context) (*pb.ExclusiveHold, error) {
	if v.metadataView == nil {
		return nil, nil
	}
	message, ok, err := v.getSQLiteRowLocked(ctx, nil, ExclusiveHoldTypeName, pb.ExclusiveHoldKey(v.volumeID))
	if err != nil {
		return nil, fmt.Errorf("failed to read exclusive hold state: %w", err)
	}
	if !ok || message == nil {
		return nil, nil
	}
	row, ok := message.(*pb.ExclusiveHold)
	if !ok {
		return nil, fmt.Errorf("unexpected exclusive hold row type %T", message)
	}
	return proto.CloneOf(row), nil
}

// loadExclusiveHoldLocked populates the volume's in-memory exclusive hold state from
// the persisted SDS row. When a hold is active on open, it receives one full lease
// window from now so the existing holder can renew before any takeover.
func (v *Volume) loadExclusiveHoldLocked(ctx context.Context) error {
	row, err := v.readExclusiveHoldRowLocked(ctx)
	if err != nil {
		return err
	}

	v.exclusiveHold.mu.Lock()
	defer v.exclusiveHold.mu.Unlock()

	if row == nil {
		v.exclusiveHold.resetLocked()
		return nil
	}
	v.exclusiveHold.generation = row.GetGeneration()
	if row.GetNodeId() == "" {
		v.exclusiveHold.clearHolderLocked()
		return nil
	}
	v.exclusiveHold.held = true
	v.exclusiveHold.nodeID = row.GetNodeId()
	v.exclusiveHold.mountID = row.GetMountId()
	if row.GetAcquiredAt() != nil {
		v.exclusiveHold.acquiredAt = row.GetAcquiredAt().AsTime()
	} else {
		v.exclusiveHold.acquiredAt = time.Time{}
	}
	v.exclusiveHold.leaseExpiry = time.Now().Add(v.exclusiveLeaseTTLOrDefault())
	return nil
}

// preserveExclusiveHoldInIndexLocked copies preservedHold into restoredIndex so
// RestoreSnapshot never rewinds the hold generation or resurrects an older holder.
func (v *Volume) preserveExclusiveHoldInIndexLocked(ctx context.Context, restoredIndex sds.LocalIndex, sequence uint64, preservedHold *pb.ExclusiveHold) error {
	if preservedHold == nil {
		return nil
	}
	definition, _, ok := restoredIndex.Registry().LookupByName(ExclusiveHoldTypeName)
	if !ok || definition == nil {
		return nil
	}
	holdClone := proto.CloneOf(preservedHold)
	keyBytes, valueBytes, err := sds.SplitKeyAndNonKey(holdClone, definition.GetKeyFields())
	if err != nil {
		return fmt.Errorf("failed to split exclusive hold row: %w", err)
	}
	holdKey := sds.NewKeyFromBytes(keyBytes)
	_, exists, err := restoredIndex.Get(ctx, ExclusiveHoldTypeName, holdKey)
	if err != nil {
		return fmt.Errorf("failed to read exclusive hold row from restored index: %w", err)
	}
	operation := sds.OpCreate
	if exists {
		operation = sds.OpUpdate
	}
	if err := restoredIndex.ApplyBatch(ctx, []sds.Change{{
		Seq:      sequence,
		TypeName: ExclusiveHoldTypeName,
		TypeID:   definition.GetId(),
		Op:       operation,
		Key:      holdKey,
		RawKey:   keyBytes,
		RawVal:   valueBytes,
		Row:      holdClone,
	}}); err != nil {
		return fmt.Errorf("failed to preserve exclusive hold in restored index: %w", err)
	}
	return nil
}

// clearExclusiveHoldRowsLocked removes any ExclusiveHold rows inherited from a source
// volume's snapshot when initializing a new volume via InitFromSnapshot.
func (v *Volume) clearExclusiveHoldRowsLocked(ctx context.Context, index sds.LocalIndex) error {
	if index == nil {
		return nil
	}
	definition, _, ok := index.Registry().LookupByName(ExclusiveHoldTypeName)
	if !ok || definition == nil {
		return nil
	}
	var deletions []sds.Change
	for message, err := range index.Scan(ctx, ExclusiveHoldTypeName, nil) {
		if err != nil {
			return fmt.Errorf("failed to scan exclusive hold rows during snapshot init: %w", err)
		}
		keyBytes, _, err := sds.SplitKeyAndNonKey(message, definition.GetKeyFields())
		if err != nil {
			return fmt.Errorf("failed to split exclusive hold key during snapshot init: %w", err)
		}
		deletions = append(deletions, sds.Change{
			Seq:      0,
			TypeID:   definition.GetId(),
			TypeName: ExclusiveHoldTypeName,
			Op:       sds.OpDelete,
			Key:      sds.NewKeyFromBytes(keyBytes),
			RawKey:   keyBytes,
		})
	}
	if len(deletions) == 0 {
		return nil
	}
	if err := index.ApplyBatch(ctx, deletions); err != nil {
		return fmt.Errorf("failed to clear exclusive hold rows during snapshot init: %w", err)
	}
	return nil
}
