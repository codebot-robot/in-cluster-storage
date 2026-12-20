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

func (s *exclusiveHoldState) resetLocked() {
	s.generation = 0
	s.held = false
	s.nodeID = ""
	s.mountID = ""
	s.acquiredAt = time.Time{}
	s.leaseExpiry = time.Time{}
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
	ttl := v.exclusiveLeaseTTLOrDefault()

	// Fast path: live hold already exists (idempotent extension or conflict).
	v.mu.RLock()
	now := time.Now()
	v.exclusiveHold.mu.Lock()
	if v.exclusiveHold.held && now.Before(v.exclusiveHold.leaseExpiry) {
		if v.exclusiveHold.nodeID == nodeID && v.exclusiveHold.mountID == mountID {
			v.exclusiveHold.leaseExpiry = now.Add(ttl)
			hold := v.exclusiveHold.toProtoLocked(v.volumeID)
			v.exclusiveHold.mu.Unlock()
			v.mu.RUnlock()
			return hold, nil
		}
		conflict := status.Errorf(codes.Aborted, "volume %s is held by node %s (mount %s) until %s",
			v.volumeID, v.exclusiveHold.nodeID, v.exclusiveHold.mountID, v.exclusiveHold.leaseExpiry.Format(time.RFC3339))
		v.exclusiveHold.mu.Unlock()
		v.mu.RUnlock()
		return nil, conflict
	}
	v.exclusiveHold.mu.Unlock()
	v.mu.RUnlock()

	if err := v.rejectMutation(); err != nil {
		return nil, err
	}

	v.mu.Lock()
	now = time.Now()
	v.exclusiveHold.mu.Lock()
	if v.exclusiveHold.held && now.Before(v.exclusiveHold.leaseExpiry) {
		if v.exclusiveHold.nodeID == nodeID && v.exclusiveHold.mountID == mountID {
			v.exclusiveHold.leaseExpiry = now.Add(ttl)
			hold := v.exclusiveHold.toProtoLocked(v.volumeID)
			v.exclusiveHold.mu.Unlock()
			v.mu.Unlock()
			return hold, nil
		}
		conflict := status.Errorf(codes.Aborted, "volume %s is held by node %s (mount %s) until %s",
			v.volumeID, v.exclusiveHold.nodeID, v.exclusiveHold.mountID, v.exclusiveHold.leaseExpiry.Format(time.RFC3339))
		v.exclusiveHold.mu.Unlock()
		v.mu.Unlock()
		return nil, conflict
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
	commitSeq, err := v.persistExclusiveHoldLocked(ctx, "AcquireExclusive", row)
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
	v.exclusiveHold.leaseExpiry = now.Add(ttl)
	hold := v.exclusiveHold.toProtoLocked(v.volumeID)
	v.exclusiveHold.mu.Unlock()

	waitFn := v.makeWaitFn(commitSeq, v.effective.walDurability)
	v.mu.Unlock()

	if waitFn != nil {
		if err := waitFn(ctx); err != nil {
			return nil, err
		}
	}
	return hold, nil
}

// RenewExclusive renews the lease for the current holder in memory, or establishes a new
// durable hold generation when no active hold exists or the previous holder's lease has expired.
func (v *Volume) RenewExclusive(ctx context.Context, nodeID, mountID string) (*pb.ExclusiveHold, error) {
	ttl := v.exclusiveLeaseTTLOrDefault()

	// Fast path: renew for current holder or reject while another holder's lease is live.
	v.mu.RLock()
	now := time.Now()
	v.exclusiveHold.mu.Lock()
	if v.exclusiveHold.held {
		if v.exclusiveHold.nodeID == nodeID && v.exclusiveHold.mountID == mountID {
			v.exclusiveHold.leaseExpiry = now.Add(ttl)
			hold := v.exclusiveHold.toProtoLocked(v.volumeID)
			v.exclusiveHold.mu.Unlock()
			v.mu.RUnlock()
			return hold, nil
		}
		if now.Before(v.exclusiveHold.leaseExpiry) {
			conflict := status.Errorf(codes.FailedPrecondition, "cannot renew hold for volume %s: held by node %s (mount %s) until %s",
				v.volumeID, v.exclusiveHold.nodeID, v.exclusiveHold.mountID, v.exclusiveHold.leaseExpiry.Format(time.RFC3339))
			v.exclusiveHold.mu.Unlock()
			v.mu.RUnlock()
			return nil, conflict
		}
	}
	v.exclusiveHold.mu.Unlock()
	v.mu.RUnlock()

	if err := v.rejectMutation(); err != nil {
		return nil, err
	}

	v.mu.Lock()
	now = time.Now()
	v.exclusiveHold.mu.Lock()
	if v.exclusiveHold.held {
		if v.exclusiveHold.nodeID == nodeID && v.exclusiveHold.mountID == mountID {
			v.exclusiveHold.leaseExpiry = now.Add(ttl)
			hold := v.exclusiveHold.toProtoLocked(v.volumeID)
			v.exclusiveHold.mu.Unlock()
			v.mu.Unlock()
			return hold, nil
		}
		if now.Before(v.exclusiveHold.leaseExpiry) {
			conflict := status.Errorf(codes.FailedPrecondition, "cannot renew hold for volume %s: held by node %s (mount %s) until %s",
				v.volumeID, v.exclusiveHold.nodeID, v.exclusiveHold.mountID, v.exclusiveHold.leaseExpiry.Format(time.RFC3339))
			v.exclusiveHold.mu.Unlock()
			v.mu.Unlock()
			return nil, conflict
		}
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
	commitSeq, err := v.persistExclusiveHoldLocked(ctx, "RenewExclusive", row)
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
	v.exclusiveHold.leaseExpiry = now.Add(ttl)
	hold := v.exclusiveHold.toProtoLocked(v.volumeID)
	v.exclusiveHold.mu.Unlock()

	waitFn := v.makeWaitFn(commitSeq, v.effective.walDurability)
	v.mu.Unlock()

	if waitFn != nil {
		if err := waitFn(ctx); err != nil {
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
	now := time.Now()
	v.exclusiveHold.mu.RLock()
	shouldRelease := canRelease(now)
	v.exclusiveHold.mu.RUnlock()
	v.mu.RUnlock()
	if !shouldRelease {
		return nil
	}

	if err := v.rejectMutation(); err != nil {
		return err
	}

	v.mu.Lock()
	now = time.Now()
	v.exclusiveHold.mu.RLock()
	if !canRelease(now) {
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
	commitSeq, err := v.persistExclusiveHoldLocked(ctx, "ReleaseExclusive", row)
	if err != nil {
		v.mu.Unlock()
		return err
	}

	v.exclusiveHold.mu.Lock()
	v.exclusiveHold.held = false
	v.exclusiveHold.nodeID = ""
	v.exclusiveHold.mountID = ""
	v.exclusiveHold.acquiredAt = time.Time{}
	v.exclusiveHold.leaseExpiry = time.Time{}
	v.exclusiveHold.mu.Unlock()

	waitFn := v.makeWaitFn(commitSeq, v.effective.walDurability)
	v.mu.Unlock()

	if waitFn != nil {
		if err := waitFn(ctx); err != nil {
			return err
		}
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
// SDS metadata stream. Requires v.mu held for writing.
func (v *Volume) persistExclusiveHoldLocked(ctx context.Context, opName string, row *pb.ExclusiveHold) (uint64, error) {
	tx := v.beginTxLocked(opName)
	key := pb.ExclusiveHoldKey(v.volumeID)
	_, exists, err := v.getSQLiteRowLocked(ctx, tx, ExclusiveHoldTypeName, key)
	if err != nil {
		return 0, fmt.Errorf("failed to read exclusive hold row: %w", err)
	}
	if exists {
		if _, err := tx.Update(ctx, row); err != nil {
			return 0, fmt.Errorf("failed to update exclusive hold row: %w", err)
		}
	} else {
		if _, err := tx.Insert(ctx, row); err != nil {
			return 0, fmt.Errorf("failed to insert exclusive hold row: %w", err)
		}
	}
	commitSeq, err := v.commitTxLocked(ctx, tx)
	if err != nil {
		return 0, fmt.Errorf("failed to commit exclusive hold transaction: %w", err)
	}
	return commitSeq, nil
}

// readExclusiveHoldRowLocked reads the persisted ExclusiveHold row from the volume's
// metadata view, returning nil if no row exists. Requires v.mu held.
func (v *Volume) readExclusiveHoldRowLocked(ctx context.Context) (*pb.ExclusiveHold, error) {
	if v.metadataView == nil {
		return nil, nil
	}
	msg, ok, err := v.getSQLiteRowLocked(ctx, nil, ExclusiveHoldTypeName, pb.ExclusiveHoldKey(v.volumeID))
	if err != nil {
		return nil, fmt.Errorf("failed to read exclusive hold state: %w", err)
	}
	if !ok || msg == nil {
		return nil, nil
	}
	row, ok := msg.(*pb.ExclusiveHold)
	if !ok {
		return nil, fmt.Errorf("unexpected exclusive hold row type %T", msg)
	}
	return proto.CloneOf(row), nil
}

// loadExclusiveHoldLocked populates the volume's in-memory exclusive hold state from
// the persisted SDS row. When a hold is active on open, it receives one full lease
// window from now so the existing holder can renew before any takeover.
// Requires v.mu held for writing.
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
	if row.GetNodeId() != "" {
		v.exclusiveHold.held = true
		v.exclusiveHold.nodeID = row.GetNodeId()
		v.exclusiveHold.mountID = row.GetMountId()
		if row.GetAcquiredAt() != nil {
			v.exclusiveHold.acquiredAt = row.GetAcquiredAt().AsTime()
		} else {
			v.exclusiveHold.acquiredAt = time.Time{}
		}
		v.exclusiveHold.leaseExpiry = time.Now().Add(v.exclusiveLeaseTTLOrDefault())
	} else {
		v.exclusiveHold.held = false
		v.exclusiveHold.nodeID = ""
		v.exclusiveHold.mountID = ""
		v.exclusiveHold.acquiredAt = time.Time{}
		v.exclusiveHold.leaseExpiry = time.Time{}
	}
	return nil
}

// clearExclusiveHoldRowsLocked removes any ExclusiveHold rows inherited from a source
// volume's snapshot when initializing a new volume via InitFromSnapshot.
// Requires v.mu held for writing.
func (v *Volume) clearExclusiveHoldRowsLocked(ctx context.Context, index sds.LocalIndex) error {
	if index == nil {
		return nil
	}
	def, _, ok := index.Registry().LookupByName(ExclusiveHoldTypeName)
	if !ok || def == nil {
		return nil
	}
	var deletions []sds.Change
	for msg, err := range index.Scan(ctx, ExclusiveHoldTypeName, nil) {
		if err != nil {
			return fmt.Errorf("failed to scan exclusive hold rows during snapshot init: %w", err)
		}
		keyBytes, _, err := sds.SplitKeyAndNonKey(msg, def.GetKeyFields())
		if err != nil {
			return fmt.Errorf("failed to split exclusive hold key during snapshot init: %w", err)
		}
		deletions = append(deletions, sds.Change{
			Seq:      0,
			TypeID:   def.GetId(),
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
