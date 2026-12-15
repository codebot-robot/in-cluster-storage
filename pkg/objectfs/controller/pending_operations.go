// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package controller

import "context"

type pendingOperation struct {
	inodeID                uint64
	predecessor, successor *pendingOperation
	abandoned              bool
	done                   chan struct{}
}

func (p *pendingOperation) wait(ctx context.Context) error {
	if p == nil {
		return nil
	}
	select {
	case <-p.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// pendingOperations tracks in-flight operations ordered per inode under stagingMu.
type pendingOperations struct {
	tails map[uint64]*pendingOperation
}

func (g *pendingOperations) registerLocked(inodeID uint64) *pendingOperation {
	if g.tails == nil {
		g.tails = make(map[uint64]*pendingOperation)
	}
	predecessor := g.tails[inodeID]
	operation := &pendingOperation{inodeID: inodeID, predecessor: predecessor, done: make(chan struct{})}
	if predecessor != nil {
		predecessor.successor = operation
	}
	g.tails[inodeID] = operation
	return operation
}

func (g *pendingOperations) completeLocked(operation *pendingOperation) {
	for operation != nil {
		if g.tails[operation.inodeID] == operation {
			delete(g.tails, operation.inodeID)
		}
		close(operation.done)
		next := operation.successor
		operation.successor = nil
		if next == nil {
			return
		}
		next.predecessor = nil
		if !next.abandoned {
			return
		}
		operation = next
	}
}

// abandonLocked marks a stopped waiter as a no-op that completes once its
// predecessor does, preserving order for operations queued behind it.
func (g *pendingOperations) abandonLocked(operation *pendingOperation) {
	operation.abandoned = true
	if operation.predecessor == nil {
		g.completeLocked(operation)
	}
}

func (v *Volume) hasPendingInodeDataLocked(inodeID uint64) bool {
	if v.stagedFiles[inodeID].chunkCount() > 0 {
		return true
	}
	if v.currentSync != nil {
		_, inFlight := v.currentSync.syncingInodes[inodeID]
		return inFlight
	}
	return false
}

func (v *Volume) beginPendingInodeOperation(ctx context.Context, inodeID uint64) (*pendingOperation, error) {
	v.stagingMu.Lock()
	if err := v.rejectMutationLocked(); err != nil {
		v.stagingMu.Unlock()
		return nil, err
	}
	if !v.hasPendingInodeDataLocked(inodeID) && v.pending.tails[inodeID] == nil {
		v.stagingMu.Unlock()
		return nil, nil
	}
	operation := v.pending.registerLocked(inodeID)
	predecessor := operation.predecessor
	v.stagingMu.Unlock()

	err := predecessor.wait(ctx)
	if err == nil {
		_, err = v.drainPendingInode(ctx, inodeID)
	}
	if err != nil {
		v.stagingMu.Lock()
		v.pending.abandonLocked(operation)
		v.stagingMu.Unlock()
		return nil, err
	}
	return operation, nil
}
