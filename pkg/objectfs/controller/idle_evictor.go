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
	"errors"
	"time"

	pb "github.com/gke-labs/in-cluster-storage/pkg/api/objectfs/v1alpha1"
	"github.com/gke-labs/in-cluster-storage/pkg/scoped"
	walclient "github.com/gke-labs/in-cluster-storage/pkg/wal/client"
)

func idleEvictionScanInterval(idleTimeout time.Duration) time.Duration {
	return min(max(idleTimeout/4, 10*time.Millisecond), time.Minute)
}

func (s *Server) evictIdleVolumes(ctx context.Context) error {
	idleTimeout := s.volumeIdleTimeout
	if idleTimeout <= 0 {
		return nil
	}
	ticker := time.NewTicker(idleEvictionScanInterval(idleTimeout))
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			s.evictIdleVolumesPass(ctx)
		}
	}
}

func (s *Server) evictIdleVolumesPass(ctx context.Context) {
	if s.volumeIdleTimeout <= 0 {
		return
	}
	for _, volume := range s.loadedVolumes() {
		if ctx.Err() != nil {
			return
		}
		s.tryEvictIdleVolume(ctx, volume)
	}
}

// skipIdleEviction reports whether volume is currently ineligible for idle
// eviction (active WatchVolume subscribers, in-progress snapshot restore,
// unsynced staged writes, or an active/unverifiable exclusive lease).
// Requires s.mu not held.
func (s *Server) skipIdleEviction(ctx context.Context, volume *Volume) bool {
	volumeID := volume.VolumeID()
	if s.broadcaster != nil && s.broadcaster.HasSubscribers(volumeID) {
		return true
	}
	s.restoringMu.Lock()
	restoring := s.restoring[volumeID]
	s.restoringMu.Unlock()
	if restoring || volume.hasUnsyncedStagedWrites() {
		return true
	}
	metaController, err := s.getMetaController(ctx)
	if err == nil {
		var response *pb.GetLeaseResponse
		response, err = metaController.GetLease(ctx, &pb.GetLeaseRequest{
			VolumeId: volumeID,
			Name:     exclusiveLeaseName,
		})
		if err == nil {
			return response.GetLease() != nil
		}
	}
	if ctx.Err() == nil {
		scoped.Log(ctx).Error(err, "skipping idle volume eviction: failed checking exclusive lease", "volume", volumeID)
	}
	return true
}

func (s *Server) tryEvictIdleVolume(ctx context.Context, volume *Volume) {
	idleTimeout := s.volumeIdleTimeout
	if idleTimeout <= 0 {
		return
	}
	volumeID := volume.VolumeID()
	if volume.activeUses.Load() > 0 || s.now().Sub(volume.lastAccessTime()) < idleTimeout || s.skipIdleEviction(ctx, volume) {
		return
	}

	s.mu.Lock()
	existing := s.volumes[volumeID]
	if s.closed || existing == nil || existing.done != nil || existing.volume != volume || volume.activeUses.Load() > 0 {
		s.mu.Unlock()
		return
	}
	idleFor := s.now().Sub(volume.lastAccessTime())
	if idleFor < idleTimeout {
		s.mu.Unlock()
		return
	}
	state := s.startTransitionLocked(volumeID, true)
	s.mu.Unlock()

	var retainedVolume *Volume
	var transitionError error
	defer func() {
		s.finishTransition(ctx, volumeID, state, retainedVolume, transitionError)
	}()

	// Re-check external eligibility after acquiring the per-volume gate.
	// activeUses == 0 holds throughout because borrows acquire under s.mu while done == nil.
	if s.skipIdleEviction(ctx, volume) {
		retainedVolume = volume
		return
	}
	retainedVolume, transitionError = s.stopAndCloseIdleVolume(ctx, volume, idleFor)
}

func (s *Server) stopAndCloseIdleVolume(ctx context.Context, volume *Volume, idleFor time.Duration) (*Volume, error) {
	volumeID := volume.VolumeID()
	evictContext, span := scoped.StartSpan(ctx, spanVolumeEvictIdle, scoped.VolumeID(volumeID))
	var spanError error
	defer scoped.EndSpan(span, &spanError)

	dropLostLeadership := func(lostLeadershipError *walclient.NotLeaderError, cause error) (*Volume, error) {
		if dropError := s.dropLostLeadershipVolume(evictContext, volumeID, volume, lostLeadershipError, cause, "evict"); dropError != nil {
			spanError = dropError
			return volume, dropError
		}
		return nil, nil
	}
	if lostLeadershipError := volume.LostLeadership(); lostLeadershipError != nil {
		return dropLostLeadership(lostLeadershipError, lostLeadershipError)
	}

	stopContext := evictContext
	if s.syncTimeout > 0 {
		var cancel context.CancelFunc
		stopContext, cancel = context.WithTimeout(evictContext, s.syncTimeout)
		defer cancel()
	}

	if stopError := volume.Stop(stopContext); stopError != nil {
		if lostLeadershipError := lostLeadershipErrorForVolume(volume, stopError); lostLeadershipError != nil || errors.Is(stopError, walclient.ErrNotLeader) {
			return dropLostLeadership(lostLeadershipError, stopError)
		}
		volume.resumeAfterAbortedStop()
		spanError = stopError
		if ctx.Err() == nil {
			scoped.Log(evictContext).Error(stopError, "aborted idle volume eviction: stop failed", "volume", volumeID)
		}
		return volume, nil
	}

	if closeError := volume.Close(); closeError != nil {
		spanError = closeError
		scoped.Log(evictContext).Error(closeError, "failed to close evicted idle volume", "volume", volumeID)
	}
	scoped.Log(evictContext).Info("evicted idle volume", "volume", volumeID, "idleFor", idleFor)
	return nil, nil
}
