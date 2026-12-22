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
	"cmp"
	"context"
	"fmt"
	"path"
	"slices"
	"strings"
	"time"

	pb "github.com/gke-labs/in-cluster-storage/pkg/api/objectfs/v1alpha1"
	sdsv1 "github.com/gke-labs/in-cluster-storage/pkg/api/sds/v1"
	"github.com/gke-labs/in-cluster-storage/pkg/objectfs/meta"
	"github.com/gke-labs/in-cluster-storage/pkg/scoped"
	"google.golang.org/protobuf/encoding/protojson"
)

func isNamedSnapshot(pointer *sdsv1.SnapshotPointer) bool {
	if pointer == nil {
		return false
	}
	if pointer.GetClonedFrom() != "" {
		return true
	}
	name := pointer.GetName()
	if name == "" {
		return false
	}
	location := pointer.GetLocation()
	return location == "" || name != path.Base(location)
}

func compareSnapshotPointers(left, right *sdsv1.SnapshotPointer) int {
	if order := cmp.Compare(left.GetPosition(), right.GetPosition()); order != 0 {
		return order
	}
	leftCreated := left.GetCreatedAt()
	rightCreated := right.GetCreatedAt()
	if leftCreated != nil || rightCreated != nil {
		if leftCreated == nil {
			return -1
		}
		if rightCreated == nil {
			return 1
		}
		if order := leftCreated.AsTime().Compare(rightCreated.AsTime()); order != 0 {
			return order
		}
	}
	if order := strings.Compare(left.GetLocation(), right.GetLocation()); order != 0 {
		return order
	}
	return strings.Compare(left.GetName(), right.GetName())
}

func floorDiv(dividend, divisor int64) int64 {
	quotient := dividend / divisor
	remainder := dividend % divisor
	if remainder != 0 && (remainder < 0) != (divisor < 0) {
		quotient--
	}
	return quotient
}

// calendarBucketIndex returns the deterministic UTC calendar bucket index for timestamp
// grouped by period and positive multiple (hour start, midnight 00:00 daily, Monday 00:00
// weekly, 1st of month 00:00 monthly, Jan 1st 00:00 yearly).
func calendarBucketIndex(timestamp time.Time, period pb.SnapshotRetentionPeriod, multiple int64) (int64, bool) {
	if multiple <= 0 {
		return 0, false
	}
	utc := timestamp.UTC()
	var unitIndex int64
	switch period {
	case pb.SnapshotRetentionPeriod_HOURLY:
		unitIndex = floorDiv(utc.Unix(), 3600)
	case pb.SnapshotRetentionPeriod_DAILY:
		unitIndex = floorDiv(utc.Unix(), 86400)
	case pb.SnapshotRetentionPeriod_WEEKLY:
		// 1970-01-01 was a Thursday (+3 days from Monday 1969-12-29), so adding 3
		// aligns week boundaries to Monday 00:00:00 UTC.
		dayIndex := floorDiv(utc.Unix(), 86400)
		unitIndex = floorDiv(dayIndex+3, 7)
	case pb.SnapshotRetentionPeriod_MONTHLY:
		unitIndex = int64(utc.Year())*12 + int64(utc.Month()-1)
	case pb.SnapshotRetentionPeriod_YEARLY:
		unitIndex = int64(utc.Year())
	case pb.SnapshotRetentionPeriod_SNAPSHOT_RETENTION_PERIOD_UNSPECIFIED:
		return 0, false
	default:
		return 0, false
	}
	return floorDiv(unitIndex, multiple), true
}

// selectSnapshotsToPrune returns the unnamed snapshots eligible for deletion under policy,
// ordered oldest to newest. Explicit named snapshots and the single newest snapshot are
// never pruned. Within each retained calendar bucket, the oldest unnamed snapshot is kept,
// and a snapshot is kept if any rule or tier retains it.
func selectSnapshotsToPrune(snapshots []*sdsv1.SnapshotPointer, policy *pb.SnapshotPolicy) []*sdsv1.SnapshotPointer {
	if policy == nil || (policy.GetKeepLast() == 0 && len(policy.GetTiers()) == 0) || len(snapshots) == 0 {
		return nil
	}

	ordered := make([]*sdsv1.SnapshotPointer, 0, len(snapshots))
	for _, pointer := range snapshots {
		if pointer != nil {
			ordered = append(ordered, pointer)
		}
	}
	if len(ordered) == 0 {
		return nil
	}
	slices.SortFunc(ordered, compareSnapshotPointers)

	keep := make([]bool, len(ordered))
	keep[len(ordered)-1] = true

	var unnamedIndices []int
	for index, pointer := range ordered {
		if isNamedSnapshot(pointer) {
			keep[index] = true
			continue
		}
		unnamedIndices = append(unnamedIndices, index)
	}
	if len(unnamedIndices) == 0 {
		return nil
	}

	if keepLast := policy.GetKeepLast(); keepLast > 0 {
		keepCount := int(min(uint64(keepLast), uint64(len(unnamedIndices))))
		for _, index := range unnamedIndices[len(unnamedIndices)-keepCount:] {
			keep[index] = true
		}
	}

	for _, tier := range policy.GetTiers() {
		if tier == nil {
			continue
		}
		multiple := int64(tier.GetMultiple())
		if multiple == 0 {
			multiple = 1
		}
		if multiple < 0 {
			continue
		}
		if tier.KeepCount != nil && tier.GetKeepCount() <= 0 {
			continue
		}

		oldestByBucket := make(map[int64]int)
		for _, index := range unnamedIndices {
			pointer := ordered[index]
			if pointer.GetCreatedAt() == nil {
				continue
			}
			bucketKey, ok := calendarBucketIndex(pointer.GetCreatedAt().AsTime(), tier.GetPeriod(), multiple)
			if !ok {
				continue
			}
			if existingIndex, exists := oldestByBucket[bucketKey]; !exists || compareSnapshotPointers(pointer, ordered[existingIndex]) < 0 {
				oldestByBucket[bucketKey] = index
			}
		}

		if tier.KeepCount == nil {
			for _, index := range oldestByBucket {
				keep[index] = true
			}
			continue
		}

		bucketKeys := make([]int64, 0, len(oldestByBucket))
		for bucketKey := range oldestByBucket {
			bucketKeys = append(bucketKeys, bucketKey)
		}
		slices.Sort(bucketKeys)
		keepCount := min(int(tier.GetKeepCount()), len(bucketKeys))
		for _, bucketKey := range bucketKeys[len(bucketKeys)-keepCount:] {
			keep[oldestByBucket[bucketKey]] = true
		}
	}

	var prune []*sdsv1.SnapshotPointer
	for _, index := range unnamedIndices {
		if !keep[index] {
			prune = append(prune, ordered[index])
		}
	}
	return prune
}

// ParseSnapshotPolicy parses a controller snapshot policy flag value as protojson.
// An empty string returns nil (keep all snapshots).
func ParseSnapshotPolicy(raw string) (*pb.SnapshotPolicy, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil, nil
	}
	policy := &pb.SnapshotPolicy{}
	if err := protojson.Unmarshal([]byte(trimmed), policy); err != nil {
		return nil, fmt.Errorf("parse snapshot policy JSON: %w", err)
	}
	if err := meta.ValidateSnapshotPolicy(policy); err != nil {
		return nil, err
	}
	return policy, nil
}

const (
	defaultSnapshotSchedulerTick = time.Second
	spanScheduledSnapshot        = "objectfs.controller.scheduled_snapshot"
)

func (s *Server) snapshotSchedulerTick() time.Duration {
	tick := defaultSnapshotSchedulerTick
	for _, interval := range []time.Duration{
		s.defaultSnapshotPolicy.GetInterval().AsDuration(),
		s.flushInterval,
	} {
		if interval > 0 && interval < tick {
			tick = interval
		}
	}
	if tick < defaultSnapshotSchedulerTick {
		return max(tick/2, 5*time.Millisecond)
	}
	return tick
}

func (s *Server) snapshotSchedulerLoop(ctx context.Context) error {
	ticker := time.NewTicker(s.snapshotSchedulerTick())
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			s.runSnapshotSchedulerPass(ctx)
		}
	}
}

func (s *Server) runSnapshotSchedulerPass(ctx context.Context) {
	s.snapshotSchedulerMu.Lock()
	defer s.snapshotSchedulerMu.Unlock()
	for _, volumeID := range s.servedVolumeIDs() {
		if ctx.Err() != nil {
			return
		}
		s.scheduleVolumeSnapshot(ctx, volumeID)
	}
	if s.flushInterval > 0 && ctx.Err() == nil {
		currentBucket := s.now().UTC().Truncate(s.flushInterval)
		if currentBucket.After(s.lastMetaSnapshotBucket) {
			s.lastMetaSnapshotBucket = currentBucket
			if err := s.snapshotMetaController(ctx); err != nil && ctx.Err() == nil {
				scoped.Log(ctx).Error(err, "scheduled meta controller snapshot failed")
			}
		}
	}
}

func (s *Server) isRestoring(volumeID string) bool {
	s.restoringMu.Lock()
	restoring := s.restoring[volumeID]
	s.restoringMu.Unlock()
	return restoring
}

func (s *Server) scheduleVolumeSnapshot(ctx context.Context, volumeID string) {
	if s.isRestoring(volumeID) {
		return
	}
	volume, release, ok := s.borrowLoadedVolume(volumeID, false)
	if !ok {
		return
	}
	defer release()
	if volume.LostLeadership() != nil || s.isRestoring(volumeID) {
		return
	}
	due, explicitPolicy := volume.claimScheduledSnapshot(s.flushInterval, s.now)
	if !due {
		return
	}

	ctx, span := scoped.StartSpan(ctx, spanScheduledSnapshot, scoped.VolumeID(volumeID))
	var err error
	defer scoped.EndSpan(span, &err)

	if explicitPolicy {
		_, err = volume.CreateSnapshot(ctx, "")
	} else {
		err = volume.FlushToBackend(ctx)
	}
	if err != nil && ctx.Err() == nil {
		scoped.Log(ctx).Error(err, "scheduled snapshot failed", "volume", volumeID)
	}
}

func (v *Volume) effectiveSnapshotIntervalLocked(defaultFlushInterval time.Duration) (time.Duration, bool) {
	if interval := v.effective.snapshotPolicy.GetInterval().AsDuration(); interval > 0 {
		return interval, true
	}
	return defaultFlushInterval, false
}

// claimScheduledSnapshot reports whether the volume has metadata commits since its most recent
// snapshot and has crossed a UTC boundary (Truncate(interval)) since the latest snapshot or
// scheduled attempt. It also reports whether an explicit SnapshotPolicy.interval drove the run.
func (v *Volume) claimScheduledSnapshot(defaultFlushInterval time.Duration, now func() time.Time) (bool, bool) {
	v.mu.RLock()
	interval, _ := v.effectiveSnapshotIntervalLocked(defaultFlushInterval)
	v.mu.RUnlock()
	if interval <= 0 {
		return false, false
	}

	currentTime := now().UTC()
	v.mu.Lock()
	defer v.mu.Unlock()
	interval, explicitPolicy := v.effectiveSnapshotIntervalLocked(defaultFlushInterval)
	if interval <= 0 {
		return false, false
	}
	lastSnapshotSequence := v.latestSnapshotPosition
	var lastSnapshotTime time.Time
	for _, pointer := range v.snapshotPointers {
		if pointer == nil || pointer.GetRestoredFrom() != "" || pointer.GetPosition() < lastSnapshotSequence {
			continue
		}
		lastSnapshotSequence = pointer.GetPosition()
		if createdAt := pointer.GetCreatedAt(); createdAt != nil && createdAt.AsTime().After(lastSnapshotTime) {
			lastSnapshotTime = createdAt.AsTime()
		}
	}
	if v.lastCommitSeq.Load() <= lastSnapshotSequence {
		return false, false
	}
	referenceTime := lastSnapshotTime
	if referenceTime.IsZero() {
		referenceTime = v.openedAt
	}
	if v.lastSnapshotAttempt.After(referenceTime) {
		referenceTime = v.lastSnapshotAttempt
	}
	if !currentTime.Truncate(interval).After(referenceTime.UTC().Truncate(interval)) {
		return false, false
	}
	v.lastSnapshotAttempt = currentTime
	return true, explicitPolicy
}
