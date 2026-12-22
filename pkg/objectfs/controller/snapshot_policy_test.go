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
	"errors"
	"fmt"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	pb "github.com/gke-labs/in-cluster-storage/pkg/api/objectfs/v1alpha1"
	sdsv1 "github.com/gke-labs/in-cluster-storage/pkg/api/sds/v1"
	"github.com/gke-labs/in-cluster-storage/pkg/scoped"
	walclient "github.com/gke-labs/in-cluster-storage/pkg/wal/client"
	otelcodes "go.opentelemetry.io/otel/codes"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func unnamedTestSnapshot(position uint64, createdAt time.Time) *sdsv1.SnapshotPointer {
	name := fmt.Sprintf("%020d.sqlite", position)
	return &sdsv1.SnapshotPointer{
		Position:  position,
		Location:  "streams/test/snapshots/sqlite/" + name,
		Name:      name,
		CreatedAt: timestamppb.New(createdAt.UTC()),
	}
}

func namedTestSnapshot(position uint64, name string, createdAt time.Time) *sdsv1.SnapshotPointer {
	return &sdsv1.SnapshotPointer{
		Position:  position,
		Location:  fmt.Sprintf("streams/test/snapshots/sqlite/%020d.sqlite", position),
		Name:      name,
		CreatedAt: timestamppb.New(createdAt.UTC()),
	}
}

func snapshotPositions(pointers []*sdsv1.SnapshotPointer) []uint64 {
	positions := make([]uint64, 0, len(pointers))
	for _, pointer := range pointers {
		positions = append(positions, pointer.GetPosition())
	}
	return positions
}

func TestSelectSnapshotsToPrune_CalendarBoundaries(t *testing.T) {
	t.Run("daily monthly and yearly keep oldest snapshot per UTC calendar bucket across leap and year boundaries", func(t *testing.T) {
		policy := &pb.SnapshotPolicy{
			Tiers: []*pb.SnapshotRetentionTier{
				{Period: pb.SnapshotRetentionPeriod_DAILY, KeepCount: proto.Int32(2)},
				{Period: pb.SnapshotRetentionPeriod_MONTHLY, KeepCount: proto.Int32(2)},
				{Period: pb.SnapshotRetentionPeriod_YEARLY}, // unset keep_count = keep forever
			},
		}

		// 2024 is a leap year (Feb 29).
		// Yearly (forever) keeps oldest in 2024 (pos 1, Jan 1) and 2025 (pos 8, Jan 1).
		// Monthly (keep_count=2) non-empty months: 2024-01, 2024-02, 2024-03, 2025-01 -> keeps 2024-03 (pos 6) and 2025-01 (pos 8).
		// Daily (keep_count=2) non-empty days: 2024-01-01, 2024-02-01, 2024-02-29, 2024-03-01, 2025-01-01, 2025-01-02 ->
		// keeps 2025-01-01 (pos 8, midnight) and 2025-01-02 (pos 10, midnight).
		// Newest snapshot overall (pos 11) is always kept.
		snapshots := []*sdsv1.SnapshotPointer{
			unnamedTestSnapshot(1, time.Date(2024, time.January, 1, 0, 5, 0, 0, time.UTC)),
			unnamedTestSnapshot(2, time.Date(2024, time.January, 1, 12, 0, 0, 0, time.UTC)),
			unnamedTestSnapshot(3, time.Date(2024, time.February, 1, 0, 5, 0, 0, time.UTC)),
			unnamedTestSnapshot(4, time.Date(2024, time.February, 29, 0, 10, 0, 0, time.UTC)),
			unnamedTestSnapshot(5, time.Date(2024, time.February, 29, 23, 55, 0, 0, time.UTC)),
			unnamedTestSnapshot(6, time.Date(2024, time.March, 1, 0, 5, 0, 0, time.UTC)),
			unnamedTestSnapshot(7, time.Date(2024, time.March, 1, 18, 0, 0, 0, time.UTC)),
			unnamedTestSnapshot(8, time.Date(2025, time.January, 1, 0, 5, 0, 0, time.UTC)),
			unnamedTestSnapshot(9, time.Date(2025, time.January, 1, 15, 0, 0, 0, time.UTC)),
			unnamedTestSnapshot(10, time.Date(2025, time.January, 2, 0, 5, 0, 0, time.UTC)),
			unnamedTestSnapshot(11, time.Date(2025, time.January, 2, 14, 0, 0, 0, time.UTC)),
		}

		pruned := selectSnapshotsToPrune(snapshots, policy)
		wantPruned := []uint64{2, 3, 4, 5, 7, 9}
		if !slices.Equal(snapshotPositions(pruned), wantPruned) {
			t.Fatalf("pruned positions = %v, want %v", snapshotPositions(pruned), wantPruned)
		}
	})

	t.Run("weekly aligns to Monday 00:00 UTC and supports period multiple > 1", func(t *testing.T) {
		// 2026-12-20 is Sunday; 2026-12-21 is Monday.
		// Verify Sunday and following Monday land in different WEEKLY buckets, and
		// verify HOURLY with multiple=6 groups 00:00-05:59 vs 06:00-11:59 keeping oldest in each.
		sunday := time.Date(2026, time.December, 20, 23, 30, 0, 0, time.UTC)
		monday := time.Date(2026, time.December, 21, 0, 10, 0, 0, time.UTC)
		mondayLater := time.Date(2026, time.December, 21, 5, 50, 0, 0, time.UTC)
		mondayNextBlock := time.Date(2026, time.December, 21, 6, 5, 0, 0, time.UTC)
		mondayNextBlockLater := time.Date(2026, time.December, 21, 11, 55, 0, 0, time.UTC)

		weeklySnapshots := []*sdsv1.SnapshotPointer{
			unnamedTestSnapshot(1, sunday.Add(-time.Hour)),
			unnamedTestSnapshot(2, sunday),
			unnamedTestSnapshot(3, monday),
			unnamedTestSnapshot(4, mondayLater),
		}
		weeklyPolicy := &pb.SnapshotPolicy{
			Tiers: []*pb.SnapshotRetentionTier{
				{Period: pb.SnapshotRetentionPeriod_WEEKLY},
			},
		}
		// Keeps oldest of Sun week (pos 1), oldest of Mon week (pos 3), and newest overall (pos 4).
		if got := snapshotPositions(selectSnapshotsToPrune(weeklySnapshots, weeklyPolicy)); !slices.Equal(got, []uint64{2}) {
			t.Fatalf("weekly pruned = %v, want [2]", got)
		}

		sixHourlySnapshots := []*sdsv1.SnapshotPointer{
			unnamedTestSnapshot(1, monday),               // 00:10 -> block 0 oldest
			unnamedTestSnapshot(2, mondayLater),          // 05:50 -> block 0 pruned
			unnamedTestSnapshot(3, mondayNextBlock),      // 06:05 -> block 1 oldest
			unnamedTestSnapshot(4, mondayNextBlockLater), // 11:55 -> newest overall kept
		}
		sixHourlyPolicy := &pb.SnapshotPolicy{
			Tiers: []*pb.SnapshotRetentionTier{
				{Period: pb.SnapshotRetentionPeriod_HOURLY, Multiple: 6},
			},
		}
		if got := snapshotPositions(selectSnapshotsToPrune(sixHourlySnapshots, sixHourlyPolicy)); !slices.Equal(got, []uint64{2}) {
			t.Fatalf("6-hourly pruned = %v, want [2]", got)
		}

		// Biweekly (WEEKLY multiple=2): pick an even-indexed Monday so weeks 0 and 1 share bucket B,
		// and week 2 starts bucket B+1.
		baseMonday := time.Date(2026, time.December, 21, 0, 5, 0, 0, time.UTC)
		weekIndex, ok := calendarBucketIndex(baseMonday, pb.SnapshotRetentionPeriod_WEEKLY, 1)
		if !ok {
			t.Fatal("calendarBucketIndex(WEEKLY, 1) failed")
		}
		if weekIndex%2 != 0 {
			baseMonday = baseMonday.AddDate(0, 0, 7)
		}
		biweeklySnapshots := []*sdsv1.SnapshotPointer{
			unnamedTestSnapshot(1, baseMonday),
			unnamedTestSnapshot(2, baseMonday.AddDate(0, 0, 7)),  // same 2-week bucket as pos 1
			unnamedTestSnapshot(3, baseMonday.AddDate(0, 0, 14)), // next 2-week bucket
			unnamedTestSnapshot(4, baseMonday.AddDate(0, 0, 21)), // same bucket as pos 3, newest overall
		}
		biweeklyPolicy := &pb.SnapshotPolicy{
			Tiers: []*pb.SnapshotRetentionTier{
				{Period: pb.SnapshotRetentionPeriod_WEEKLY, Multiple: 2},
			},
		}
		if got := snapshotPositions(selectSnapshotsToPrune(biweeklySnapshots, biweeklyPolicy)); !slices.Equal(got, []uint64{2}) {
			t.Fatalf("biweekly pruned = %v, want [2]", got)
		}
	})
}

func TestSelectSnapshotsToPrune_KeepLastAndInvariants(t *testing.T) {
	base := time.Date(2026, time.December, 22, 12, 0, 0, 0, time.UTC)

	t.Run("empty or nil policy keeps all", func(t *testing.T) {
		snapshots := []*sdsv1.SnapshotPointer{
			unnamedTestSnapshot(1, base.Add(-48*time.Hour)),
			unnamedTestSnapshot(2, base.Add(-24*time.Hour)),
		}
		if got := selectSnapshotsToPrune(snapshots, nil); len(got) != 0 {
			t.Fatalf("nil policy pruned %v, want none", snapshotPositions(got))
		}
		if got := selectSnapshotsToPrune(snapshots, &pb.SnapshotPolicy{}); len(got) != 0 {
			t.Fatalf("empty policy pruned %v, want none", snapshotPositions(got))
		}
	})

	t.Run("keep_last count floor and named snapshots preserved", func(t *testing.T) {
		// Named snapshots are older than everything and must neither be pruned nor consume keep_last slots.
		snapshots := []*sdsv1.SnapshotPointer{
			namedTestSnapshot(1, "release-v1", base.Add(-365*24*time.Hour)),
			unnamedTestSnapshot(2, base.Add(-5*time.Minute)),
			unnamedTestSnapshot(3, base.Add(-4*time.Minute)),
			unnamedTestSnapshot(4, base.Add(-3*time.Minute)),
			unnamedTestSnapshot(5, base.Add(-2*time.Minute)),
			unnamedTestSnapshot(6, base.Add(-1*time.Minute)),
			namedTestSnapshot(7, "release-v2", base),
		}
		policy := &pb.SnapshotPolicy{KeepLast: 2}
		pruned := selectSnapshotsToPrune(snapshots, policy)
		wantPruned := []uint64{2, 3, 4}
		if !slices.Equal(snapshotPositions(pruned), wantPruned) {
			t.Fatalf("pruned positions = %v, want %v", snapshotPositions(pruned), wantPruned)
		}
	})

	t.Run("newest snapshot always preserved even when same bucket has older snapshot", func(t *testing.T) {
		snapshots := []*sdsv1.SnapshotPointer{
			unnamedTestSnapshot(1, base.Add(-2*time.Minute)),
			unnamedTestSnapshot(2, base.Add(-1*time.Minute)),
			unnamedTestSnapshot(3, base),
		}
		policy := &pb.SnapshotPolicy{
			Tiers: []*pb.SnapshotRetentionTier{
				{Period: pb.SnapshotRetentionPeriod_DAILY, KeepCount: proto.Int32(1)},
			},
		}
		// Keeps oldest in the day (pos 1) and newest overall (pos 3); prunes pos 2.
		pruned := selectSnapshotsToPrune(snapshots, policy)
		wantPruned := []uint64{2}
		if !slices.Equal(snapshotPositions(pruned), wantPruned) {
			t.Fatalf("pruned positions = %v, want %v", snapshotPositions(pruned), wantPruned)
		}
	})
}

func TestParseSnapshotPolicy(t *testing.T) {
	if policy, err := ParseSnapshotPolicy(""); err != nil || policy != nil {
		t.Fatalf("ParseSnapshotPolicy(%q) = (%v, %v), want (nil, nil)", "", policy, err)
	}

	jsonPolicy, err := ParseSnapshotPolicy(`{"interval":"1800s","keep_last":5,"tiers":[{"period":"HOURLY","keep_count":24},{"period":"WEEKLY","multiple":2,"keep_count":12},{"period":"YEARLY"}]}`)
	if err != nil {
		t.Fatalf("ParseSnapshotPolicy JSON failed: %v", err)
	}
	if jsonPolicy.GetInterval().AsDuration() != 30*time.Minute || jsonPolicy.GetKeepLast() != 5 || len(jsonPolicy.GetTiers()) != 3 {
		t.Fatalf("unexpected parsed policy: %+v", jsonPolicy)
	}
	if jsonPolicy.GetTiers()[0].GetPeriod() != pb.SnapshotRetentionPeriod_HOURLY || jsonPolicy.GetTiers()[0].GetKeepCount() != 24 ||
		jsonPolicy.GetTiers()[1].GetPeriod() != pb.SnapshotRetentionPeriod_WEEKLY || jsonPolicy.GetTiers()[1].GetMultiple() != 2 || jsonPolicy.GetTiers()[1].GetKeepCount() != 12 ||
		jsonPolicy.GetTiers()[2].GetPeriod() != pb.SnapshotRetentionPeriod_YEARLY || jsonPolicy.GetTiers()[2].KeepCount != nil {
		t.Fatalf("unexpected parsed tiers: %+v", jsonPolicy.GetTiers())
	}

	for _, invalid := range []string{
		"keep_last=5",
		"1h:7d",
		`{"interval":"-60s"}`,
		`{"tiers":[{}]}`,
		`{"tiers":[{"period":"DAILY","multiple":-1}]}`,
		`{"tiers":[{"period":"DAILY","keep_count":0}]}`,
		`{"tiers":[{"period":"DAILY","keep_count":-3}]}`,
		`{"unknown_field":1}`,
	} {
		if _, err := ParseSnapshotPolicy(invalid); err == nil {
			t.Errorf("ParseSnapshotPolicy(%q) succeeded, want error", invalid)
		}
	}
}

func TestVolumeSnapshotPruning(t *testing.T) {
	ctx := t.Context()
	backend := &catalogTestBackend{Backend: NewMemoryBackend()}
	clock := &testClock{now: time.Date(2026, time.December, 22, 10, 0, 0, 0, time.UTC)}
	policy := &pb.SnapshotPolicy{KeepLast: 2}

	server := NewTestServer(t, backend,
		WithServerClock(clock),
		WithServerSnapshotPolicy(policy),
	)

	volumeID := "vol-prune"
	writeAndFlush := func(name string) {
		t.Helper()
		if _, err := testCreateFile(ctx, server, volumeID, "/"+name, 0644, []byte(name), 0, 0); err != nil {
			t.Fatalf("testCreateFile(%s): %v", name, err)
		}
		if err := server.FlushAll(ctx); err != nil {
			t.Fatalf("FlushAll(%s): %v", name, err)
		}
	}

	// Publish one explicit named snapshot, then four unnamed snapshots across advancing timestamps.
	if _, err := testCreateFile(ctx, server, volumeID, "/named.txt", 0644, []byte("named"), 0, 0); err != nil {
		t.Fatalf("testCreateFile(named): %v", err)
	}
	if _, err := server.CreateSnapshot(ctx, &pb.CreateSnapshotRequest{VolumeId: volumeID, Name: "release-v1"}); err != nil {
		t.Fatalf("CreateSnapshot(release-v1): %v", err)
	}

	for index := range 4 {
		clock.Advance(10 * time.Minute)
		writeAndFlush(fmt.Sprintf("file-%d.txt", index))
	}

	listed, err := server.ListSnapshots(ctx, &pb.ListSnapshotsRequest{VolumeId: volumeID})
	if err != nil {
		t.Fatalf("ListSnapshots: %v", err)
	}
	// Expect 1 named snapshot + 2 newest unnamed snapshots (keep_last=2).
	if len(listed.GetSnapshots()) != 3 {
		t.Fatalf("got %d snapshots after pruning, want 3: %+v", len(listed.GetSnapshots()), listed.GetSnapshots())
	}
	if listed.GetSnapshots()[0].GetName() != "release-v1" {
		t.Fatalf("expected named snapshot release-v1 preserved, got %+v", listed.GetSnapshots())
	}

	// Inject a backend delete error on the next unnamed snapshot publication and verify the error
	// is propagated and no snapshot pointer is dropped.
	deleteErr := errors.New("injected backend delete failure")
	backend.setFault(&backend.failDel, "streams/", deleteErr, false)
	clock.Advance(10 * time.Minute)
	if _, err := testCreateFile(ctx, server, volumeID, "/file-err.txt", 0644, []byte("err"), 0, 0); err != nil {
		t.Fatalf("testCreateFile(file-err): %v", err)
	}
	if _, err := server.CreateSnapshot(ctx, &pb.CreateSnapshotRequest{VolumeId: volumeID}); err == nil {
		t.Fatal("expected CreateSnapshot to propagate backend delete error during pruning")
	}
	backend.setFault(&backend.failDel, "", nil, false)

	listedAfterErr, err := server.ListSnapshots(ctx, &pb.ListSnapshotsRequest{VolumeId: volumeID})
	if err != nil {
		t.Fatalf("ListSnapshots after delete error: %v", err)
	}
	// The 3 previous snapshots plus the newly published snapshot must all still be present.
	if len(listedAfterErr.GetSnapshots()) != 4 {
		t.Fatalf("got %d snapshots after failed prune delete, want 4 (pointer must not be dropped): %+v",
			len(listedAfterErr.GetSnapshots()), listedAfterErr.GetSnapshots())
	}
}

func TestSnapshotScheduler(t *testing.T) {
	t.Run("UTCAlignedSchedulePruneIdleAndGuards", func(t *testing.T) {
		watcher := watchSpans(t)
		ctx := t.Context()
		backend := &catalogTestBackend{Backend: NewMemoryBackend()}
		// Start at 10:59 UTC so 1h UTC boundary alignment fires at 11:00 UTC (not 11:59 UTC).
		clock := &testClock{now: time.Date(2026, time.December, 22, 10, 59, 0, 0, time.UTC)}
		lostStream := &lostLeadershipStream{}
		policy := &pb.SnapshotPolicy{
			Interval: durationpb.New(time.Hour),
			KeepLast: 1,
			Tiers:    []*pb.SnapshotRetentionTier{{Period: pb.SnapshotRetentionPeriod_DAILY, KeepCount: proto.Int32(2)}},
		}
		server := NewTestServer(t, backend, WithServerClock(clock), WithServerSnapshotPolicy(policy), WithServerFlushInterval(30*time.Minute),
			WithServerStreamFactory(func(volumeID string) (walclient.Stream, error) {
				if volumeID == "vol-lost" {
					return lostStream, nil
				}
				return &recordingStream{}, nil
			}),
		)

		const volumeID = "vol-scheduled"
		mutate := func(volume, name string) {
			t.Helper()
			if _, err := testCreateFile(ctx, server, volume, "/"+name, 0644, []byte(name), 0, 0); err != nil {
				t.Fatalf("testCreateFile(%s, %s): %v", volume, name, err)
			}
		}
		mutate("vol-lost", "lost.txt")
		lostStream.lost.Store(true)
		mutate(volumeID, "file-0.txt")
		volume, _ := server.loadedVolume(volumeID)
		assertCount := func(step string, want int) {
			t.Helper()
			pointers, err := volume.ListSnapshots(ctx)
			if err != nil || len(pointers) != want {
				t.Fatalf("%s: snapshots=%d (err=%v), want %d", step, len(pointers), err, want)
			}
		}
		accessBefore := volume.lastAccessTime()

		// 10:59:30 UTC is still in the 10:00 UTC hour: skipped.
		clock.Advance(30 * time.Second)
		server.runSnapshotSchedulerPass(ctx)
		assertCount("before UTC hour boundary", 0)

		// 11:00:00 UTC crosses the UTC hour boundary: publishes without touching lastAccess.
		clock.Advance(30 * time.Second)
		server.runSnapshotSchedulerPass(ctx)
		assertCount("at 11:00 UTC boundary", 1)
		if !volume.lastAccessTime().Equal(accessBefore) {
			t.Fatalf("scheduled snapshot reset lastAccess: got %v, want %v", volume.lastAccessTime(), accessBefore)
		}

		// Idle volume with zero commits since latest snapshot is skipped at 12:00 UTC.
		clock.Advance(time.Hour)
		server.runSnapshotSchedulerPass(ctx)
		assertCount("idle skip at 12:00 UTC", 1)

		// Active restore skips scheduling until cleared; next mutated boundaries prune via DAILY + keep_last=1.
		mutate(volumeID, "file-1.txt")
		server.restoringMu.Lock()
		server.restoring[volumeID] = true
		server.restoringMu.Unlock()
		server.runSnapshotSchedulerPass(ctx)
		assertCount("during restore", 1)
		server.restoringMu.Lock()
		delete(server.restoring, volumeID)
		server.restoringMu.Unlock()

		server.runSnapshotSchedulerPass(ctx) // 12:00 UTC bucket
		mutate(volumeID, "file-2.txt")
		clock.Advance(30 * time.Minute) // 12:30 UTC: same 12:00 UTC hour, must not fire (policy 1h overrides 30m flushInterval)
		server.runSnapshotSchedulerPass(ctx)
		assertCount("same UTC hour after mutation", 2)
		clock.Advance(30 * time.Minute) // 13:00 UTC: prunes middle snapshot
		server.runSnapshotSchedulerPass(ctx)
		assertCount("tiered pruning at 13:00 UTC", 2)

		// Transient backend error records Error span and waits until the next UTC boundary (14:00 -> 15:00) to retry.
		mutate(volumeID, "file-3.txt")
		clock.Advance(time.Hour)
		backend.setFault(&backend.failPut, "snapshots/", errors.New("injected snapshot put error"), false)
		server.runSnapshotSchedulerPass(ctx)
		backend.setFault(&backend.failPut, "", nil, false)
		clock.Advance(30 * time.Minute) // 14:30 UTC: same bucket, must wait for 15:00 UTC
		server.runSnapshotSchedulerPass(ctx)
		clock.Advance(30 * time.Minute) // 15:00 UTC: retries and succeeds
		server.runSnapshotSchedulerPass(ctx)

		spans := watcher.spansNamed(spanScheduledSnapshot)
		if len(spans) != 5 {
			t.Fatalf("got %d %s spans, want 5", len(spans), spanScheduledSnapshot)
		}
		for index, span := range spans {
			volumeAttribute, ok := findSpanAttribute(span.Attributes(), scoped.VolumeIDKey)
			wantCode := otelcodes.Unset
			if index == 3 {
				wantCode = otelcodes.Error
			}
			if !ok || volumeAttribute.AsString() != volumeID || span.Status().Code != wantCode {
				t.Fatalf("span[%d] = (volume=%v ok=%v status=%v), want (%s, true, %v)", index, volumeAttribute, ok, span.Status().Code, volumeID, wantCode)
			}
		}
	})

	t.Run("FlushIntervalFallbackPreservesBlobDurabilityNone", func(t *testing.T) {
		ctx := t.Context()
		clock := &testClock{now: time.Date(2026, time.December, 22, 10, 50, 0, 0, time.UTC)}
		server := NewTestServer(t, NewMemoryBackend(), WithServerClock(clock), WithServerFlushInterval(time.Hour))

		for _, entry := range []struct {
			id         string
			durability pb.BlobDurability
		}{
			{id: "vol-flush-default", durability: pb.BlobDurability_BLOB_DURABILITY_OBJECT_STORE},
			{id: "vol-flush-none", durability: pb.BlobDurability_BLOB_DURABILITY_NONE},
		} {
			if _, err := server.MetaServer().CreateVolume(ctx, &pb.CreateVolumeRequest{
				VolumeId:       entry.id,
				BlobDurability: entry.durability,
			}); err != nil {
				t.Fatalf("CreateVolume(%s): %v", entry.id, err)
			}
			if _, err := testCreateFile(ctx, server, entry.id, "/a.txt", 0644, []byte("data"), 0, 0); err != nil {
				t.Fatalf("testCreateFile(%s): %v", entry.id, err)
			}
		}

		clock.Advance(10 * time.Minute) // 11:00 UTC boundary
		server.runSnapshotSchedulerPass(ctx)

		defaultVolume, _ := server.loadedVolume("vol-flush-default")
		noneVolume, _ := server.loadedVolume("vol-flush-none")
		if pointers, err := defaultVolume.ListSnapshots(ctx); err != nil || len(pointers) != 1 {
			t.Fatalf("default volume snapshots = %d (err=%v), want 1", len(pointers), err)
		}
		if pointers, err := noneVolume.ListSnapshots(ctx); err != nil || len(pointers) != 0 {
			t.Fatalf("BLOB_DURABILITY_NONE volume snapshots = %d (err=%v), want 0", len(pointers), err)
		}
	})

	t.Run("TickerAndClose", func(t *testing.T) {
		ctx := t.Context()
		server := NewTestServer(t, NewMemoryBackend(),
			WithServerSnapshotPolicy(&pb.SnapshotPolicy{Interval: durationpb.New(20 * time.Millisecond), KeepLast: 2}),
		)
		const volumeID = "vol-ticker"
		if _, err := testCreateFile(ctx, server, volumeID, "/a.txt", 0644, []byte("a"), 0, 0); err != nil {
			t.Fatalf("testCreateFile: %v", err)
		}
		for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(10 * time.Millisecond) {
			if listed, err := server.ListSnapshots(ctx, &pb.ListSnapshotsRequest{VolumeId: volumeID}); err != nil {
				t.Fatalf("ListSnapshots: %v", err)
			} else if len(listed.GetSnapshots()) >= 1 {
				break
			}
			if time.Now().After(deadline) {
				t.Fatal("timed out waiting for scheduled snapshot from background ticker")
			}
		}
		if err := server.Close(); err != nil {
			t.Fatalf("server.Close: %v", err)
		}
		stackBuffer := make([]byte, 1<<20)
		if strings.Contains(string(stackBuffer[:runtime.Stack(stackBuffer, true)]), "snapshotSchedulerLoop") {
			t.Fatal("snapshotSchedulerLoop still running after Server.Close")
		}
	})
}
