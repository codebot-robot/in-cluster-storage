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
	"io"
	"slices"
	"sync/atomic"
	"testing"

	pb "github.com/gke-labs/in-cluster-storage/pkg/api/objectfs/v1alpha1"
	sdsv1 "github.com/gke-labs/in-cluster-storage/pkg/api/sds/v1"
	"github.com/gke-labs/in-cluster-storage/pkg/objectstore/inmemorystorage"
	"github.com/gke-labs/in-cluster-storage/pkg/sds"
	"github.com/gke-labs/in-cluster-storage/pkg/wal/buffer/buffertest"
	walclient "github.com/gke-labs/in-cluster-storage/pkg/wal/client"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type failDeleteBackend struct {
	ObjectStorageBackend
	failDelete atomic.Bool
}

func (b *failDeleteBackend) DeleteObject(ctx context.Context, volumeID, key string) error {
	if b.failDelete.Load() {
		return errors.New("injected delete error")
	}
	return b.ObjectStorageBackend.DeleteObject(ctx, volumeID, key)
}

type snapshotTestHarness struct {
	t         *testing.T
	ctx       context.Context
	backend   ObjectStorageBackend
	volumeID  string
	newServer func() *Server
	server    *Server
}

func newSnapshotTestHarness(t *testing.T, backend ObjectStorageBackend, volumeID string) *snapshotTestHarness {
	t.Helper()
	bufferServer, cleanup := buffertest.Start(t.Context(), t, buffertest.WithBackend(backend))
	t.Cleanup(cleanup)
	newServer := func() *Server {
		return NewTestServer(t, backend,
			WithServerWAL(t.TempDir(), bufferServer.Target, walclient.Witness),
			WithServerWALClient(bufferServer.Client),
			WithServerWALDialOptions(bufferServer.DialOpts...),
			WithServerMetadataDir(t.TempDir()),
		)
	}
	return &snapshotTestHarness{
		t:         t,
		ctx:       t.Context(),
		backend:   backend,
		volumeID:  volumeID,
		newServer: newServer,
		server:    newServer(),
	}
}

func (h *snapshotTestHarness) createFile(path string, content string) {
	h.t.Helper()
	if _, err := testCreateFile(h.ctx, h.server, h.volumeID, path, 0644, []byte(content), 0, 0); err != nil {
		h.t.Fatalf("CreateFile(%s) failed: %v", path, err)
	}
}

func (h *snapshotTestHarness) writeFile(volumeID, path, content string) {
	h.t.Helper()
	if _, err := testWriteFile(h.ctx, h.server, volumeID, path, 0, []byte(content), pb.WriteMode_WRITE_MODE_UNSPECIFIED); err != nil {
		h.t.Fatalf("WriteFile(%s, %s) failed: %v", volumeID, path, err)
	}
}

func (h *snapshotTestHarness) readFile(volumeID, path string) string {
	h.t.Helper()
	resp, err := testReadFile(h.ctx, h.server, volumeID, path, 0, 1024)
	if err != nil {
		h.t.Fatalf("ReadFile(%s, %s) failed: %v", volumeID, path, err)
	}
	return string(resp.GetData())
}

func (h *snapshotTestHarness) snapshot(volumeID, name string) *pb.SnapshotInfo {
	h.t.Helper()
	resp, err := h.server.CreateSnapshot(h.ctx, &pb.CreateSnapshotRequest{VolumeId: volumeID, Name: name})
	if err != nil {
		h.t.Fatalf("CreateSnapshot(%s, %s) failed: %v", volumeID, name, err)
	}
	return resp.GetSnapshot()
}

func (h *snapshotTestHarness) restart() {
	h.t.Helper()
	if err := h.server.Close(); err != nil {
		h.t.Fatalf("server.Close failed: %v", err)
	}
	h.server = h.newServer()
}

func (h *snapshotTestHarness) volume(volumeID string) *Volume {
	h.t.Helper()
	volume, err := h.server.GetVolume(volumeID)
	if err != nil {
		h.t.Fatalf("GetVolume(%s) failed: %v", volumeID, err)
	}
	return volume
}

func (h *snapshotTestHarness) names(volumeID string) []string {
	h.t.Helper()
	resp, err := h.server.ListSnapshots(h.ctx, &pb.ListSnapshotsRequest{VolumeId: volumeID})
	if err != nil {
		h.t.Fatalf("ListSnapshots(%s) failed: %v", volumeID, err)
	}
	result := make([]string, 0, len(resp.GetSnapshots()))
	for _, snapshot := range resp.GetSnapshots() {
		result = append(result, snapshot.GetName())
	}
	return result
}

func (h *snapshotTestHarness) rows(volumeID string) []*sdsv1.SnapshotPointer {
	h.t.Helper()
	volume := h.volume(volumeID)
	volume.mu.RLock()
	defer volume.mu.RUnlock()
	rows, err := scanSnapshotRows(h.ctx, volume.metadataView)
	if err != nil {
		h.t.Fatalf("scanSnapshotRows(%s) failed: %v", volumeID, err)
	}
	return rows
}

func (h *snapshotTestHarness) location(volumeID, name string) string {
	h.t.Helper()
	pointers, err := h.volume(volumeID).ListSnapshots(h.ctx)
	if err != nil {
		h.t.Fatalf("ListSnapshots(%s) failed: %v", volumeID, err)
	}
	for _, pointer := range pointers {
		if pointer.GetName() == name {
			return pointer.GetLocation()
		}
	}
	h.t.Fatalf("snapshot %q not found on volume %s (have %v)", name, volumeID, pointers)
	return ""
}

func TestSnapshotNames_SurviveRestart(t *testing.T) {
	h := newSnapshotTestHarness(t, NewMemoryBackend(), "test-snap-names-restart")

	h.createFile("/state.txt", "v1")
	alphaInfo := h.snapshot(h.volumeID, "alpha")
	h.writeFile(h.volumeID, "/state.txt", "v2")
	betaInfo := h.snapshot(h.volumeID, "beta")
	h.writeFile(h.volumeID, "/state.txt", "v3")
	gammaInfo := h.snapshot(h.volumeID, "gamma")
	wantInfo := map[string]*pb.SnapshotInfo{
		"alpha": alphaInfo,
		"beta":  betaInfo,
		"gamma": gammaInfo,
	}

	h.restart()

	listResp, err := h.server.ListSnapshots(h.ctx, &pb.ListSnapshotsRequest{VolumeId: h.volumeID})
	if err != nil {
		t.Fatalf("ListSnapshots after restart failed: %v", err)
	}
	wantNames := []string{"alpha", "beta", "gamma"}
	if got := h.names(h.volumeID); !slices.Equal(got, wantNames) {
		t.Fatalf("ListSnapshots after restart = %v, want %v", got, wantNames)
	}
	for i, wantName := range wantNames {
		got := listResp.GetSnapshots()[i]
		if got.GetPosition() != wantInfo[wantName].GetPosition() {
			t.Fatalf("snapshot %q position = %d, want %d", wantName, got.GetPosition(), wantInfo[wantName].GetPosition())
		}
		if !got.GetCreatedAt().AsTime().Equal(wantInfo[wantName].GetCreatedAt().AsTime()) {
			t.Fatalf("snapshot %q created_at = %v, want %v", wantName, got.GetCreatedAt().AsTime(), wantInfo[wantName].GetCreatedAt().AsTime())
		}
		info, err := h.volume(h.volumeID).GetSnapshotInfo(h.ctx, wantName)
		if err != nil || info.GetName() != wantName {
			t.Fatalf("GetSnapshotInfo(%q) = (%v, %v), want name %q", wantName, info, err, wantName)
		}
	}
}

func TestSnapshotNames_CloneInitialRowAndOwnSnapshotsSurviveRestart(t *testing.T) {
	h := newSnapshotTestHarness(t, NewMemoryBackend(), "test-snap-names-clone-source")
	const cloneVolumeID = "test-snap-names-clone"

	h.createFile("/state.txt", "v1")
	h.snapshot(h.volumeID, "alpha")
	h.writeFile(h.volumeID, "/state.txt", "v2")
	h.snapshot(h.volumeID, "beta")
	h.writeFile(h.volumeID, "/state.txt", "v3")
	h.snapshot(h.volumeID, "gamma")

	h.restart()

	if err := h.server.CreateVolumeFromSnapshot(h.ctx, cloneVolumeID, h.volumeID, "beta"); err != nil {
		t.Fatalf("CreateVolumeFromSnapshot(beta) failed: %v", err)
	}
	if got := h.readFile(cloneVolumeID, "/state.txt"); got != "v2" {
		t.Fatalf("cloned /state.txt = %q, want %q", got, "v2")
	}

	// Verify the clone starts with only its own ClonedFrom row and none of the source's rows.
	initialRows := h.rows(cloneVolumeID)
	if len(initialRows) != 1 || initialRows[0].GetClonedFrom() != h.volumeID+"/beta" {
		t.Fatalf("clone initial snapshot rows = %v, want 1 row with ClonedFrom=%q", initialRows, h.volumeID+"/beta")
	}

	h.snapshot(cloneVolumeID, "clone-one")
	h.writeFile(cloneVolumeID, "/state.txt", "v2-clone")
	h.snapshot(cloneVolumeID, "clone-two")

	h.restart()

	clonePointers, err := h.volume(cloneVolumeID).ListSnapshots(h.ctx)
	if err != nil {
		t.Fatalf("ListSnapshots on clone after restart failed: %v", err)
	}
	if len(clonePointers) != 3 {
		t.Fatalf("clone ListSnapshots after restart got %d snapshots (%v), want 3", len(clonePointers), clonePointers)
	}
	if clonePointers[0].GetClonedFrom() != h.volumeID+"/beta" {
		t.Fatalf("clone initial snapshot ClonedFrom = %q, want %q", clonePointers[0].GetClonedFrom(), h.volumeID+"/beta")
	}
	if clonePointers[1].GetName() != "clone-one" || clonePointers[2].GetName() != "clone-two" {
		t.Fatalf("clone named snapshots = [%q, %q], want [clone-one, clone-two]", clonePointers[1].GetName(), clonePointers[2].GetName())
	}
	for _, row := range h.rows(cloneVolumeID) {
		if row.GetName() == "alpha" || row.GetName() == "beta" || row.GetName() == "gamma" {
			t.Fatalf("cloned volume leaked source snapshot row %q", row.GetName())
		}
	}
}

func TestSnapshotNames_RestoreClearsDeletedAndPreservesRowsAcrossRestart(t *testing.T) {
	h := newSnapshotTestHarness(t, NewMemoryBackend(), "test-snap-names-restore-clear")

	h.createFile("/state.txt", "v1")
	h.snapshot(h.volumeID, "alpha")
	h.writeFile(h.volumeID, "/state.txt", "v2")
	h.snapshot(h.volumeID, "beta")
	h.writeFile(h.volumeID, "/state.txt", "v3")
	// gamma's published index contains rows for alpha and beta.
	h.snapshot(h.volumeID, "gamma")
	h.writeFile(h.volumeID, "/state.txt", "v4")
	h.snapshot(h.volumeID, "delta")

	// Delete beta, then restore to gamma (whose snapshot DB still contains beta's row).
	if _, err := h.server.DeleteSnapshot(h.ctx, &pb.DeleteSnapshotRequest{VolumeId: h.volumeID, SnapshotName: "beta"}); err != nil {
		t.Fatalf("DeleteSnapshot(beta) failed: %v", err)
	}
	if _, err := h.server.RestoreSnapshot(h.ctx, &pb.RestoreSnapshotRequest{VolumeId: h.volumeID, SnapshotName: "gamma"}); err != nil {
		t.Fatalf("RestoreSnapshot(gamma) failed: %v", err)
	}

	h.restart()

	if got := h.readFile(h.volumeID, "/state.txt"); got != "v3" {
		t.Fatalf("restored /state.txt = %q, want %q", got, "v3")
	}
	for _, wantName := range []string{"alpha", "gamma", "delta"} {
		if _, err := h.volume(h.volumeID).GetSnapshotInfo(h.ctx, wantName); err != nil {
			t.Fatalf("GetSnapshotInfo(%q) after restore+restart failed: %v", wantName, err)
		}
	}
	for _, row := range h.rows(h.volumeID) {
		if row.GetName() == "beta" {
			t.Fatalf("deleted snapshot beta came back after restoring older snapshot gamma: %v", row)
		}
	}
	if _, err := h.volume(h.volumeID).GetSnapshotInfo(h.ctx, "beta"); err == nil {
		t.Fatal("expected GetSnapshotInfo(beta) to fail after delete, restore, and restart")
	}
}

func TestSnapshotNames_ReplayedRestoreAndRebuildPreserveRows(t *testing.T) {
	h := newSnapshotTestHarness(t, NewMemoryBackend(), "test-snap-names-replay-restore")

	h.createFile("/state.txt", "v1")
	h.snapshot(h.volumeID, "alpha")
	h.writeFile(h.volumeID, "/state.txt", "v2")
	h.snapshot(h.volumeID, "beta")
	h.writeFile(h.volumeID, "/state.txt", "v3")
	h.snapshot(h.volumeID, "gamma")

	h.restart()

	restoreResp, err := h.server.RestoreSnapshot(h.ctx, &pb.RestoreSnapshotRequest{VolumeId: h.volumeID, SnapshotName: "alpha"})
	if err != nil {
		t.Fatalf("RestoreSnapshot(alpha) failed: %v", err)
	}
	if got := h.readFile(h.volumeID, "/state.txt"); got != "v1" {
		t.Fatalf("restored /state.txt = %q, want %q", got, "v1")
	}

	// Remove the post-restore snapshot object so both rebuildIndex and reload start from gamma
	// and must replay the restore record.
	postRestoreLocation := h.location(h.volumeID, restoreResp.GetSnapshot().GetName())
	if err := h.backend.DeleteObject(h.ctx, "", postRestoreLocation); err != nil {
		t.Fatalf("DeleteObject post-restore snapshot failed: %v", err)
	}

	vol := h.volume(h.volumeID)
	vol.mu.Lock()
	rebuiltIndex, _, err := vol.rebuildIndex(h.ctx)
	vol.mu.Unlock()
	if err != nil {
		t.Fatalf("rebuildIndex across restore record failed: %v", err)
	}
	rebuiltRows, err := scanSnapshotRows(h.ctx, rebuiltIndex)
	if closeErr := rebuiltIndex.Close(); closeErr != nil {
		t.Fatalf("rebuiltIndex.Close failed: %v", closeErr)
	}
	if err != nil {
		t.Fatalf("scanSnapshotRows on rebuilt index failed: %v", err)
	}
	rebuiltNames := make(map[string]bool, len(rebuiltRows))
	for _, row := range rebuiltRows {
		rebuiltNames[row.GetName()] = true
	}
	for _, wantName := range []string{"alpha", "beta", "gamma"} {
		if !rebuiltNames[wantName] {
			t.Fatalf("rebuilt index missing snapshot row %q (got %v)", wantName, rebuiltRows)
		}
	}

	// Restart so loadFromBackendMetadataLocked replays the restore record via applyRestoreRecordLocked.
	h.restart()

	if got := h.readFile(h.volumeID, "/state.txt"); got != "v1" {
		t.Fatalf("volume /state.txt after replayed restore = %q, want %q", got, "v1")
	}
	for _, wantName := range []string{"alpha", "beta", "gamma"} {
		if _, err := h.volume(h.volumeID).GetSnapshotInfo(h.ctx, wantName); err != nil {
			t.Fatalf("GetSnapshotInfo(%q) after replayed restore failed: %v", wantName, err)
		}
	}
}

func TestSnapshotNames_UpgradeBackfillsOnLoad(t *testing.T) {
	h := newSnapshotTestHarness(t, NewMemoryBackend(), "test-snap-names-upgrade-backfill")

	h.createFile("/f.txt", "v1")

	// Simulate a pre-change controller (or crash between AppendSnapshotPointer and upsertSnapshotRowLocked):
	// publish a snapshot and append only the SnapshotPointer framework record, without writing a metadata row.
	vol1 := h.volume(h.volumeID)
	if err := vol1.Fsync(h.ctx, vol1.rootInodeID); err != nil {
		t.Fatalf("Fsync failed: %v", err)
	}
	vol1.snapshotMu.Lock()
	vol1.mu.Lock()
	if err := vol1.flushOverlayLocked(h.ctx); err != nil {
		vol1.mu.Unlock()
		vol1.snapshotMu.Unlock()
		t.Fatalf("flushOverlayLocked failed: %v", err)
	}
	snapKey, snapPos, err := vol1.metadataView.Index().(sds.Snapshotter).PublishSnapshot(h.ctx, h.backend)
	if err != nil {
		vol1.mu.Unlock()
		vol1.snapshotMu.Unlock()
		t.Fatalf("PublishSnapshot failed: %v", err)
	}
	legacyPointer := &sdsv1.SnapshotPointer{
		Position:  snapPos,
		Format:    vol1.indexFactory.Format(),
		Location:  snapKey,
		Name:      "gamma",
		CreatedAt: timestamppb.Now(),
	}
	pointerSeq, err := vol1.metadataStream.AppendSnapshotPointer(h.ctx, legacyPointer)
	vol1.mu.Unlock()
	vol1.snapshotMu.Unlock()
	if err != nil {
		t.Fatalf("AppendSnapshotPointer failed: %v", err)
	}
	if err := vol1.waitForSequence(h.ctx, pointerSeq); err != nil {
		t.Fatalf("waitForSequence failed: %v", err)
	}

	// Upgraded controller backfills gamma's row at the end of volume load.
	h.restart()

	rowsAfterLoad := h.rows(h.volumeID)
	if len(rowsAfterLoad) != 1 || rowsAfterLoad[0].GetName() != "gamma" {
		t.Fatalf("expected backfilled metadata row for gamma right after load, got %v", rowsAfterLoad)
	}

	h.writeFile(h.volumeID, "/f.txt", "v2")
	if err := h.volume(h.volumeID).Fsync(h.ctx, h.volume(h.volumeID).rootInodeID); err != nil {
		t.Fatalf("Fsync before FlushAll failed: %v", err)
	}
	seqBeforeFlush := h.volume(h.volumeID).lastCommitSeq.Load()
	if err := h.server.FlushAll(h.ctx); err != nil {
		t.Fatalf("FlushAll failed: %v", err)
	}
	if seqAfterFlush := h.volume(h.volumeID).lastCommitSeq.Load(); seqAfterFlush != seqBeforeFlush {
		t.Fatalf("FlushAll committed metadata records: lastCommitSeq moved from %d to %d", seqBeforeFlush, seqAfterFlush)
	}
	h.snapshot(h.volumeID, "delta")

	h.restart()

	gammaInfo, err := h.volume(h.volumeID).GetSnapshotInfo(h.ctx, "gamma")
	if err != nil {
		t.Fatalf("GetSnapshotInfo(gamma) after upgrade and restart failed: %v", err)
	}
	if gammaInfo.GetName() != "gamma" || gammaInfo.GetPosition() != snapPos {
		t.Fatalf("gamma info = (%q, %d), want (%q, %d)", gammaInfo.GetName(), gammaInfo.GetPosition(), "gamma", snapPos)
	}
	if _, err := h.volume(h.volumeID).GetSnapshotInfo(h.ctx, "delta"); err != nil {
		t.Fatalf("GetSnapshotInfo(delta) after restart failed: %v", err)
	}
}

func TestSnapshotNames_DeletedSnapshotStaysDeletedAfterRestart(t *testing.T) {
	backend := &failDeleteBackend{ObjectStorageBackend: inmemorystorage.New()}
	h := newSnapshotTestHarness(t, backend, "test-snap-names-delete-restart")

	h.createFile("/f.txt", "1")
	h.snapshot(h.volumeID, "alpha")
	h.writeFile(h.volumeID, "/f.txt", "2")
	oldBetaInfo := h.snapshot(h.volumeID, "beta")
	h.writeFile(h.volumeID, "/f.txt", "3")
	h.snapshot(h.volumeID, "gamma")

	// Failed delete leaves beta listed and retryable.
	backend.failDelete.Store(true)
	if _, err := h.server.DeleteSnapshot(h.ctx, &pb.DeleteSnapshotRequest{VolumeId: h.volumeID, SnapshotName: "beta"}); err == nil {
		t.Fatal("expected DeleteSnapshot(beta) to fail when backend delete fails")
	}
	backend.failDelete.Store(false)

	// Delete once and restart immediately (before any repeated delete) so the normal delete path's
	// row removal is verified directly without the orphan-cleanup path masking it.
	if _, err := h.server.DeleteSnapshot(h.ctx, &pb.DeleteSnapshotRequest{VolumeId: h.volumeID, SnapshotName: "beta"}); err != nil {
		t.Fatalf("DeleteSnapshot(beta) retry failed: %v", err)
	}

	h.restart()

	if got := h.names(h.volumeID); !slices.Equal(got, []string{"alpha", "gamma"}) {
		t.Fatalf("ListSnapshots after restart = %v, want [alpha gamma]", got)
	}
	for _, row := range h.rows(h.volumeID) {
		if row.GetName() == "beta" {
			t.Fatalf("deleted snapshot beta still has a persisted metadata row after restart: %v", row)
		}
	}
	if _, err := h.volume(h.volumeID).GetSnapshotInfo(h.ctx, "beta"); err == nil {
		t.Fatal("expected GetSnapshotInfo(beta) to fail after delete and restart")
	}
	if _, err := h.server.RestoreSnapshot(h.ctx, &pb.RestoreSnapshotRequest{VolumeId: h.volumeID, SnapshotName: "beta"}); status.Code(err) != codes.NotFound {
		t.Fatalf("expected NotFound restoring deleted snapshot beta, got: %v", err)
	}
	if err := h.server.CreateVolumeFromSnapshot(h.ctx, "clone-deleted-beta", h.volumeID, "beta"); status.Code(err) != codes.NotFound {
		t.Fatalf("expected NotFound cloning deleted snapshot beta, got: %v", err)
	}

	// Repeated delete after the row is already gone remains idempotent.
	if _, err := h.server.DeleteSnapshot(h.ctx, &pb.DeleteSnapshotRequest{VolumeId: h.volumeID, SnapshotName: "beta"}); err != nil {
		t.Fatalf("repeated DeleteSnapshot(beta) failed: %v", err)
	}

	// Re-creating a snapshot under the deleted name resolves to the new position with one row.
	h.writeFile(h.volumeID, "/f.txt", "4")
	newBetaInfo := h.snapshot(h.volumeID, "beta")
	if newBetaInfo.GetPosition() == oldBetaInfo.GetPosition() {
		t.Fatalf("expected recreated beta to have a new position, got %d", newBetaInfo.GetPosition())
	}
	h.snapshot(h.volumeID, "delta")

	h.restart()

	betaInfo, err := h.volume(h.volumeID).GetSnapshotInfo(h.ctx, "beta")
	if err != nil {
		t.Fatalf("GetSnapshotInfo(beta) after recreate+restart failed: %v", err)
	}
	if betaInfo.GetPosition() != newBetaInfo.GetPosition() {
		t.Fatalf("recreated beta position = %d, want %d", betaInfo.GetPosition(), newBetaInfo.GetPosition())
	}
	betaRowCount := 0
	for _, row := range h.rows(h.volumeID) {
		if row.GetName() == "beta" {
			betaRowCount++
		}
	}
	if betaRowCount != 1 {
		t.Fatalf("expected 1 persisted metadata row for beta, got %d", betaRowCount)
	}
}

func TestSnapshotNames_DeleteRemovesOrphanedRow(t *testing.T) {
	h := newSnapshotTestHarness(t, NewMemoryBackend(), "test-snap-names-orphan-delete")

	h.createFile("/f.txt", "1")
	h.snapshot(h.volumeID, "alpha")
	h.snapshot(h.volumeID, "beta")
	h.snapshot(h.volumeID, "gamma")

	betaLocation := h.location(h.volumeID, "beta")
	if err := h.backend.DeleteObject(h.ctx, "", betaLocation); err != nil {
		t.Fatalf("backend.DeleteObject(beta) failed: %v", err)
	}

	if _, err := h.server.DeleteSnapshot(h.ctx, &pb.DeleteSnapshotRequest{VolumeId: h.volumeID, SnapshotName: "beta"}); err != nil {
		t.Fatalf("DeleteSnapshot(beta) on orphaned row failed: %v", err)
	}

	h.restart()

	for _, row := range h.rows(h.volumeID) {
		if row.GetName() == "beta" || row.GetLocation() == betaLocation {
			t.Fatalf("orphaned metadata row for beta was not removed: %v", row)
		}
	}
}

func TestSnapshotNames_DeleteWithoutMetadataStreamKeepsObject(t *testing.T) {
	h := newSnapshotTestHarness(t, NewMemoryBackend(), "test-snap-names-delete-no-stream")

	h.createFile("/f.txt", "1")
	h.snapshot(h.volumeID, "alpha")
	h.snapshot(h.volumeID, "beta")
	h.snapshot(h.volumeID, "gamma")

	betaLocation := h.location(h.volumeID, "beta")
	vol := h.volume(h.volumeID)
	vol.mu.Lock()
	savedStream := vol.metadataStream
	vol.metadataStream = nil
	vol.mu.Unlock()
	defer func() {
		vol.mu.Lock()
		vol.metadataStream = savedStream
		vol.mu.Unlock()
	}()

	if err := vol.DeleteSnapshot(h.ctx, "beta"); err == nil {
		t.Fatal("expected DeleteSnapshot to fail when metadata stream is nil")
	}
	if err := h.backend.GetObject(h.ctx, "", betaLocation, 0, -1, io.Discard); err != nil {
		t.Fatalf("backend object for beta was deleted despite nil metadata stream: %v", err)
	}
}
