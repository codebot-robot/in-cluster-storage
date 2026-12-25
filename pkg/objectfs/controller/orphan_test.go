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

import (
	"bytes"
	"testing"
	"time"

	pb "github.com/gke-labs/in-cluster-storage/pkg/api/objectfs/v1alpha1"
	"github.com/gke-labs/in-cluster-storage/pkg/objectstore/inmemorystorage"
	"github.com/gke-labs/in-cluster-storage/pkg/sds"
	"google.golang.org/protobuf/proto"
)

func assertRowPresence(t *testing.T, volume *Volume, typeName string, key sds.Key, wantExists bool) {
	t.Helper()
	_, exists, err := volume.View().Get(t.Context(), typeName, key)
	if err != nil {
		t.Fatalf("View.Get(%s) failed: %v", typeName, err)
	}
	if exists != wantExists {
		t.Fatalf("%s row exists = %v, want %v", typeName, exists, wantExists)
	}
}

func TestOrphanTable_UnlinkRenameAndRelease(t *testing.T) {
	ctx := t.Context()
	volume := MustNewVolume(t, "test-orphan-lifecycle", NewMemoryBackend(), NewEventBroadcaster())
	t.Cleanup(func() {
		if err := volume.Close(); err != nil {
			t.Errorf("volume.Close failed: %v", err)
		}
	})

	definition, _, ok := volume.metadataStream.Registry().LookupByName(OrphanTypeName)
	if !ok || definition.GetId() != 22 {
		t.Fatalf("Orphan registry entry = (%v, %v), want ID 22", ok, definition)
	}

	// Unlink an open file with two handles: Orphan row exists until the last handle closes.
	created, err := volume.CreateFile(ctx, &pb.CreateFileRequest{ParentInode: 1, Name: "open.txt", Mode: 0644, InitialContent: []byte("hello")})
	if err != nil {
		t.Fatalf("CreateFile failed: %v", err)
	}
	orphanIno := created.GetInode().GetIno()
	firstHandle := volume.AllocFh(orphanIno)
	secondHandle, _, _, err := volume.Open(ctx, orphanIno, 0)
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}

	if _, err := volume.Unlink(ctx, &pb.UnlinkRequest{ParentInode: 1, Name: "open.txt"}); err != nil {
		t.Fatalf("Unlink failed: %v", err)
	}
	assertRowPresence(t, volume, OrphanTypeName, pb.OrphanKey(orphanIno), true)
	assertRowPresence(t, volume, InodeTypeName, pb.InodeKey(orphanIno), true)

	if err := volume.Release(ctx, orphanIno, firstHandle); err != nil {
		t.Fatalf("first Release failed: %v", err)
	}
	assertRowPresence(t, volume, OrphanTypeName, pb.OrphanKey(orphanIno), true)
	assertRowPresence(t, volume, InodeTypeName, pb.InodeKey(orphanIno), true)

	if err := volume.Release(ctx, orphanIno, secondHandle); err != nil {
		t.Fatalf("second Release failed: %v", err)
	}
	assertRowPresence(t, volume, OrphanTypeName, pb.OrphanKey(orphanIno), false)
	assertRowPresence(t, volume, InodeTypeName, pb.InodeKey(orphanIno), false)

	// Rename over an open target file creates an Orphan row; closing its handle deletes both.
	if _, err := volume.CreateFile(ctx, &pb.CreateFileRequest{ParentInode: 1, Name: "source.txt", Mode: 0644, InitialContent: []byte("src")}); err != nil {
		t.Fatalf("CreateFile source failed: %v", err)
	}
	target, err := volume.CreateFile(ctx, &pb.CreateFileRequest{ParentInode: 1, Name: "target.txt", Mode: 0644, InitialContent: []byte("dst")})
	if err != nil {
		t.Fatalf("CreateFile target failed: %v", err)
	}
	targetIno := target.GetInode().GetIno()
	targetHandle := volume.AllocFh(targetIno)

	if _, err := volume.Rename(ctx, &pb.RenameRequest{OldParentInode: 1, OldName: "source.txt", NewParentInode: 1, NewName: "target.txt"}); err != nil {
		t.Fatalf("Rename failed: %v", err)
	}
	assertRowPresence(t, volume, OrphanTypeName, pb.OrphanKey(targetIno), true)
	assertRowPresence(t, volume, InodeTypeName, pb.InodeKey(targetIno), true)

	if err := volume.Release(ctx, targetIno, targetHandle); err != nil {
		t.Fatalf("target Release failed: %v", err)
	}
	assertRowPresence(t, volume, OrphanTypeName, pb.OrphanKey(targetIno), false)
	assertRowPresence(t, volume, InodeTypeName, pb.InodeKey(targetIno), false)
}

func TestOrphanTable_CleanupOnVolumeReopen(t *testing.T) {
	ctx := t.Context()
	backend := inmemorystorage.New()
	server1 := NewTestServer(t, backend)
	const volumeID = "test-orphan-reopen"

	payload := bytes.Repeat([]byte("a"), 128*1024)
	orphanResp, err := testCreateFile(ctx, server1, volumeID, "/orphan.bin", 0644, payload, 0, 0)
	if err != nil || orphanResp.GetError() != 0 {
		t.Fatalf("CreateFile orphan failed: %v (code %d)", err, orphanResp.GetError())
	}
	orphanIno := orphanResp.GetAttr().GetInode().GetIno()

	keptResp, err := testCreateFile(ctx, server1, volumeID, "/kept.bin", 0644, []byte("keep-me"), 0, 0)
	if err != nil || keptResp.GetError() != 0 {
		t.Fatalf("CreateFile kept failed: %v (code %d)", err, keptResp.GetError())
	}
	keptIno := keptResp.GetAttr().GetInode().GetIno()

	if setResp, err := server1.SetXAttr(ctx, &pb.SetXAttrRequest{VolumeId: volumeID, Inode: orphanIno, Name: "user.orphan", Value: []byte("yes")}); err != nil || setResp.GetError() != 0 {
		t.Fatalf("SetXAttr orphan failed: %v (code %d)", err, setResp.GetError())
	}
	if setResp, err := server1.SetXAttr(ctx, &pb.SetXAttrRequest{VolumeId: volumeID, Inode: keptIno, Name: "user.kept", Value: []byte("yes")}); err != nil || setResp.GetError() != 0 {
		t.Fatalf("SetXAttr kept failed: %v (code %d)", err, setResp.GetError())
	}

	if _, err := testUnlink(ctx, server1, volumeID, "/orphan.bin"); err != nil {
		t.Fatalf("Unlink orphan failed: %v", err)
	}
	vol1 := mustGetVolume(t, server1, volumeID)
	assertRowPresence(t, vol1, OrphanTypeName, pb.OrphanKey(orphanIno), true)
	assertRowPresence(t, vol1, OrphanTypeName, pb.OrphanKey(keptIno), false)

	chunkPrefix, err := sds.EncodeKeyPrefix(&pb.FileChunk{Ino: proto.Uint64(orphanIno)}, 1)
	if err != nil {
		t.Fatalf("EncodeKeyPrefix failed: %v", err)
	}
	beforeChunks, err := vol1.View().ScanSlice(ctx, FileChunkTypeName, chunkPrefix)
	if err != nil {
		t.Fatalf("ScanSlice orphan chunks before reopen failed: %v", err)
	}
	if len(beforeChunks) == 0 {
		t.Fatalf("expected at least 1 FileChunk row for orphan inode %d before reopen", orphanIno)
	}

	if err := server1.FlushAll(ctx); err != nil {
		t.Fatalf("FlushAll failed: %v", err)
	}

	server2 := NewTestServer(t, backend, WithServerOrphanCleanupGracePeriod(0))
	vol2 := mustGetVolume(t, server2, volumeID)
	if err := vol2.FlushOverlay(ctx); err != nil {
		t.Fatalf("FlushOverlay failed: %v", err)
	}

	assertRowPresence(t, vol2, OrphanTypeName, pb.OrphanKey(orphanIno), false)
	assertRowPresence(t, vol2, InodeTypeName, pb.InodeKey(orphanIno), false)
	assertRowPresence(t, vol2, "objectfs.v1alpha1.XAttr", pb.XAttrKey(orphanIno, "user.orphan"), false)

	orphanChunks, err := vol2.View().ScanSlice(ctx, FileChunkTypeName, chunkPrefix)
	if err != nil {
		t.Fatalf("ScanSlice orphan chunks failed: %v", err)
	}
	if len(orphanChunks) != 0 {
		t.Fatalf("expected 0 remaining FileChunk rows for orphan inode %d, got %d", orphanIno, len(orphanChunks))
	}

	assertRowPresence(t, vol2, InodeTypeName, pb.InodeKey(keptIno), true)
	data, _, _, err := vol2.ReadFile(ctx, keptIno, 0, 100)
	if err != nil || string(data) != "keep-me" {
		t.Fatalf("ReadFile kept = (%q, %v), want %q", string(data), err, "keep-me")
	}
	xattrVal, err := vol2.GetXAttr(ctx, keptIno, "user.kept")
	if err != nil || string(xattrVal) != "yes" {
		t.Fatalf("GetXAttr kept = (%q, %v), want %q", string(xattrVal), err, "yes")
	}
}

func TestOrphanTable_KeepOrphanAndHandlelessRelease(t *testing.T) {
	ctx := t.Context()
	volume := MustNewVolume(t, "test-keep-orphan", NewMemoryBackend(), NewEventBroadcaster())
	t.Cleanup(func() {
		if err := volume.Close(); err != nil {
			t.Errorf("volume.Close failed: %v", err)
		}
	})

	// Unlink with keep_orphan=true and zero server handles keeps the orphan until Release(ino, 0).
	created, err := volume.CreateFile(ctx, &pb.CreateFileRequest{
		ParentInode: 1, Name: "client-open.txt", Mode: 0644, InitialContent: []byte("client-data"), NoHandle: true,
	})
	if err != nil {
		t.Fatalf("CreateFile failed: %v", err)
	}
	orphanIno := created.GetInode().GetIno()
	if err := volume.SetXAttr(ctx, &pb.SetXAttrRequest{Inode: orphanIno, Name: "user.k", Value: []byte("v")}); err != nil {
		t.Fatalf("SetXAttr failed: %v", err)
	}
	if _, err := volume.Unlink(ctx, &pb.UnlinkRequest{ParentInode: 1, Name: "client-open.txt", KeepOrphan: true}); err != nil {
		t.Fatalf("Unlink(keep_orphan=true) failed: %v", err)
	}
	assertRowPresence(t, volume, OrphanTypeName, pb.OrphanKey(orphanIno), true)
	assertRowPresence(t, volume, InodeTypeName, pb.InodeKey(orphanIno), true)

	// Release(ino, 0) deletes the orphan and is idempotent on repeat.
	if err := volume.Release(ctx, orphanIno, 0); err != nil {
		t.Fatalf("Release(0) failed: %v", err)
	}
	assertRowPresence(t, volume, OrphanTypeName, pb.OrphanKey(orphanIno), false)
	assertRowPresence(t, volume, InodeTypeName, pb.InodeKey(orphanIno), false)
	assertRowPresence(t, volume, "objectfs.v1alpha1.XAttr", pb.XAttrKey(orphanIno, "user.k"), false)
	if err := volume.Release(ctx, orphanIno, 0); err != nil {
		t.Fatalf("idempotent repeat Release(0) failed: %v", err)
	}

	// Rename with keep_orphan=true keeps the overwritten target; Release(0) respects active server handles.
	if _, err := volume.CreateFile(ctx, &pb.CreateFileRequest{ParentInode: 1, Name: "src.txt", Mode: 0644, NoHandle: true}); err != nil {
		t.Fatalf("CreateFile src failed: %v", err)
	}
	target, err := volume.CreateFile(ctx, &pb.CreateFileRequest{ParentInode: 1, Name: "dst.txt", Mode: 0644, NoHandle: true})
	if err != nil {
		t.Fatalf("CreateFile dst failed: %v", err)
	}
	targetIno := target.GetInode().GetIno()
	serverHandle, _, _, err := volume.Open(ctx, targetIno, 0)
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	if _, err := volume.Rename(ctx, &pb.RenameRequest{
		OldParentInode: 1, OldName: "src.txt", NewParentInode: 1, NewName: "dst.txt", KeepOrphan: true,
	}); err != nil {
		t.Fatalf("Rename(keep_orphan=true) failed: %v", err)
	}
	assertRowPresence(t, volume, OrphanTypeName, pb.OrphanKey(targetIno), true)
	if err := volume.Release(ctx, targetIno, 0); err != nil {
		t.Fatalf("Release(0) while server handle open failed: %v", err)
	}
	assertRowPresence(t, volume, InodeTypeName, pb.InodeKey(targetIno), true)
	if err := volume.Release(ctx, targetIno, serverHandle); err != nil {
		t.Fatalf("Release(serverHandle) failed: %v", err)
	}
	assertRowPresence(t, volume, OrphanTypeName, pb.OrphanKey(targetIno), false)
	assertRowPresence(t, volume, InodeTypeName, pb.InodeKey(targetIno), false)
}

func TestOrphanTable_GracePeriodCleanupAndReRegistration(t *testing.T) {
	ctx := t.Context()
	backend := inmemorystorage.New()
	server1 := NewTestServer(t, backend)
	const volumeID = "test-orphan-grace"

	keptResp, err := testCreateFile(ctx, server1, volumeID, "/kept-orphan.txt", 0644, []byte("survives-restart"), 0, 0)
	if err != nil || keptResp.GetError() != 0 {
		t.Fatalf("CreateFile kept orphan failed: %v (code %d)", err, keptResp.GetError())
	}
	keptIno := keptResp.GetAttr().GetInode().GetIno()

	abandonedResp, err := testCreateFile(ctx, server1, volumeID, "/abandoned-orphan.txt", 0644, []byte("abandoned"), 0, 0)
	if err != nil || abandonedResp.GetError() != 0 {
		t.Fatalf("CreateFile abandoned orphan failed: %v (code %d)", err, abandonedResp.GetError())
	}
	abandonedIno := abandonedResp.GetAttr().GetInode().GetIno()

	if _, err := testUnlink(ctx, server1, volumeID, "/kept-orphan.txt"); err != nil {
		t.Fatalf("Unlink kept orphan failed: %v", err)
	}
	if _, err := testUnlink(ctx, server1, volumeID, "/abandoned-orphan.txt"); err != nil {
		t.Fatalf("Unlink abandoned orphan failed: %v", err)
	}
	if err := server1.FlushAll(ctx); err != nil {
		t.Fatalf("FlushAll failed: %v", err)
	}

	// Verify Close cancels a long pending grace timer promptly without leaking.
	serverCloseCheck := NewTestServer(t, backend, WithServerOrphanCleanupGracePeriod(time.Hour))
	volCloseCheck := mustGetVolume(t, serverCloseCheck, volumeID)
	assertRowPresence(t, volCloseCheck, OrphanTypeName, pb.OrphanKey(abandonedIno), true)
	if err := serverCloseCheck.Close(); err != nil {
		t.Fatalf("serverCloseCheck.Close failed: %v", err)
	}

	// Reopen with a short grace period; register keptIno before the timer fires.
	server2 := NewTestServer(t, backend, WithServerOrphanCleanupGracePeriod(150*time.Millisecond))
	vol2 := mustGetVolume(t, server2, volumeID)
	unregister := vol2.RegisterOrphans([]uint64{keptIno, keptIno})
	defer unregister()

	deadline := time.Now().Add(5 * time.Second)
	for {
		_, exists, getErr := vol2.View().Get(ctx, OrphanTypeName, pb.OrphanKey(abandonedIno))
		if getErr != nil {
			t.Fatalf("View.Get(Orphan %d) failed: %v", abandonedIno, getErr)
		}
		if !exists {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for abandoned orphan %d to be swept after grace period", abandonedIno)
		}
		time.Sleep(10 * time.Millisecond)
	}

	assertRowPresence(t, vol2, InodeTypeName, pb.InodeKey(abandonedIno), false)
	assertRowPresence(t, vol2, OrphanTypeName, pb.OrphanKey(keptIno), true)
	assertRowPresence(t, vol2, InodeTypeName, pb.InodeKey(keptIno), true)
	data, _, _, err := vol2.ReadFile(ctx, keptIno, 0, 100)
	if err != nil || string(data) != "survives-restart" {
		t.Fatalf("ReadFile kept orphan = (%q, %v), want %q", string(data), err, "survives-restart")
	}

	if err := vol2.Release(ctx, keptIno, 0); err != nil {
		t.Fatalf("Release(keptIno, 0) failed: %v", err)
	}
	assertRowPresence(t, vol2, OrphanTypeName, pb.OrphanKey(keptIno), false)
	assertRowPresence(t, vol2, InodeTypeName, pb.InodeKey(keptIno), false)

	unregister()
	vol2.handlesMu.Lock()
	remaining := len(vol2.registeredOrphans)
	vol2.handlesMu.Unlock()
	if remaining != 0 {
		t.Fatalf("expected 0 remaining registeredOrphans after unregister, got %d", remaining)
	}
}
