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
	"fmt"
	"slices"
	"strings"
	"testing"

	pb "github.com/gke-labs/in-cluster-storage/pkg/api/objectfs/v1alpha1"
	walclient "github.com/gke-labs/in-cluster-storage/pkg/wal/client"
	"github.com/gke-labs/in-cluster-storage/pkg/wal/streamserver/streamservertest"
	"github.com/google/uuid"
)

type failingTrimWALStream struct {
	walclient.Stream
	trimCalls int
	trimErr   error
}

func (s *failingTrimWALStream) TrimHistory(ctx context.Context, trimSeq, snapshotSeq uint64) error {
	s.trimCalls++
	return s.trimErr
}

func listSealedWALKeys(t *testing.T, ctx context.Context, backend ObjectStorageBackend, streamID uuid.UUID) []string {
	t.Helper()
	prefix := fmt.Sprintf("streams/%s/", streamID.String())
	var keys []string
	for entry, err := range backend.ListObjects(ctx, "", prefix) {
		if err != nil {
			t.Fatalf("ListObjects(%s) failed: %v", prefix, err)
		}
		if strings.HasSuffix(entry.Key, ".wal") {
			keys = append(keys, entry.Key)
		}
	}
	slices.Sort(keys)
	return keys
}

func TestVolumeSnapshotTrimsCoveredWALHistory(t *testing.T) {
	ctx := t.Context()
	backend := NewMemoryBackend()
	bufferTest1, _ := streamservertest.Start(ctx, t, streamservertest.WithBackend(backend))

	startServer := func(bufferTest *streamservertest.BufferTest, extraOptions ...ServerOption) *Server {
		options := append([]ServerOption{
			WithServerWAL(t.TempDir(), bufferTest.Target, walclient.Permanent),
			WithServerWALDialOptions(bufferTest.DialOpts...),
			WithServerMetadataDir(t.TempDir()),
		}, extraOptions...)
		return NewTestServer(t, backend, options...)
	}

	writeAndFsync := func(volume *Volume, name, content string) {
		t.Helper()
		entry, err := volume.CreateFile(ctx, &pb.CreateFileRequest{ParentInode: 1, Name: name, Mode: 0644})
		if err != nil {
			t.Fatalf("CreateFile(%s) failed: %v", name, err)
		}
		if _, _, _, err := volume.WriteFile(ctx, entry.GetInode().GetIno(), 0, []byte(content)); err != nil {
			t.Fatalf("WriteFile(%s) failed: %v", name, err)
		}
		if err := volume.Fsync(ctx, entry.GetInode().GetIno()); err != nil {
			t.Fatalf("Fsync(%s) failed: %v", name, err)
		}
	}

	// 1. Default behavior: CreateSnapshot trims older covered sealed per-stream WAL
	//    files while retaining the newest uploaded sealed file as the watermark anchor.
	const volumeID = "trim-vol"
	server1 := startServer(bufferTest1)
	volume1, err := server1.getOrCreateVolume(ctx, volumeID)
	if err != nil {
		t.Fatalf("getOrCreateVolume failed: %v", err)
	}
	writeAndFsync(volume1, "before-1.txt", "before-snapshot-1")
	if err := bufferTest1.Server.SealStream(ctx, volume1.StreamID()); err != nil {
		t.Fatalf("SealStream(1) failed: %v", err)
	}
	writeAndFsync(volume1, "before-2.txt", "before-snapshot-2")
	if err := bufferTest1.Server.SealStream(ctx, volume1.StreamID()); err != nil {
		t.Fatalf("SealStream(2) failed: %v", err)
	}
	sealedBefore := listSealedWALKeys(t, ctx, backend, volume1.StreamID())
	if len(sealedBefore) != 2 {
		t.Fatalf("sealed WAL files before snapshot = %v, want 2", sealedBefore)
	}

	if _, err := volume1.CreateSnapshot(ctx, "snap-1"); err != nil {
		t.Fatalf("CreateSnapshot failed: %v", err)
	}
	sealedAfter := listSealedWALKeys(t, ctx, backend, volume1.StreamID())
	if len(sealedAfter) != 1 || sealedAfter[0] != sealedBefore[1] {
		t.Fatalf("sealed WAL files after CreateSnapshot = %v, want newest anchor [%s]", sealedAfter, sealedBefore[1])
	}
	if err := server1.Close(); err != nil {
		t.Fatalf("server1.Close failed: %v", err)
	}

	// Start a fresh wal-buffer on an empty local disk immediately after trimming
	// (with only the retained newest sealed file in object storage) and verify
	// snapshot recovery and monotonic post-restart writes remain intact.
	bufferTest2, _ := streamservertest.Start(ctx, t, streamservertest.WithBackend(backend))

	// 2. WithServerTrimWALHistory(false) preserves sealed WAL files on FlushToBackend/CreateSnapshot.
	server2 := startServer(bufferTest2, WithServerTrimWALHistory(false))
	volume2, err := server2.getOrCreateVolume(ctx, volumeID)
	if err != nil {
		t.Fatalf("getOrCreateVolume(2) failed: %v", err)
	}
	for _, want := range []struct {
		name    string
		content string
	}{
		{"before-1.txt", "before-snapshot-1"},
		{"before-2.txt", "before-snapshot-2"},
	} {
		lookup, err := volume2.Lookup(ctx, 1, want.name)
		if err != nil {
			t.Fatalf("Lookup(%s) after trim+wal-buffer restart failed: %v", want.name, err)
		}
		data, _, _, err := volume2.ReadFile(ctx, lookup.GetInode().GetIno(), 0, 1024)
		if err != nil || string(data) != want.content {
			t.Fatalf("ReadFile(%s) = (%q, %v), want %q", want.name, string(data), err, want.content)
		}
	}
	writeAndFsync(volume2, "after-restart.txt", "post-restart-write")
	if err := bufferTest2.Server.SealStream(ctx, volume2.StreamID()); err != nil {
		t.Fatalf("SealStream(3) failed: %v", err)
	}
	sealedBeforeDisabled := listSealedWALKeys(t, ctx, backend, volume2.StreamID())
	if len(sealedBeforeDisabled) < 2 {
		t.Fatalf("expected >=2 sealed WAL files before disabled trim, got %v", sealedBeforeDisabled)
	}
	if err := volume2.FlushToBackend(ctx); err != nil {
		t.Fatalf("FlushToBackend with trim disabled failed: %v", err)
	}
	if sealed := listSealedWALKeys(t, ctx, backend, volume2.StreamID()); len(sealed) != len(sealedBeforeDisabled) {
		t.Fatalf("expected all %d sealed WAL files to remain when WithServerTrimWALHistory(false), got %v", len(sealedBeforeDisabled), sealed)
	}
	if err := server2.Close(); err != nil {
		t.Fatalf("server2.Close failed: %v", err)
	}

	// Verify the post-restart write persisted cleanly across another restart (proving
	// StreamSeq stayed strictly ahead of the snapshot position after wal-buffer restart).
	serverVerify := startServer(bufferTest2)
	volumeVerify, err := serverVerify.getOrCreateVolume(ctx, volumeID)
	if err != nil {
		t.Fatalf("getOrCreateVolume(verify) failed: %v", err)
	}
	lookupAfter, err := volumeVerify.Lookup(ctx, 1, "after-restart.txt")
	if err != nil {
		t.Fatalf("Lookup(after-restart.txt) after second restart failed: %v", err)
	}
	dataAfter, _, _, err := volumeVerify.ReadFile(ctx, lookupAfter.GetInode().GetIno(), 0, 1024)
	if err != nil || string(dataAfter) != "post-restart-write" {
		t.Fatalf("ReadFile(after-restart.txt) = (%q, %v), want %q", string(dataAfter), err, "post-restart-write")
	}
	if err := serverVerify.Close(); err != nil {
		t.Fatalf("serverVerify.Close failed: %v", err)
	}

	// 3. Best-effort: trim errors are logged and never fail CreateSnapshot or FlushToBackend.
	const errVolumeID = "trim-err-vol"
	var wrappedStream *failingTrimWALStream
	server3 := startServer(bufferTest2, WithServerStreamFactory(func(volID string) (walclient.Stream, error) {
		stream, err := walclient.Open(ctx, t.TempDir(), StreamIDForVolume(volID), bufferTest2.Target,
			walclient.WithDialOptions(bufferTest2.DialOpts...),
		)
		if err != nil {
			return nil, err
		}
		wrappedStream = &failingTrimWALStream{
			Stream:  stream,
			trimErr: errors.New("injected trim RPC error"),
		}
		return wrappedStream, nil
	}))
	volume3, err := server3.getOrCreateVolume(ctx, errVolumeID)
	if err != nil {
		t.Fatalf("getOrCreateVolume(3) failed: %v", err)
	}
	if _, err := volume3.CreateFile(ctx, &pb.CreateFileRequest{ParentInode: 1, Name: "ok.txt", Mode: 0644}); err != nil {
		t.Fatalf("CreateFile(ok.txt) failed: %v", err)
	}
	if _, err := volume3.CreateSnapshot(ctx, "snap-err"); err != nil {
		t.Fatalf("CreateSnapshot should succeed despite trim error: %v", err)
	}
	if err := volume3.FlushToBackend(ctx); err != nil {
		t.Fatalf("FlushToBackend should succeed despite trim error: %v", err)
	}
	if wrappedStream == nil || wrappedStream.trimCalls != 2 {
		t.Fatalf("expected 2 TrimHistory calls (CreateSnapshot + FlushToBackend), got %v", wrappedStream)
	}
	if err := server3.Close(); err != nil {
		t.Fatalf("server3.Close failed: %v", err)
	}
}
