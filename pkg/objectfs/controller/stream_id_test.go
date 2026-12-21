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
	"fmt"
	"testing"

	pb "github.com/gke-labs/in-cluster-storage/pkg/api/objectfs/v1alpha1"
	walclient "github.com/gke-labs/in-cluster-storage/pkg/wal/client"
	"github.com/gke-labs/in-cluster-storage/pkg/wal/streamserver/streamservertest"
	"github.com/google/uuid"
)

func TestVolumeUsesMetaStreamIDAndOmitsStreamIDMarker(t *testing.T) {
	ctx := t.Context()
	backend := NewMemoryBackend()
	bufferTest, _ := streamservertest.Start(ctx, t, streamservertest.WithBackend(backend))

	startServer := func() *Server {
		return NewTestServer(t, backend,
			WithServerWAL(t.TempDir(), bufferTest.Target, walclient.Permanent),
			WithServerWALDialOptions(bufferTest.DialOpts...),
			WithServerMetadataDir(t.TempDir()),
		)
	}

	const volumeID = "custom-stream-vol"
	customStreamID := uuid.New()
	deterministicStreamID := StreamIDForVolume(volumeID)
	if customStreamID == deterministicStreamID {
		t.Fatalf("custom stream ID unexpectedly matched deterministic ID %s", deterministicStreamID)
	}

	server1 := startServer()
	if _, err := server1.MetaServer().CreateVolume(ctx, &pb.CreateVolumeRequest{
		VolumeId: volumeID,
		StreamId: customStreamID.String(),
	}); err != nil {
		t.Fatalf("MetaServer.CreateVolume failed: %v", err)
	}

	volume, err := server1.getOrCreateVolume(ctx, volumeID)
	if err != nil {
		t.Fatalf("getOrCreateVolume failed: %v", err)
	}
	if volume.StreamID() != customStreamID {
		t.Fatalf("volume.StreamID() = %s, want %s", volume.StreamID(), customStreamID)
	}

	entry, err := volume.CreateFile(ctx, &pb.CreateFileRequest{ParentInode: 1, Name: "hello.txt", Mode: 0644})
	if err != nil {
		t.Fatalf("CreateFile failed: %v", err)
	}
	const wantContent = "hello custom stream"
	if _, _, _, err := volume.WriteFile(ctx, entry.GetInode().GetIno(), 0, []byte(wantContent)); err != nil {
		t.Fatalf("WriteFile failed: %v", err)
	}
	if err := volume.FlushToBackend(ctx); err != nil {
		t.Fatalf("FlushToBackend failed: %v", err)
	}

	markerKey := fmt.Sprintf("volumes/%s/stream.id", volumeID)
	for object, listErr := range backend.ListObjects(ctx, "", "volumes/") {
		if listErr != nil {
			t.Fatalf("ListObjects(volumes/) failed: %v", listErr)
		}
		if object.Key == markerKey {
			t.Fatalf("unexpected obsolete stream marker written to backend: %s", object.Key)
		}
	}

	customStreamPrefix := fmt.Sprintf("streams/%s/", customStreamID.String())
	foundCustomStreamObject := false
	for _, listErr := range backend.ListObjects(ctx, "", customStreamPrefix) {
		if listErr != nil {
			t.Fatalf("ListObjects(%s) failed: %v", customStreamPrefix, listErr)
		}
		foundCustomStreamObject = true
	}
	if !foundCustomStreamObject {
		t.Fatalf("expected objects under %s after FlushToBackend", customStreamPrefix)
	}

	deterministicStreamPrefix := fmt.Sprintf("streams/%s/", deterministicStreamID.String())
	for object, listErr := range backend.ListObjects(ctx, "", deterministicStreamPrefix) {
		if listErr != nil {
			t.Fatalf("ListObjects(%s) failed: %v", deterministicStreamPrefix, listErr)
		}
		t.Fatalf("unexpected object written under deterministic stream prefix: %s", object.Key)
	}

	if err := server1.Close(); err != nil {
		t.Fatalf("server1.Close failed: %v", err)
	}

	server2 := startServer()
	if _, err := server2.DeleteSnapshot(ctx, &pb.DeleteSnapshotRequest{
		VolumeId:     volumeID,
		SnapshotName: "nonexistent-snapshot",
	}); err != nil {
		t.Fatalf("DeleteSnapshot on unloaded volume after restart failed: %v", err)
	}

	recovered, err := server2.getOrCreateVolume(ctx, volumeID)
	if err != nil {
		t.Fatalf("getOrCreateVolume after restart failed: %v", err)
	}
	if recovered.StreamID() != customStreamID {
		t.Fatalf("recovered.StreamID() = %s, want %s", recovered.StreamID(), customStreamID)
	}

	lookedUp, err := recovered.Lookup(ctx, 1, "hello.txt")
	if err != nil {
		t.Fatalf("Lookup after restart failed: %v", err)
	}
	data, _, _, err := recovered.ReadFile(ctx, lookedUp.GetInode().GetIno(), 0, 1024)
	if err != nil {
		t.Fatalf("ReadFile after restart failed: %v", err)
	}
	if string(data) != wantContent {
		t.Fatalf("ReadFile after restart = %q, want %q", string(data), wantContent)
	}
}
