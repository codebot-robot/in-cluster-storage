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
	"sync"
	"testing"
	"time"

	pb "github.com/gke-labs/in-cluster-storage/pkg/api/objectfs/v1alpha1"
	"github.com/gke-labs/in-cluster-storage/pkg/wal/buffer/buffertest"
	walclient "github.com/gke-labs/in-cluster-storage/pkg/wal/client"
)

func TestTruncateDuringInFlightSync(t *testing.T) {
	initial := bytes.Repeat([]byte("A"), 200_000)
	for _, testCase := range []struct {
		name     string
		size     int64
		expected []byte
	}{
		{"TruncateDown", 100, initial[:100]},
		{"TruncateUp", 250_000, append(append([]byte(nil), initial...), make([]byte, 50_000)...)},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			ctx := t.Context()
			must := func(err error) {
				t.Helper()
				if err != nil {
					t.Fatal(err)
				}
			}

			backend := newRecordingBackend(NewMemoryBackend())
			gateEntered, gateRelease := make(chan struct{}, 1), make(chan struct{})
			backend.setGate(gateEntered, gateRelease)
			release := sync.OnceFunc(func() { close(gateRelease) })
			defer release()

			bufferTest, _ := buffertest.Start(ctx, t, buffertest.WithBackend(backend))
			volumeID := "truncate-inflight-" + testCase.name
			openVolume := func() (*Server, *Volume) {
				server := NewTestServer(t, backend, WithServerWAL(t.TempDir(), bufferTest.Target, walclient.Witness), WithServerWALDialOptions(bufferTest.DialOpts...))
				volume, err := server.getOrCreateVolume(ctx, volumeID)
				must(err)
				return server, volume
			}

			server1, volume1 := openVolume()
			created, err := volume1.CreateFile(ctx, &pb.CreateFileRequest{ParentInode: 1, Name: "file.bin", Mode: 0644})
			must(err)
			inodeID := created.GetInode().GetIno()
			_, _, _, err = volume1.WriteFile(ctx, inodeID, 0, initial, pb.WriteMode_LAZY)
			must(err)

			fsyncDone := make(chan error, 1)
			go func() { fsyncDone <- volume1.Fsync(ctx, inodeID) }()
			select {
			case <-gateEntered:
			case err := <-fsyncDone:
				t.Fatalf("Fsync returned before upload blocked: %v", err)
			case <-time.After(5 * time.Second):
				t.Fatal("timed out waiting for upload gate")
			}

			truncateDone := make(chan error, 1)
			go func() { _, err := volume1.TruncateFile(ctx, inodeID, testCase.size); truncateDone <- err }()
			select {
			case err := <-truncateDone:
				t.Fatalf("TruncateFile returned while upload was held: %v", err)
			case <-time.After(50 * time.Millisecond):
			}

			release()
			must(<-fsyncDone)
			must(<-truncateDone)
			must(volume1.Fsync(ctx, inodeID))

			verify := func(label string, volume *Volume) {
				t.Helper()
				attr, err := volume.GetAttr(ctx, inodeID)
				if err != nil || attr.GetInode().GetSize() != testCase.size {
					t.Fatalf("%s GetAttr: size=%d want=%d err=%v", label, attr.GetInode().GetSize(), testCase.size, err)
				}
				data, _, _, err := volume.ReadFile(ctx, inodeID, 0, testCase.size+4096)
				if err != nil || !bytes.Equal(data, testCase.expected) {
					t.Fatalf("%s ReadFile: len=%d want=%d err=%v", label, len(data), len(testCase.expected), err)
				}
			}

			verify("live", volume1)
			must(server1.Close())
			_, volume2 := openVolume()
			verify("reloaded", volume2)
		})
	}
}

func TestSetAttrDuringInFlightSyncAndMonotonicCtime(t *testing.T) {
	ctx := t.Context()
	backend := newRecordingBackend(NewMemoryBackend())
	gateEntered, gateRelease := make(chan struct{}, 1), make(chan struct{})
	backend.setGate(gateEntered, gateRelease)
	release := sync.OnceFunc(func() { close(gateRelease) })
	defer release()

	server := NewTestServer(t, backend)
	volume, err := server.getOrCreateVolume(ctx, "setattr-inflight")
	if err != nil {
		t.Fatalf("getOrCreateVolume failed: %v", err)
	}

	targetFile, err := volume.CreateFile(ctx, &pb.CreateFileRequest{ParentInode: 1, Name: "target.bin", Mode: 0644})
	if err != nil {
		t.Fatalf("CreateFile target failed: %v", err)
	}
	targetInode := targetFile.GetInode().GetIno()

	unrelatedFile, err := volume.CreateFile(ctx, &pb.CreateFileRequest{ParentInode: 1, Name: "unrelated.bin", Mode: 0644})
	if err != nil {
		t.Fatalf("CreateFile unrelated failed: %v", err)
	}
	unrelatedInode := unrelatedFile.GetInode().GetIno()

	if _, _, _, err := volume.WriteFile(ctx, targetInode, 0, bytes.Repeat([]byte("X"), 200_000), pb.WriteMode_LAZY); err != nil {
		t.Fatalf("WriteFile failed: %v", err)
	}

	fsyncDone := make(chan error, 1)
	go func() { fsyncDone <- volume.Fsync(ctx, targetInode) }()
	select {
	case <-gateEntered:
	case err := <-fsyncDone:
		t.Fatalf("Fsync returned before upload blocked: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for upload gate")
	}

	// SetAttr on an unrelated clean inode must not block on targetInode's in-flight sync.
	unrelatedMode := uint32(0600)
	if _, err := volume.SetAttr(ctx, unrelatedInode, &unrelatedMode, nil, nil, nil, false, nil, false, nil, false); err != nil {
		t.Fatalf("SetAttr on unrelated clean inode failed: %v", err)
	}

	// SetAttr on targetInode must wait for the in-flight sync so explicit mtime is preserved.
	explicitMtime := time.Date(2020, 1, 2, 3, 4, 5, 0, time.UTC)
	type setAttrResult struct {
		attr *pb.EntryAttr
		err  error
	}
	setAttrDone := make(chan setAttrResult, 1)
	go func() {
		attr, err := volume.SetAttr(ctx, targetInode, nil, nil, nil, nil, false, &explicitMtime, false, nil, false)
		setAttrDone <- setAttrResult{attr: attr, err: err}
	}()
	select {
	case result := <-setAttrDone:
		t.Fatalf("SetAttr returned while targetInode sync was in flight: err=%v", result.err)
	case <-time.After(50 * time.Millisecond):
	}

	release()
	if err := <-fsyncDone; err != nil {
		t.Fatalf("Fsync failed: %v", err)
	}
	result := <-setAttrDone
	if result.err != nil {
		t.Fatalf("SetAttr failed: %v", result.err)
	}
	setAttrCtime := result.attr.GetInode().GetCtime().AsTime()

	attr, err := volume.GetAttr(ctx, targetInode)
	if err != nil {
		t.Fatalf("GetAttr failed: %v", err)
	}
	if got := attr.GetInode().GetMtime().AsTime().UTC(); !got.Equal(explicitMtime) {
		t.Fatalf("GetAttr mtime=%v, want %v", got, explicitMtime)
	}
	if got := attr.GetInode().GetCtime().AsTime(); got.Before(setAttrCtime) {
		t.Fatalf("GetAttr ctime=%v regressed before SetAttr ctime=%v", got, setAttrCtime)
	}

	// Syncing a staged write whose timestamp is older than Inode.Ctime must not move ctime backwards.
	futureCtime := time.Now().Add(1 * time.Hour).UTC().Truncate(time.Nanosecond)
	if _, err := volume.SetAttr(ctx, unrelatedInode, nil, nil, nil, nil, false, nil, false, &futureCtime, false); err != nil {
		t.Fatalf("SetAttr future ctime failed: %v", err)
	}
	if _, _, _, err := volume.WriteFile(ctx, unrelatedInode, 0, []byte("small-write"), pb.WriteMode_LAZY); err != nil {
		t.Fatalf("WriteFile unrelated failed: %v", err)
	}
	if err := volume.Fsync(ctx, unrelatedInode); err != nil {
		t.Fatalf("Fsync unrelated failed: %v", err)
	}
	afterSync, err := volume.GetAttr(ctx, unrelatedInode)
	if err != nil {
		t.Fatalf("GetAttr unrelated failed: %v", err)
	}
	if got := afterSync.GetInode().GetCtime().AsTime(); got.Before(futureCtime) {
		t.Fatalf("sync regressed ctime: got %v, want >= %v", got, futureCtime)
	}
}
