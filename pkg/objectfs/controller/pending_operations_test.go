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
		name string
		size int64
	}{
		{"TruncateDown", 100},
		{"TruncateUp", 250_000},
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

			writeDone := make(chan error, 1)
			go func() {
				_, _, _, writeErr := volume1.WriteFile(ctx, inodeID, 0, initial, pb.WriteMode_LAZY)
				writeDone <- writeErr
			}()
			select {
			case <-gateEntered:
			case err := <-writeDone:
				t.Fatalf("WriteFile returned before upload blocked: %v", err)
			case <-time.After(5 * time.Second):
				t.Fatal("timed out waiting for upload gate")
			}

			// TruncateFile must not block while WriteFile is uploading blobs to object storage;
			// it bumps inodeContentGen so WriteFile detects the conflict and retries cleanly.
			if _, err := volume1.TruncateFile(ctx, inodeID, testCase.size); err != nil {
				t.Fatalf("TruncateFile during WriteFile upload failed: %v", err)
			}

			release()
			must(<-writeDone)
			must(volume1.Fsync(ctx, inodeID))

			wantSize := max(int64(len(initial)), testCase.size)
			wantData := make([]byte, wantSize)
			copy(wantData, initial)

			verify := func(label string, volume *Volume) {
				t.Helper()
				attr, err := volume.GetAttr(ctx, inodeID)
				if err != nil || attr.GetInode().GetSize() != wantSize {
					t.Fatalf("%s GetAttr: size=%d want=%d err=%v", label, attr.GetInode().GetSize(), wantSize, err)
				}
				data, _, _, err := volume.ReadFile(ctx, inodeID, 0, wantSize+4096)
				if err != nil || !bytes.Equal(data, wantData) {
					t.Fatalf("%s ReadFile: len=%d want=%d err=%v", label, len(data), len(wantData), err)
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

	unrelatedFile, err := volume.CreateFile(ctx, &pb.CreateFileRequest{ParentInode: 1, Name: "other.bin", Mode: 0644})
	if err != nil {
		t.Fatalf("CreateFile unrelated failed: %v", err)
	}
	unrelatedInode := unrelatedFile.GetInode().GetIno()

	writeDone := make(chan error, 1)
	go func() {
		_, _, _, writeErr := volume.WriteFile(ctx, targetInode, 0, bytes.Repeat([]byte("w"), 70_000), pb.WriteMode_LAZY)
		writeDone <- writeErr
	}()
	select {
	case <-gateEntered:
	case err := <-writeDone:
		t.Fatalf("WriteFile returned before upload blocked: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for upload gate")
	}

	// SetAttr on both target and unrelated inodes must proceed immediately without blocking on WriteFile PutObject.
	explicitMode := uint32(0600)
	if _, err := volume.SetAttr(ctx, unrelatedInode, &explicitMode, nil, nil, nil, false, nil, false, nil, false); err != nil {
		t.Fatalf("SetAttr unrelated during upload failed: %v", err)
	}
	setAttrResult, err := volume.SetAttr(ctx, targetInode, &explicitMode, nil, nil, nil, false, nil, false, nil, false)
	if err != nil {
		t.Fatalf("SetAttr target during upload failed: %v", err)
	}
	setAttrCtime := setAttrResult.GetInode().GetCtime().AsTime()

	release()
	if err := <-writeDone; err != nil {
		t.Fatalf("WriteFile failed: %v", err)
	}

	attr, err := volume.GetAttr(ctx, targetInode)
	if err != nil {
		t.Fatalf("GetAttr failed: %v", err)
	}
	if got := attr.GetInode().GetMode() & 0777; got != explicitMode {
		t.Fatalf("GetAttr mode=%o, want %o (WriteFile must not clobber concurrent SetAttr)", got, explicitMode)
	}
	if got := attr.GetInode().GetCtime().AsTime(); got.Before(setAttrCtime) {
		t.Fatalf("GetAttr ctime=%v regressed before SetAttr ctime=%v", got, setAttrCtime)
	}

	// Direct WriteFile whose timestamp is older than Inode.Ctime must not move ctime backwards.
	futureCtime := time.Now().Add(1 * time.Hour).UTC().Truncate(time.Nanosecond)
	if _, err := volume.SetAttr(ctx, unrelatedInode, nil, nil, nil, nil, false, nil, false, &futureCtime, false); err != nil {
		t.Fatalf("SetAttr future ctime failed: %v", err)
	}
	if _, _, _, err := volume.WriteFile(ctx, unrelatedInode, 0, []byte("small-write"), pb.WriteMode_LAZY); err != nil {
		t.Fatalf("WriteFile unrelated failed: %v", err)
	}
	afterWrite, err := volume.GetAttr(ctx, unrelatedInode)
	if err != nil {
		t.Fatalf("GetAttr unrelated failed: %v", err)
	}
	if got := afterWrite.GetInode().GetCtime().AsTime(); got.Before(futureCtime) {
		t.Fatalf("WriteFile regressed ctime: got %v, want >= %v", got, futureCtime)
	}
}
