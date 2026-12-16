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
	"context"
	"testing"
	"time"

	pb "github.com/gke-labs/in-cluster-storage/pkg/api/objectfs/v1alpha1"
)

type heldSyncFixture struct {
	backend *recordingBackend
	server  *Server
	volume  *Volume
	inodeID uint64
}

func (f *heldSyncFixture) write(t *testing.T, offset int64, data []byte) {
	t.Helper()
	if _, _, _, err := f.volume.WriteFile(t.Context(), f.inodeID, offset, data, pb.WriteMode_LAZY); err != nil {
		t.Fatalf("WriteFile(offset=%d, len=%d) failed: %v", offset, len(data), err)
	}
}

func (f *heldSyncFixture) assertRead(t *testing.T, want []byte, readLen int64) {
	t.Helper()
	data, gotSize, _, err := f.volume.ReadFile(t.Context(), f.inodeID, 0, readLen)
	if err != nil || gotSize != int64(len(want)) || !bytes.Equal(data, want) {
		t.Fatalf("ReadFile = (len=%d total=%d err=%v), want %d matching bytes", len(data), gotSize, err, len(want))
	}
}

func startHeldSync(t *testing.T, name string, stage func(*heldSyncFixture)) (*heldSyncFixture, func(cancel bool) error) {
	t.Helper()
	ctx := t.Context()
	backend := newRecordingBackend(NewMemoryBackend())
	server := NewTestServer(t, backend)
	volume, err := server.getOrCreateVolume(ctx, "test-vol")
	if err != nil {
		t.Fatalf("getOrCreateVolume failed: %v", err)
	}
	fixture := &heldSyncFixture{backend: backend, server: server, volume: volume, inodeID: createClosedFile(t, server, volume, name)}
	stage(fixture)

	gateEntered, gateRelease := make(chan struct{}, 1), make(chan struct{})
	backend.setGate(gateEntered, gateRelease)
	syncCtx, cancelSync := context.WithCancel(ctx)
	syncDone := make(chan error, 1)
	go func() { syncDone <- volume.Fsync(syncCtx, fixture.inodeID) }()
	select {
	case <-gateEntered:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for pack upload gate")
	}

	return fixture, func(cancel bool) error {
		if cancel {
			cancelSync()
			err := waitSyncDone(t, syncDone)
			backend.setGate(nil, nil)
			close(gateRelease)
			return err
		}
		backend.setGate(nil, nil)
		close(gateRelease)
		err := waitSyncDone(t, syncDone)
		cancelSync()
		return err
	}
}

func TestSyncFreeze_InlineFileGrownPastLimitDuringSync(t *testing.T) {
	const chunkSize = 64 * 1024
	initial := bytes.Repeat([]byte("A"), 100)
	cases := []struct {
		name        string
		writeOffset int64
		secondWrite []byte
	}{
		{name: "write_to_chunk_1", writeOffset: chunkSize, secondWrite: bytes.Repeat([]byte("B"), 100)},
		{name: "partial_chunk_0_past_inline", writeOffset: int64(len(initial)), secondWrite: bytes.Repeat([]byte("B"), 5000)},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			ctx := t.Context()
			fixture, release := startHeldSync(t, "/grow.bin", func(f *heldSyncFixture) { f.write(t, 0, initial) })
			fixture.write(t, testCase.writeOffset, testCase.secondWrite)
			if err := release(false); err != nil {
				t.Fatalf("first Fsync failed: %v", err)
			}
			if err := fixture.volume.Fsync(ctx, fixture.inodeID); err != nil {
				t.Fatalf("second Fsync failed: %v", err)
			}

			totalSize := testCase.writeOffset + int64(len(testCase.secondWrite))
			want := make([]byte, totalSize)
			copy(want[:len(initial)], initial)
			copy(want[testCase.writeOffset:], testCase.secondWrite)
			fixture.assertRead(t, want, totalSize)

			if err := fixture.server.FlushAll(ctx); err != nil {
				t.Fatalf("FlushAll failed: %v", err)
			}
			reloaded := NewTestServer(t, fixture.backend)
			if response, err := testReadFile(ctx, reloaded, "test-vol", "/grow.bin", 0, totalSize); err != nil || response.GetError() != 0 || !bytes.Equal(response.GetData(), want) {
				t.Fatalf("reloaded ReadFile = (len=%d code=%d err=%v), want %d matching bytes", len(response.GetData()), response.GetError(), err, totalSize)
			}
		})
	}
}

func TestSyncFreeze_LiveWriteDoesNotMutateFrozenSync(t *testing.T) {
	ctx := t.Context()
	first, second := bytes.Repeat([]byte("A"), 8192), bytes.Repeat([]byte("B"), 12288)
	fixture, release := startHeldSync(t, "/alias.bin", func(f *heldSyncFixture) { f.write(t, 0, first) })
	fixture.write(t, 0, second)
	if err := release(false); err != nil {
		t.Fatalf("first Fsync failed: %v", err)
	}
	// Before a second sync, committed state must match the frozen first write, not the live overwrite.
	fixture.assertRead(t, first, int64(len(second)))
	if err := fixture.volume.Fsync(ctx, fixture.inodeID); err != nil {
		t.Fatalf("second Fsync failed: %v", err)
	}
	fixture.assertRead(t, second, int64(len(second)))
}

func TestSyncFreeze_FailedSyncFoldsFrozenUnderOpen(t *testing.T) {
	const chunkSize = 64 * 1024
	ctx := t.Context()
	chunk0, chunk1Old, chunk1New := bytes.Repeat([]byte("A"), 8192), bytes.Repeat([]byte("B"), 8192), bytes.Repeat([]byte("C"), 8192)
	fixture, release := startHeldSync(t, "/fold.bin", func(f *heldSyncFixture) {
		f.write(t, 0, chunk0)
		f.write(t, chunkSize, chunk1Old)
	})
	fixture.write(t, chunkSize, chunk1New)
	if err := release(true); err == nil {
		t.Fatal("expected canceled sync to fail")
	}
	// First blocking Fsync surfaces and clears the recorded lastSyncError; the next Fsync retries.
	if err := fixture.volume.Fsync(ctx, fixture.inodeID); err == nil {
		t.Fatal("expected first Fsync after failure to report sticky sync error")
	}
	if err := fixture.volume.Fsync(ctx, fixture.inodeID); err != nil {
		t.Fatalf("retry Fsync failed: %v", err)
	}
	if staged := fixture.volume.StagedBytes(); staged != 0 {
		t.Fatalf("StagedBytes after retry = %d, want 0", staged)
	}
	want := make([]byte, chunkSize+len(chunk1New))
	copy(want[:len(chunk0)], chunk0)
	copy(want[chunkSize:], chunk1New)
	fixture.assertRead(t, want, int64(len(want)))
}
