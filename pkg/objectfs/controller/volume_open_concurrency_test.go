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
	"bytes"
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	pb "github.com/gke-labs/in-cluster-storage/pkg/api/objectfs/v1alpha1"
	walclient "github.com/gke-labs/in-cluster-storage/pkg/wal/client"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type blockedOpenHarness struct {
	server    *Server
	stream    *slowCloseStream
	started   chan struct{}
	openCount atomic.Int32
	release   func()
}

func newBlockedOpenHarness(t *testing.T, blockedVolumeID string) *blockedOpenHarness {
	t.Helper()
	releaseChannel := make(chan struct{})
	var releaseOnce, startOnce sync.Once
	harness := &blockedOpenHarness{
		stream:  &slowCloseStream{},
		started: make(chan struct{}),
		release: func() { releaseOnce.Do(func() { close(releaseChannel) }) },
	}
	harness.server = NewTestServer(
		t,
		NewMemoryBackend(),
		WithServerStreamFactory(func(volumeID string) (walclient.Stream, error) {
			if volumeID == blockedVolumeID {
				harness.openCount.Add(1)
				startOnce.Do(func() { close(harness.started) })
				<-releaseChannel
				return harness.stream, nil
			}
			return &recordingStream{}, nil
		}),
	)
	t.Cleanup(harness.release)
	return harness
}

func (h *blockedOpenHarness) startOpen(t *testing.T, ctx context.Context, volumeID string) <-chan error {
	t.Helper()
	done := make(chan error, 1)
	go func() {
		_, err := h.server.GetAttr(ctx, &pb.GetAttrRequest{VolumeId: volumeID, Inode: 1})
		done <- err
	}()
	select {
	case <-h.started:
	case <-time.After(5 * time.Second):
		h.release()
		t.Fatalf("timed out waiting for %s open to start", volumeID)
	}
	return done
}

func waitUntil(t *testing.T, description string, condition func() bool) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); {
		if condition() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", description)
}

func expectErrorCode(t *testing.T, label string, done <-chan error, want codes.Code) {
	t.Helper()
	select {
	case err := <-done:
		if status.Code(err) != want {
			t.Fatalf("%s: code=%v err=%v, want %v", label, status.Code(err), err, want)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for %s", label)
	}
}

func TestServer_SlowVolumeOpenDoesNotBlockOtherVolumesAndCoalesces(t *testing.T) {
	ctx := t.Context()
	const volumeA, volumeB = "volume-a", "volume-b"
	harness := newBlockedOpenHarness(t, volumeA)

	wantData := []byte("volume-b-hot-path-data")
	created, err := testCreateFile(ctx, harness.server, volumeB, "/hello.txt", 0644, wantData, 0, 0)
	if err != nil || created.GetError() != 0 {
		t.Fatalf("CreateFile on %s failed: err=%v errno=%d", volumeB, err, created.GetError())
	}

	initiatorContext, cancelInitiator := context.WithCancel(ctx)
	defer cancelInitiator()
	initiatorDone := harness.startOpen(t, initiatorContext, volumeA)

	if _, loaded := harness.server.loadedVolume(volumeA); loaded {
		t.Fatalf("in-flight volume %s should be hidden from loadedVolume", volumeA)
	}

	var waiterGroup sync.WaitGroup
	for index := range 4 {
		waiterGroup.Add(1)
		go func() {
			defer waiterGroup.Done()
			response, callError := harness.server.GetAttr(ctx, &pb.GetAttrRequest{VolumeId: volumeA, Inode: 1})
			if callError != nil || response.GetError() != 0 {
				t.Errorf("coalesced waiter %d on %s failed: err=%v errno=%d", index, volumeA, callError, response.GetError())
			}
		}()
	}

	waiterContext, cancelWaiter := context.WithCancel(ctx)
	defer cancelWaiter()
	cancelledWaiterDone := make(chan error, 1)
	go func() {
		_, callError := harness.server.GetAttr(waiterContext, &pb.GetAttrRequest{VolumeId: volumeA, Inode: 1})
		cancelledWaiterDone <- callError
	}()

	// Concurrent RPCs on already-open volumeB must complete without blocking on volumeA.
	volumeBContext, volumeBCancel := context.WithTimeout(ctx, 2*time.Second)
	defer volumeBCancel()
	var readGroup sync.WaitGroup
	for index := range 8 {
		readGroup.Add(1)
		go func() {
			defer readGroup.Done()
			response, readError := testReadFile(volumeBContext, harness.server, volumeB, "/hello.txt", 0, int64(len(wantData)))
			if readError != nil || response.GetError() != 0 || !bytes.Equal(response.GetData(), wantData) {
				t.Errorf("concurrent ReadFile %d on %s failed: err=%v errno=%d data=%q", index, volumeB, readError, response.GetError(), string(response.GetData()))
			}
		}()
	}
	readGroup.Wait()

	// Cancelling both initiator and waiter unblocks them promptly without aborting the shared open.
	cancelInitiator()
	expectErrorCode(t, "cancelled initiator", initiatorDone, codes.Canceled)
	cancelWaiter()
	expectErrorCode(t, "cancelled waiter", cancelledWaiterDone, codes.Canceled)

	harness.release()
	waiterGroup.Wait()
	if response, err := harness.server.GetAttr(ctx, &pb.GetAttrRequest{VolumeId: volumeA, Inode: 1}); err != nil || response.GetError() != 0 {
		t.Fatalf("post-open GetAttr on %s failed: err=%v errno=%d", volumeA, err, response.GetError())
	}
	if got := harness.openCount.Load(); got != 1 {
		t.Fatalf("volumeA open count = %d, want 1", got)
	}
}

func TestServer_FailedOpenCleansUpOpeningAndRetries(t *testing.T) {
	ctx := t.Context()
	const volumeID = "volume-retry-after-fail"
	var failOpen atomic.Bool
	failOpen.Store(true)
	var openCount atomic.Int32

	server := NewTestServer(t, NewMemoryBackend(), WithServerStreamFactory(func(string) (walclient.Stream, error) {
		openCount.Add(1)
		if failOpen.Load() {
			return nil, errors.New("transient stream open failure")
		}
		return &recordingStream{}, nil
	}))

	if _, err := server.GetAttr(ctx, &pb.GetAttrRequest{VolumeId: volumeID, Inode: 1}); err == nil {
		t.Fatal("expected first GetAttr to fail on stream open error")
	}
	server.mu.RLock()
	_, tracked := server.volumes[volumeID]
	server.mu.RUnlock()
	if tracked {
		t.Fatalf("after failed open: volume %s still tracked in server.volumes", volumeID)
	}

	failOpen.Store(false)
	if response, err := server.GetAttr(ctx, &pb.GetAttrRequest{VolumeId: volumeID, Inode: 1}); err != nil || response.GetError() != 0 {
		t.Fatalf("retry GetAttr failed: err=%v errno=%d", err, response.GetError())
	}
	if got := openCount.Load(); got != 2 {
		t.Fatalf("openCount = %d, want 2", got)
	}
}

func TestServer_InFlightOpenCoordinatesWithDeleteAndClose(t *testing.T) {
	assertDiscarded := func(t *testing.T, harness *blockedOpenHarness, openDone <-chan error, wantCode codes.Code) {
		t.Helper()
		expectErrorCode(t, "discarded open", openDone, wantCode)
		if got := harness.stream.closeCount.Load(); got != 1 {
			t.Fatalf("discarded stream closeCount = %d, want 1", got)
		}
		harness.server.mu.RLock()
		loadedCount := len(harness.server.volumes)
		harness.server.mu.RUnlock()
		if loadedCount != 0 {
			t.Fatalf("server.volumes has %d entries, want 0", loadedCount)
		}
	}

	t.Run("delete_during_open", func(t *testing.T) {
		const volumeID = "volume-delete-during-open"
		harness := newBlockedOpenHarness(t, volumeID)
		openDone := harness.startOpen(t, t.Context(), volumeID)

		deleteDone := make(chan error, 1)
		go func() {
			_, err := harness.server.DeleteVolume(t.Context(), &pb.DeleteVolumeRequest{VolumeId: volumeID})
			deleteDone <- err
		}()
		waitUntil(t, "unloadLoadedVolume to mark in-flight open deleted", func() bool {
			harness.server.mu.RLock()
			defer harness.server.mu.RUnlock()
			state := harness.server.volumes[volumeID]
			return state != nil && state.done != nil && state.deleted
		})
		harness.release()
		if err := <-deleteDone; err != nil {
			t.Fatalf("DeleteVolume failed: %v", err)
		}
		assertDiscarded(t, harness, openDone, codes.NotFound)
	})

	t.Run("close_during_open", func(t *testing.T) {
		const volumeID = "volume-close-during-open"
		harness := newBlockedOpenHarness(t, volumeID)
		openDone := harness.startOpen(t, t.Context(), volumeID)

		closeDone := make(chan error, 1)
		go func() { closeDone <- harness.server.Close() }()
		waitUntil(t, "Server.Close to mark server closed", func() bool {
			harness.server.mu.RLock()
			defer harness.server.mu.RUnlock()
			return harness.server.closed
		})
		harness.release()
		if err := <-closeDone; err != nil {
			t.Fatalf("Server.Close failed: %v", err)
		}
		assertDiscarded(t, harness, openDone, codes.Unavailable)
		if _, err := harness.server.GetAttr(t.Context(), &pb.GetAttrRequest{VolumeId: volumeID, Inode: 1}); status.Code(err) != codes.Unavailable {
			t.Fatalf("GetAttr after Close: code=%v err=%v, want Unavailable", status.Code(err), err)
		}
	})
}
