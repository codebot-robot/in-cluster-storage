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
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	pb "github.com/gke-labs/in-cluster-storage/pkg/api/objectfs/v1alpha1"
	walpb "github.com/gke-labs/in-cluster-storage/pkg/api/wal/v1alpha1"
	"github.com/gke-labs/in-cluster-storage/pkg/grpcutil"
	"github.com/gke-labs/in-cluster-storage/pkg/objectfs/blob"
	"github.com/gke-labs/in-cluster-storage/pkg/wal/buffer/buffertest"
	walclient "github.com/gke-labs/in-cluster-storage/pkg/wal/client"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type slowCloseStream struct {
	recordingStream
	closeDelay time.Duration
	closeError error
	closeCount atomic.Int64
}

func (s *slowCloseStream) Close() error {
	s.closeCount.Add(1)
	time.Sleep(s.closeDelay)
	return s.closeError
}

func TestServer_Close_ClosesVolumesConcurrently(t *testing.T) {
	const (
		volumeCount      = 8
		streamCloseDelay = 200 * time.Millisecond
		maxCloseDuration = 800 * time.Millisecond
	)

	injectedError := errors.New("stream close failed")
	streamsByVolume := make(map[string]*slowCloseStream, volumeCount)
	for i := range volumeCount {
		volumeID := fmt.Sprintf("volume-%d", i)
		var closeError error
		if i == 3 {
			closeError = injectedError
		}
		streamsByVolume[volumeID] = &slowCloseStream{
			closeDelay: streamCloseDelay,
			closeError: closeError,
		}
	}

	server := NewServer(
		NewMemoryBackend(),
		WithServerMetadataDir(t.TempDir()),
		WithServerStreamFactory(func(volumeID string) (walclient.Stream, error) {
			stream, ok := streamsByVolume[volumeID]
			if !ok {
				return nil, fmt.Errorf("unexpected volume %s", volumeID)
			}
			return stream, nil
		}),
	)
	if err := server.Start(t.Context()); err != nil {
		t.Fatalf("server.Start failed: %v", err)
	}
	t.Cleanup(func() {
		if err := server.Close(); err != nil && !errors.Is(err, injectedError) {
			t.Errorf("server.Close failed on cleanup: %v", err)
		}
	})

	for i := range volumeCount {
		volumeID := fmt.Sprintf("volume-%d", i)
		if _, err := server.GetVolume(volumeID); err != nil {
			t.Fatalf("GetVolume(%s) failed: %v", volumeID, err)
		}
	}

	start := time.Now()
	closeError := server.Close()
	elapsed := time.Since(start)

	if !errors.Is(closeError, injectedError) {
		t.Fatalf("expected Server.Close error to contain %v, got %v", injectedError, closeError)
	}
	for volumeID, stream := range streamsByVolume {
		if calls := stream.closeCount.Load(); calls != 1 {
			t.Errorf("stream %s: expected Close to be called once, got %d", volumeID, calls)
		}
	}
	if elapsed >= maxCloseDuration {
		t.Fatalf("Server.Close took %v, want less than %v", elapsed, maxCloseDuration)
	}
}

const writerLockGracePeriod = 15 * time.Second

type killableWalBufferClient struct {
	walpb.WalBufferClient
	mu          sync.Mutex
	killed      bool
	partitioned atomic.Bool
	cancels     []context.CancelFunc
}

type partitionableAppendStream struct {
	walpb.WalBuffer_AppendClient
	partitioned *atomic.Bool
	clientCtx   context.Context
}

func (s *partitionableAppendStream) Send(req *walpb.AppendRequest) error {
	if s.partitioned.Load() {
		return nil
	}
	return s.WalBuffer_AppendClient.Send(req)
}

func (s *partitionableAppendStream) Recv() (*walpb.AppendResponse, error) {
	if s.partitioned.Load() {
		<-s.clientCtx.Done()
		return nil, s.clientCtx.Err()
	}
	resp, err := s.WalBuffer_AppendClient.Recv()
	if err != nil && s.partitioned.Load() {
		<-s.clientCtx.Done()
		return nil, s.clientCtx.Err()
	}
	return resp, err
}

func (c *killableWalBufferClient) Append(ctx context.Context, opts ...grpc.CallOption) (walpb.WalBuffer_AppendClient, error) {
	c.mu.Lock()
	if c.killed {
		c.mu.Unlock()
		return nil, status.Error(codes.Unavailable, "client killed")
	}
	streamCtx, cancel := context.WithCancel(ctx)
	c.cancels = append(c.cancels, cancel)
	c.mu.Unlock()
	stream, err := c.WalBufferClient.Append(streamCtx, opts...)
	if err != nil {
		return nil, err
	}
	return &partitionableAppendStream{
		WalBuffer_AppendClient: stream,
		partitioned:            &c.partitioned,
		clientCtx:              ctx,
	}, nil
}

func (c *killableWalBufferClient) Kill() {
	c.mu.Lock()
	c.killed = true
	cancels := c.cancels
	c.cancels = nil
	c.mu.Unlock()
	for _, cancel := range cancels {
		cancel()
	}
}

// SilentPartition ends the server-side Append streams while keeping the client
// side hanging without error, matching a silent network partition where the
// client still believes its session is active.
func (c *killableWalBufferClient) SilentPartition() {
	c.partitioned.Store(true)
	c.Kill()
}

type writerLockHarness struct {
	t          *testing.T
	backend    *MemoryBackend
	clock      *testClock
	bufferTest *buffertest.BufferTest
	killClient *killableWalBufferClient
	server1    *Server
	volumeID   string
	data       []byte
	onPackPut  atomic.Pointer[func()]
}

func startWriterLockHarness(t *testing.T, volumeID string, data []byte) *writerLockHarness {
	t.Helper()
	ctx := t.Context()
	backend := NewMemoryBackend()
	clock := &testClock{now: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
	bufferTest, _ := buffertest.Start(ctx, t,
		buffertest.WithBackend(backend),
		buffertest.WithWriterLockGrace(writerLockGracePeriod),
		buffertest.WithClock(clock),
	)

	h := &writerLockHarness{
		t:          t,
		backend:    backend,
		clock:      clock,
		bufferTest: bufferTest,
		killClient: &killableWalBufferClient{WalBufferClient: bufferTest.Client},
		volumeID:   volumeID,
		data:       data,
	}
	h.server1 = h.startServer(WithServerWALClient(h.killClient))
	writeSyncedFile(t, h.server1, volumeID, "/hello.txt", data)
	return h
}

func writeSyncedFile(t *testing.T, server *Server, volumeID, path string, data []byte) {
	t.Helper()
	ctx := t.Context()
	created, err := testCreateFile(ctx, server, volumeID, path, 0644, data, 0, 0)
	if err != nil || created.GetError() != 0 {
		t.Fatalf("CreateFile(%s): err=%v code=%d", path, err, created.GetError())
	}
	if response, err := server.Fsync(ctx, &pb.FsyncRequest{VolumeId: volumeID, Inode: created.GetAttr().GetInode().GetIno(), Blocking: true}); err != nil || response.GetError() != 0 {
		t.Fatalf("Fsync(%s): err=%v code=%d", path, err, response.GetError())
	}
}

func (h *writerLockHarness) startServer(extraOptions ...ServerOption) *Server {
	h.t.Helper()
	options := append([]ServerOption{
		WithServerWAL(h.t.TempDir(), h.bufferTest.Target, walclient.Witness),
		WithServerWALClient(h.bufferTest.Client),
		WithServerWALDialOptions(h.bufferTest.DialOpts...),
		WithServerMetadataDir(h.t.TempDir()),
		WithServerWithoutFsync(),
	}, extraOptions...)
	backend := &putObjectHookBackend{
		ObjectStorageBackend: h.backend,
		onPutObject: func(ctx context.Context, volumeID, key string, stream blob.ByteStream) (blob.ObjectVersion, error) {
			version, err := h.backend.PutObject(ctx, volumeID, key, stream)
			if err == nil && strings.HasPrefix(key, "packs/") && strings.HasSuffix(key, ".pack") {
				if hook := h.onPackPut.Swap(nil); hook != nil {
					(*hook)()
				}
			}
			return version, err
		},
	}
	server := NewServer(backend, options...)
	if err := server.Start(h.t.Context()); err != nil {
		h.t.Fatalf("server.Start failed: %v", err)
	}
	h.t.Cleanup(func() {
		if err := server.Close(); err != nil {
			h.t.Errorf("server.Close failed: %v", err)
		}
	})
	return server
}

func (h *writerLockHarness) startReplacement(clientID string) *Server {
	h.t.Helper()
	walDir := h.t.TempDir()
	return h.startServer(WithServerStreamFactory(func(volumeID string) (walclient.Stream, error) {
		return walclient.Open(h.t.Context(), walDir, StreamIDForVolume(volumeID), h.bufferTest.Target,
			walclient.WithGRPCClient(h.bufferTest.Client),
			walclient.WithDialOptions(h.bufferTest.DialOpts...),
			walclient.WithoutFsync(),
			walclient.WithClientID(clientID),
		)
	}))
}

func TestServer_ShutdownReleasesWriterLockForRestartedController(t *testing.T) {
	ctx := t.Context()
	h := startWriterLockHarness(t, "test-restart-writer-lock-volume", []byte("persisted before clean shutdown"))

	shutdownCtx, shutdownCancel := context.WithTimeout(ctx, 5*time.Second)
	defer shutdownCancel()
	if err := h.server1.Shutdown(shutdownCtx, 5*time.Second, time.Second); err != nil {
		t.Fatalf("server1.Shutdown failed: %v", err)
	}

	// Second controller with a distinct client ID; the clock does not advance, so the
	// first read succeeds at once only because server1 released the writer lock on shutdown.
	server2 := h.startReplacement("controller-restarted")
	response, err := testReadFile(ctx, server2, h.volumeID, "/hello.txt", 0, int64(len(h.data)))
	if err != nil || response.GetError() != 0 || !bytes.Equal(response.GetData(), h.data) {
		t.Fatalf("ReadFile on restarted server failed: err=%v code=%d data=%q", err, response.GetError(), string(response.GetData()))
	}
}

func TestServer_UncleanTerminationHitsWriterLockGracePeriod(t *testing.T) {
	ctx := t.Context()
	h := startWriterLockHarness(t, "test-unclean-kill-writer-lock-volume", []byte("persisted before unclean kill"))

	// Simulate SIGKILL/crash before Shutdown/Close: cancel server1's WAL Append
	// stream without CloseSend so wal-buffer detaches it with released=false.
	h.killClient.Kill()

	server2 := h.startReplacement("controller-restarted")
	lookup := func() error {
		_, err := server2.Lookup(ctx, &pb.LookupRequest{
			VolumeId:    h.volumeID,
			ParentInode: 1,
			Name:        "hello.txt",
		})
		return err
	}
	assertReserved := func(step string, err error, wantDelay time.Duration) {
		t.Helper()
		if status.Code(err) != codes.Unavailable {
			t.Fatalf("%s: code=%v err=%v, want Unavailable", step, status.Code(err), err)
		}
		if !strings.Contains(err.Error(), "stream writer lock is reserved for its previous holder") {
			t.Fatalf("%s: err=%q, want writer lock grace period refusal", step, err)
		}
		if delay, resend := grpcutil.ResendDelay(err); !resend || delay != wantDelay {
			t.Fatalf("%s: ResendDelay=(%v, %v), want (%v, true)", step, delay, resend, wantDelay)
		}
	}

	// Wait briefly for wal-buffer to process server1's canceled stream (moving from
	// active holder to grace-period reservation).
	var err error
	for deadline := time.Now().Add(2 * time.Second); time.Now().Before(deadline); {
		err = lookup()
		if err == nil || !strings.Contains(err.Error(), "held by another client") {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	assertReserved("at +0s", err, writerLockGracePeriod)

	h.clock.Advance(14 * time.Second)
	assertReserved("at +14s", lookup(), time.Second)

	h.clock.Advance(time.Second)
	response, err := testReadFile(ctx, server2, h.volumeID, "/hello.txt", 0, int64(len(h.data)))
	if err != nil || response.GetError() != 0 || !bytes.Equal(response.GetData(), h.data) {
		t.Fatalf("ReadFile after grace period failed: err=%v code=%d data=%q", err, response.GetError(), string(response.GetData()))
	}
}

func listVolumePacks(t *testing.T, backend ObjectStorageBackend, volumeID string) []string {
	t.Helper()
	var keys []string
	for entry, err := range backend.ListObjects(t.Context(), "", "packs/"+volumeID+"/") {
		if err != nil {
			t.Fatalf("ListObjects: %v", err)
		}
		keys = append(keys, entry.Key)
	}
	return keys
}

func TestServer_CompactPacks_RequiresWriterLock(t *testing.T) {
	ctx := t.Context()
	const volumeID = "test-compact-writer-lock"
	harness := startWriterLockHarness(t, volumeID, bytes.Repeat([]byte("1"), 8*1024))
	writeSyncedFile(t, harness.server1, volumeID, "/file2.txt", bytes.Repeat([]byte("2"), 8*1024))
	inputPacks := listVolumePacks(t, harness.backend, volumeID)
	if len(inputPacks) != 2 {
		t.Fatalf("input packs = %v, want 2", inputPacks)
	}
	request := &pb.CompactPacksRequest{VolumeId: volumeID, MaxInputPackBytes: 100 * 1024, TargetPackBytes: 1024 * 1024}

	// Silently partitioning the controller after upload aborts before deleting any input pack.
	partition := func() {
		harness.killClient.SilentPartition()
	}
	harness.onPackPut.Store(&partition)
	if _, err := harness.server1.CompactPacks(ctx, request); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("mid-upload partition CompactPacks error = %v, want FailedPrecondition", err)
	}
	packsAfterAbort := listVolumePacks(t, harness.backend, volumeID)
	if len(packsAfterAbort) != 3 || !slices.Contains(packsAfterAbort, inputPacks[0]) || !slices.Contains(packsAfterAbort, inputPacks[1]) {
		t.Fatalf("packs after mid-upload abort = %v, want inputs %v plus output pack", packsAfterAbort, inputPacks)
	}

	// After the grace period, the replacement owner refreshes its indexes and compacts to one pack.
	harness.clock.Advance(writerLockGracePeriod + time.Second)
	server2 := harness.startReplacement("controller-new-owner")
	writeSyncedFile(t, server2, volumeID, "/file3.txt", bytes.Repeat([]byte("3"), 8*1024))
	if err := server2.blobStore.RefreshIndexes(ctx); err != nil {
		t.Fatalf("RefreshIndexes: %v", err)
	}
	if response, err := server2.CompactPacks(ctx, request); err != nil || response.GetOutputPackKey() == "" {
		t.Fatalf("owner CompactPacks = (%+v, %v), want merged output pack", response, err)
	}
	if remaining := listVolumePacks(t, harness.backend, volumeID); len(remaining) != 1 {
		t.Fatalf("packs after owner compaction = %v, want 1", remaining)
	}
}
