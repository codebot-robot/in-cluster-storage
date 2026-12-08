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
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	pb "github.com/gke-labs/in-cluster-storage/pkg/api/objectfs/v1alpha1"
	"github.com/gke-labs/in-cluster-storage/pkg/objectfs/blob"
	"github.com/gke-labs/in-cluster-storage/pkg/wal/buffer/buffertest"
	walclient "github.com/gke-labs/in-cluster-storage/pkg/wal/client"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

type blockingPackReadBackend struct {
	ObjectStorageBackend
	refreshEntered  chan struct{}
	readFileEntered chan struct{}
	release         chan struct{}
	refreshReads    atomic.Int64
	readFileReads   atomic.Int64
}

func (b *blockingPackReadBackend) GetObject(ctx context.Context, volumeID, key string, offset, length int64, writer io.Writer) error {
	if strings.HasSuffix(key, ".pack") {
		if strings.HasPrefix(key, "blobs/pack-") {
			b.refreshReads.Add(1)
			select {
			case b.refreshEntered <- struct{}{}:
			default:
			}
		} else {
			b.readFileReads.Add(1)
			select {
			case b.readFileEntered <- struct{}{}:
			default:
			}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-b.release:
		}
	}
	return b.ObjectStorageBackend.GetObject(ctx, volumeID, key, offset, length, writer)
}

func TestGetBlobAndReadFile_ShutdownReachesGracefulStopAndReleasesWriterLock(t *testing.T) {
	ctx := t.Context()
	backend := NewMemoryBackend()
	// Seed more unindexed packs than Store.RefreshIndexes's 16-way concurrency
	// limit so the test verifies shutdown stops the refresh before reading all packs.
	const placeholderPackCount = 24
	for i := range placeholderPackCount {
		key := fmt.Sprintf("blobs/pack-%02d.pack", i)
		if _, err := backend.PutObject(ctx, "", key, blob.NewByteStreamFromBytes([]byte("pack-placeholder"))); err != nil {
			t.Fatalf("PutObject(%s) failed: %v", key, err)
		}
	}

	clock := &testClock{now: time.Date(2026, 12, 8, 2, 15, 44, 0, time.UTC)}
	bufferTest, _ := buffertest.Start(ctx, t,
		buffertest.WithBackend(backend),
		buffertest.WithWriterLockGrace(15*time.Second),
		buffertest.WithClock(clock),
	)
	walOptions := func() []ServerOption {
		return []ServerOption{
			WithServerWAL(t.TempDir(), bufferTest.Target, walclient.Witness),
			WithServerWALClient(bufferTest.Client),
			WithServerWALDialOptions(bufferTest.DialOpts...),
		}
	}

	blockingBackend := &blockingPackReadBackend{
		ObjectStorageBackend: backend,
		refreshEntered:       make(chan struct{}, 1),
		readFileEntered:      make(chan struct{}, 1),
		release:              make(chan struct{}),
	}
	t.Cleanup(func() { close(blockingBackend.release) })

	server1 := NewTestServer(t, blockingBackend, walOptions()...)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen failed: %v", err)
	}
	grpcServer := grpc.NewServer()
	pb.RegisterObjectFSControllerServer(grpcServer, server1)
	serveErrors := make(chan error, 1)
	go func() { serveErrors <- grpcServer.Serve(listener) }()
	connection, err := grpc.NewClient(listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("grpc.NewClient failed: %v", err)
	}
	t.Cleanup(func() {
		if err := connection.Close(); err != nil {
			t.Errorf("connection.Close error: %v", err)
		}
		grpcServer.Stop()
		if err := listener.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
			t.Errorf("listener.Close error: %v", err)
		}
	})
	client := pb.NewObjectFSControllerClient(connection)

	// Open a volume, flush a chunked file to a pack so server1 holds the WAL writer lock,
	// and evict the local pack cache so ReadFile must read the pack from object storage.
	volumeID := "test-read-shutdown-volume"
	payload := bytes.Repeat([]byte("cold-chunk-data-"), 4096)
	created, err := testCreateFile(ctx, server1, volumeID, "/cold.bin", 0644, payload, 0, 0)
	if err != nil || created.GetError() != 0 {
		t.Fatalf("CreateFile failed: err=%v code=%d", err, created.GetError())
	}
	inodeID := created.GetAttr().GetInode().GetIno()
	if response, err := server1.Fsync(ctx, &pb.FsyncRequest{VolumeId: volumeID, Inode: inodeID, Blocking: true}); err != nil || response.GetError() != 0 {
		t.Fatalf("Fsync failed: err=%v code=%d", err, response.GetError())
	}
	volume, err := server1.getOrCreateVolume(ctx, volumeID)
	if err != nil {
		t.Fatalf("getOrCreateVolume failed: %v", err)
	}
	volume.evictAllUploadedPacksForTest()

	// Start both a cold GetBlob (blocked in RefreshIndexes) and a cold ReadFile (blocked in pack read).
	missingSHA := fmt.Sprintf("%x", sha256.Sum256([]byte("cold-blob-triggers-refresh")))
	blobStream, err := client.GetBlob(ctx, &pb.GetBlobRequest{Sha256: missingSHA})
	if err != nil {
		t.Fatalf("client.GetBlob failed: %v", err)
	}
	getBlobEnded := make(chan error, 1)
	go func() { _, err := blobStream.Recv(); getBlobEnded <- err }()
	readRequest := &pb.ReadFileRequest{VolumeId: volumeID, Inode: inodeID, Offset: 0, Size: int64(len(payload))}
	readFileEnded := make(chan error, 1)
	go func() { _, err := client.ReadFile(ctx, readRequest); readFileEnded <- err }()
	for _, entered := range []chan struct{}{blockingBackend.refreshEntered, blockingBackend.readFileEntered} {
		select {
		case <-entered:
		case <-time.After(5 * time.Second):
			t.Fatal("in-flight reads did not reach object store pack reads within 5s")
		}
	}

	// Follow the SIGTERM sequence in cmd/objectfs-controller/main.go.
	server1.BeginShutdown()
	stopped := make(chan struct{})
	go func() { grpcServer.GracefulStop(); close(stopped) }()
	select {
	case <-stopped:
	case <-time.After(time.Second):
		t.Fatal("GracefulStop did not return within 1s while GetBlob and ReadFile were blocked in object store")
	}
	if err := <-serveErrors; err != nil {
		t.Fatalf("grpcServer.Serve error: %v", err)
	}
	if err := <-getBlobEnded; status.Code(err) != codes.Unavailable {
		t.Fatalf("in-flight GetBlob status = %v, want Unavailable (err: %v)", status.Code(err), err)
	}
	if err := <-readFileEnded; status.Code(err) != codes.Unavailable {
		t.Fatalf("in-flight ReadFile status = %v, want Unavailable (err: %v)", status.Code(err), err)
	}
	if reads := blockingBackend.readFileReads.Load(); reads != 1 {
		t.Fatalf("ReadFile pack reads = %d, want 1", reads)
	}
	refreshReads := blockingBackend.refreshReads.Load()
	if refreshReads < 1 || refreshReads >= placeholderPackCount {
		t.Fatalf("RefreshIndexes pack reads = %d, want in [1, %d) so refresh stops early on shutdown", refreshReads, placeholderPackCount)
	}
	if err := server1.GetBlob(&pb.GetBlobRequest{Sha256: missingSHA}, &testGetBlobServer{ctx: ctx}); status.Code(err) != codes.Unavailable {
		t.Fatalf("post-shutdown GetBlob status = %v, want Unavailable (err: %v)", status.Code(err), err)
	}
	if reads := blockingBackend.refreshReads.Load(); reads != refreshReads {
		t.Fatalf("post-shutdown GetBlob issued %d additional refresh pack reads, want 0", reads-refreshReads)
	}
	if _, err := server1.ReadFile(ctx, readRequest); status.Code(err) != codes.Unavailable {
		t.Fatalf("post-shutdown ReadFile status = %v, want Unavailable (err: %v)", status.Code(err), err)
	}
	if err := server1.Shutdown(ctx, 5*time.Second, time.Second); err != nil {
		t.Fatalf("server1.Shutdown failed: %v", err)
	}

	// Replacement controller with a distinct client ID; the frozen clock has not advanced,
	// so opening the volume succeeds immediately only because server1 released the writer lock.
	walDirectory2 := t.TempDir()
	server2 := NewTestServer(t, backend, append(walOptions(), WithServerStreamFactory(func(volumeID string) (walclient.Stream, error) {
		return walclient.Open(ctx, walDirectory2, StreamIDForVolume(volumeID), bufferTest.Target,
			walclient.WithGRPCClient(bufferTest.Client), walclient.WithDialOptions(bufferTest.DialOpts...),
			walclient.WithoutFsync(), walclient.WithClientID("controller-restarted"))
	}))...)
	if response, err := testReadFile(ctx, server2, volumeID, "/cold.bin", 0, int64(len(payload))); err != nil || response.GetError() != 0 || !bytes.Equal(response.GetData(), payload) {
		t.Fatalf("ReadFile on replacement controller failed: err=%v code=%d len=%d", err, response.GetError(), len(response.GetData()))
	}
}

type shutdownAfterFirstChunkStream struct {
	testGetBlobServer
	onFirstChunk func()
}

func (s *shutdownAfterFirstChunkStream) Send(response *pb.GetBlobResponse) error {
	if err := s.testGetBlobServer.Send(response); err != nil {
		return err
	}
	if len(s.chunks) == 1 && s.onFirstChunk != nil {
		s.onFirstChunk()
	}
	return nil
}

func TestGetBlob_ShutdownBetweenChunks(t *testing.T) {
	ctx := t.Context()
	server := NewTestServer(t, NewMemoryBackend())
	payload := bytes.Repeat([]byte("chunk-data-"), 16*1024)
	sha := fmt.Sprintf("%x", sha256.Sum256(payload))
	if err := server.blobStore.PutBlobs(ctx, map[string]blob.ByteStream{sha: blob.NewByteStreamFromBytes(payload)}); err != nil {
		t.Fatalf("PutBlobs failed: %v", err)
	}

	stream := &shutdownAfterFirstChunkStream{
		testGetBlobServer: testGetBlobServer{ctx: ctx},
		onFirstChunk:      server.BeginShutdown,
	}
	if err := server.GetBlob(&pb.GetBlobRequest{Sha256: sha}, stream); status.Code(err) != codes.Unavailable {
		t.Fatalf("GetBlob status = %v, want Unavailable (err: %v)", status.Code(err), err)
	}
	if len(stream.chunks) != 1 {
		t.Fatalf("chunks received = %d, want 1", len(stream.chunks))
	}
}
