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

package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	pb "github.com/gke-labs/in-cluster-storage/pkg/api/objectfs/v1alpha1"
	"github.com/gke-labs/in-cluster-storage/pkg/objectfs/blob"
	"github.com/gke-labs/in-cluster-storage/pkg/objectfs/controller"
	"github.com/gke-labs/in-cluster-storage/pkg/wal/buffer/buffertest"
	walclient "github.com/gke-labs/in-cluster-storage/pkg/wal/client"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

type blockingPackReadBackend struct {
	controller.ObjectStorageBackend
	armed            atomic.Bool
	activeReads      atomic.Int64
	blobPackKey      string
	filePackKey      string
	getBlobEntered   chan struct{}
	readFileEntered  chan struct{}
	readFileCanceled chan struct{}
	allowUnwind      chan struct{}
	release          chan struct{}
}

func (b *blockingPackReadBackend) GetObject(ctx context.Context, volumeID, key string, offset, length int64, writer io.Writer) error {
	if b.armed.Load() && (key == b.blobPackKey || key == b.filePackKey) {
		b.activeReads.Add(1)
		defer b.activeReads.Add(-1)
		entered := b.readFileEntered
		if key == b.blobPackKey {
			entered = b.getBlobEntered
		}
		select {
		case entered <- struct{}{}:
		default:
		}
		select {
		case <-ctx.Done():
			if key == b.filePackKey {
				select {
				case b.readFileCanceled <- struct{}{}:
				default:
				}
				<-b.allowUnwind
			}
			return ctx.Err()
		case <-b.release:
		}
	}
	return b.ObjectStorageBackend.GetObject(ctx, volumeID, key, offset, length, writer)
}

type blockingCSIIdentityServer struct {
	csi.UnimplementedIdentityServer
	entered chan struct{}
}

func (s *blockingCSIIdentityServer) Probe(ctx context.Context, _ *csi.ProbeRequest) (*csi.ProbeResponse, error) {
	select {
	case s.entered <- struct{}{}:
	default:
	}
	<-ctx.Done()
	return nil, status.FromContextError(ctx.Err()).Err()
}

func startTestGRPC(t *testing.T, register func(*grpc.Server)) (*grpc.Server, *grpc.ClientConn, chan error) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen failed: %v", err)
	}
	grpcServer := newGRPCServer()
	register(grpcServer)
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
	return grpcServer, connection, serveErrors
}

func newShutdownTestServer(t *testing.T, backend controller.ObjectStorageBackend, bufferTest *buffertest.BufferTest, clientID string) *controller.Server {
	t.Helper()
	ctx := t.Context()
	walDirectory := t.TempDir()
	server := controller.NewServer(backend,
		controller.WithServerMetadataDir(t.TempDir()),
		controller.WithServerWithoutFsync(),
		controller.WithServerWAL(walDirectory, bufferTest.Target, walclient.Witness),
		controller.WithServerWALClient(bufferTest.Client),
		controller.WithServerWALDialOptions(bufferTest.DialOpts...),
		controller.WithServerStreamFactory(func(volumeID string) (walclient.Stream, error) {
			return walclient.Open(ctx, walDirectory, controller.StreamIDForVolume(volumeID), bufferTest.Target,
				walclient.WithGRPCClient(bufferTest.Client), walclient.WithDialOptions(bufferTest.DialOpts...),
				walclient.WithoutFsync(), walclient.WithClientID(clientID))
		}),
	)
	if err := server.Start(ctx); err != nil {
		t.Fatalf("server.Start(%s) failed: %v", clientID, err)
	}
	t.Cleanup(func() {
		if err := server.Close(); err != nil {
			t.Errorf("server.Close(%s) error: %v", clientID, err)
		}
	})
	return server
}

func TestShutdown_GracefulStopDeadlineForcesStopAndReleasesWriterLock(t *testing.T) {
	ctx := t.Context()
	backend := controller.NewMemoryBackend()
	clock := buffertest.NewFakeClock(time.Date(2026, 12, 12, 0, 0, 0, 0, time.UTC))
	bufferTest, _ := buffertest.Start(ctx, t,
		buffertest.WithBackend(backend),
		buffertest.WithWriterLockGrace(15*time.Second),
		buffertest.WithClock(clock),
	)

	// Seed a chunked file and flush it to object storage, then shut down so the
	// seeding controller releases its writer lock and server1 starts with a cold pack cache.
	volumeID := "test-shutdown-stop-volume"
	payload := bytes.Repeat([]byte("cold-chunk-data-"), 4096)
	seedServer := newShutdownTestServer(t, backend, bufferTest, "controller-seed")
	created, err := seedServer.CreateFile(ctx, &pb.CreateFileRequest{VolumeId: volumeID, ParentInode: 1, Name: "cold.bin", Mode: 0644})
	if err != nil || created.GetError() != 0 {
		t.Fatalf("CreateFile failed: err=%v code=%d", err, created.GetError())
	}
	inodeID := created.GetAttr().GetInode().GetIno()
	if response, err := seedServer.WriteFile(ctx, &pb.WriteFileRequest{VolumeId: volumeID, Inode: inodeID, Offset: 0, Data: payload, WriteMode: pb.WriteMode_FSYNC}); err != nil || response.GetError() != 0 {
		t.Fatalf("WriteFile failed: err=%v code=%d", err, response.GetError())
	}
	if response, err := seedServer.Fsync(ctx, &pb.FsyncRequest{VolumeId: volumeID, Inode: inodeID, Blocking: true}); err != nil || response.GetError() != 0 {
		t.Fatalf("Fsync failed: err=%v code=%d", err, response.GetError())
	}
	if err := seedServer.Shutdown(ctx, 5*time.Second, time.Second); err != nil {
		t.Fatalf("seedServer.Shutdown failed: %v", err)
	}
	fileEntries, err := backend.ListObjects(ctx, "", "blobs/")
	if err != nil || len(fileEntries) != 1 {
		t.Fatalf("ListObjects after file seed = (%d entries, %v), want 1 pack", len(fileEntries), err)
	}
	filePackKey := fileEntries[0].Key

	// Seed a second packed blob so GetBlob reads a distinct pack from object storage.
	blobPayload := bytes.Repeat([]byte("packed-blob-data-"), 1024)
	blobSHA := fmt.Sprintf("%x", sha256.Sum256(blobPayload))
	if err := blob.NewStore(backend, 1024*1024).PutBlobs(ctx, map[string]blob.ByteStream{blobSHA: blob.NewByteStreamFromBytes(blobPayload)}); err != nil {
		t.Fatalf("PutBlobs failed: %v", err)
	}
	allEntries, err := backend.ListObjects(ctx, "", "blobs/")
	if err != nil || len(allEntries) != 2 {
		t.Fatalf("ListObjects after blob seed = (%d entries, %v), want 2 packs", len(allEntries), err)
	}
	blobPackKey := allEntries[0].Key
	if blobPackKey == filePackKey {
		blobPackKey = allEntries[1].Key
	}

	blockingBackend := &blockingPackReadBackend{
		ObjectStorageBackend: backend,
		blobPackKey:          blobPackKey,
		filePackKey:          filePackKey,
		getBlobEntered:       make(chan struct{}, 1),
		readFileEntered:      make(chan struct{}, 1),
		readFileCanceled:     make(chan struct{}, 1),
		allowUnwind:          make(chan struct{}),
		release:              make(chan struct{}),
	}
	server1 := newShutdownTestServer(t, blockingBackend, bufferTest, "controller-1")
	csiHandler := &blockingCSIIdentityServer{entered: make(chan struct{}, 1)}

	grpcServer, connection, serveErrors := startTestGRPC(t, func(s *grpc.Server) { pb.RegisterObjectFSControllerServer(s, server1) })
	csiServer, csiConnection, csiServeErrors := startTestGRPC(t, func(s *grpc.Server) { csi.RegisterIdentityServer(s, csiHandler) })
	var unwindOnce, releaseOnce sync.Once
	allowUnwind := func() { unwindOnce.Do(func() { close(blockingBackend.allowUnwind) }) }
	t.Cleanup(func() {
		releaseOnce.Do(func() { close(blockingBackend.release) })
		allowUnwind()
	})
	client := pb.NewObjectFSControllerClient(connection)
	csiClient := csi.NewIdentityClient(csiConnection)

	// Wait for startup index refresh and open the volume so server1 holds the WAL writer lock.
	if _, err := client.ListBlobs(ctx, &pb.ListBlobsRequest{}); err != nil {
		t.Fatalf("ListBlobs failed: %v", err)
	}
	if response, err := client.Lookup(ctx, &pb.LookupRequest{VolumeId: volumeID, ParentInode: 1, Name: "cold.bin"}); err != nil || response.GetError() != 0 {
		t.Fatalf("Lookup failed: err=%v code=%d", err, response.GetError())
	}

	// Arm blocking on pack reads and start GetBlob, ReadFile, and CSI Probe through gRPC.
	blockingBackend.armed.Store(true)
	blobStream, err := client.GetBlob(ctx, &pb.GetBlobRequest{Sha256: blobSHA})
	if err != nil {
		t.Fatalf("client.GetBlob failed: %v", err)
	}
	getBlobEnded, readFileEnded, csiProbeEnded := make(chan error, 1), make(chan error, 1), make(chan error, 1)
	go func() { _, receiveErr := blobStream.Recv(); getBlobEnded <- receiveErr }()
	go func() {
		_, readErr := client.ReadFile(ctx, &pb.ReadFileRequest{VolumeId: volumeID, Inode: inodeID, Offset: 0, Size: int64(len(payload))})
		readFileEnded <- readErr
	}()
	go func() { _, probeErr := csiClient.Probe(ctx, &csi.ProbeRequest{}); csiProbeEnded <- probeErr }()
	for _, entered := range []chan struct{}{blockingBackend.getBlobEntered, blockingBackend.readFileEntered, csiHandler.entered} {
		select {
		case <-entered:
		case <-time.After(5 * time.Second):
			t.Fatal("in-flight RPCs did not reach blocking points within 5s")
		}
	}

	// Execute the SIGTERM path through the same shutdown function run() calls.
	// Deadline < 2*grpcGracefulStopTimeout verifies CSI and ObjectFS stop concurrently.
	deadline := grpcGracefulStopTimeout + 1500*time.Millisecond
	shutdownTimer := time.NewTimer(deadline)
	defer shutdownTimer.Stop()

	stopDone := make(chan struct{})
	go func() {
		stopControllerServers(ctx, server1, grpcServer, csiServer)
		close(stopDone)
	}()

	select {
	case <-blockingBackend.readFileCanceled:
	case <-shutdownTimer.C:
		t.Fatalf("in-flight ReadFile was not cancelled within %v", deadline)
	}
	// With grpc.WaitForHandlers(true), Serve must not unblock while ReadFile is still unwinding.
	select {
	case serveErr := <-serveErrors:
		t.Fatalf("grpcServer.Serve returned (%v) while ReadFile handler was still running", serveErr)
	case <-time.After(50 * time.Millisecond):
	}
	allowUnwind()

	for _, serve := range []struct {
		name string
		errs chan error
	}{{"objectfs", serveErrors}, {"csi", csiServeErrors}} {
		select {
		case serveErr := <-serve.errs:
			if serveErr != nil {
				t.Fatalf("%s Serve error: %v", serve.name, serveErr)
			}
		case <-shutdownTimer.C:
			t.Fatalf("%s Serve did not return within %v", serve.name, deadline)
		}
	}
	select {
	case <-stopDone:
	case <-shutdownTimer.C:
		t.Fatalf("stopControllerServers did not return within %v", deadline)
	}
	for _, call := range []struct {
		name string
		done chan error
	}{{"GetBlob", getBlobEnded}, {"ReadFile", readFileEnded}, {"CSI Probe", csiProbeEnded}} {
		select {
		case callErr := <-call.done:
			if status.Code(callErr) != codes.Unavailable {
				t.Fatalf("in-flight %s status = %v, want Unavailable (err: %v)", call.name, status.Code(callErr), callErr)
			}
		case <-shutdownTimer.C:
			t.Fatalf("in-flight %s did not return to client within %v", call.name, deadline)
		}
	}
	if active := blockingBackend.activeReads.Load(); active != 0 {
		t.Fatalf("active pack reads after Serve returned = %d, want 0", active)
	}
	if err := server1.Shutdown(ctx, 5*time.Second, time.Second); err != nil {
		t.Fatalf("server1.Shutdown failed: %v", err)
	}

	// Replacement controller with a distinct client ID; the frozen clock has not advanced,
	// so opening the volume succeeds immediately only because server1 released the writer lock.
	server2 := newShutdownTestServer(t, backend, bufferTest, "controller-restarted")
	response, err := server2.ReadFile(ctx, &pb.ReadFileRequest{VolumeId: volumeID, Inode: inodeID, Offset: 0, Size: int64(len(payload))})
	if err != nil || response.GetError() != 0 || !bytes.Equal(response.GetData(), payload) {
		t.Fatalf("ReadFile on replacement controller failed: err=%v code=%d len=%d", err, response.GetError(), len(response.GetData()))
	}
}
