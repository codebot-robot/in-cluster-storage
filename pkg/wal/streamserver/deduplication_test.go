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

package streamserver

import (
	"bytes"
	"context"
	"sync/atomic"
	"testing"
	"time"

	pb "github.com/gke-labs/in-cluster-storage/pkg/api/wal/v1alpha1"
	"github.com/gke-labs/in-cluster-storage/pkg/objectstore/inmemorystorage"
	"github.com/gke-labs/in-cluster-storage/pkg/wal"
	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func openStreamForID(t *testing.T, address string, streamID uuid.UUID, epoch uint64) (pb.StreamServer_AppendClient, uint64) {
	conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("dial failed: %v", err)
	}
	t.Cleanup(func() {
		if closeErr := conn.Close(); closeErr != nil {
			t.Errorf("connection close failed: %v", closeErr)
		}
	})

	stream, err := pb.NewStreamServerClient(conn).Append(t.Context())
	if err != nil {
		t.Fatalf("failed to start stream: %v", err)
	}
	if err := stream.Send(&pb.AppendRequest{
		Msg: &pb.AppendRequest_Hello{Hello: &pb.Hello{
			StreamId: streamID[:],
			Epoch:    epoch,
			ClientId: []byte("test-client"),
		}},
	}); err != nil {
		t.Fatalf("failed to send hello: %v", err)
	}
	response, err := stream.Recv()
	if err != nil || response.GetHelloAck() == nil {
		t.Fatalf("expected HelloAck, got %v (err: %v)", response, err)
	}
	return stream, response.GetHelloAck().GetEpoch()
}

func assertStoredRecord(t *testing.T, server *Server, expectedSequence uint64) {
	var storedRecords []*wal.LogRecord
	if err := server.localStore.ReadFrom(1, func(storedRecord *wal.LogRecord) error {
		storedRecords = append(storedRecords, storedRecord)
		return nil
	}); err != nil {
		t.Fatalf("failed to read records from local store: %v", err)
	}
	if len(storedRecords) != 1 || storedRecords[0].StreamSeq != expectedSequence {
		t.Fatalf("expected 1 record with sequence %d, got %d records", expectedSequence, len(storedRecords))
	}
}

func TestAppend_DuplicateWithinSameBatch(t *testing.T) {
	backend := inmemorystorage.New()
	server, address, cleanup := startTestServerWithBatchDelay(t, backend, t.TempDir(), 100*time.Millisecond)
	defer cleanup()

	streamID := uuid.New()
	stream1, issuedEpoch := openStreamForID(t, address, streamID, 0)
	stream2, _ := openStreamForID(t, address, streamID, issuedEpoch)

	sendRecord := func(stream pb.StreamServer_AppendClient) {
		if err := stream.Send(&pb.AppendRequest{
			Msg: &pb.AppendRequest_Record{
				Record: &pb.AppendRecord{StreamSeq: 1, Payload: []byte("duplicate-payload")},
			},
		}); err != nil {
			t.Fatalf("failed to send record: %v", err)
		}
	}
	sendRecord(stream1)
	sendRecord(stream2)

	recvAck := func(stream pb.StreamServer_AppendClient) {
		response, err := stream.Recv()
		if err != nil {
			t.Fatalf("recv failed: %v", err)
		}
		if ack := response.GetAck(); ack == nil || ack.WitnessAckedStreamSeq < 1 {
			t.Fatalf("expected ack >= 1, got: %+v", response)
		}
	}
	recvAck(stream1)
	recvAck(stream2)

	assertStoredRecord(t, server, 1)
}

func TestAppend_DuplicateSplitAcrossBatches(t *testing.T) {
	backend := inmemorystorage.New()
	server, _, cleanup := startTestServer(t, backend, t.TempDir())
	defer cleanup()

	ctx := t.Context()
	streamID := uuid.New()
	appendDirectRecord(t, server, streamID, 1, []byte("record-1"))

	const clientID = "test-client"
	streamState, _, _, sessionEpoch, err := server.attachSession(ctx, streamID, 0, clientID)
	if err != nil {
		t.Fatalf("attachSession(%s) failed: %v", streamID, err)
	}
	released := false
	defer func() {
		server.detachSession(ctx, streamID, streamState, sessionEpoch, clientID, released)
	}()

	streamState.mu.Lock()
	streamState.inFlight++
	streamState.mu.Unlock()

	var sessionError atomic.Pointer[error]
	server.incomingChan <- incomingItem{
		streamID:     streamID,
		streamSeq:    1,
		payload:      []byte("record-1-duplicate"),
		epoch:        sessionEpoch,
		sessionError: &sessionError,
	}

	streamState.mu.Lock()
	for streamState.inFlight > 0 && server.stopCtx.Err() == nil && sessionError.Load() == nil {
		streamState.cond.Wait()
	}
	ackNeeded := streamState.ackNeeded
	commitError := context.Cause(server.stopCtx)
	streamState.mu.Unlock()
	if commitError != nil {
		t.Fatalf("commit failed: %v", commitError)
	}
	if rejectedError := sessionError.Load(); rejectedError != nil {
		t.Fatalf("duplicate append refused: %v", *rejectedError)
	}
	if !ackNeeded {
		t.Fatal("expected duplicate batch to set ackNeeded rather than be discarded")
	}
	released = true

	assertStoredRecord(t, server, 1)
}

func TestAppend_EpochDiscardPrecedesDeduplication(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	backend := inmemorystorage.New()
	server, address, cleanup := startTestServer(t, backend, t.TempDir())
	defer cleanup()

	streamID := uuid.New()

	session, helloAck, err := openSession(ctx, t, address, streamID, 0)
	if err != nil {
		t.Fatalf("open session failed: %v", err)
	}
	defer session.close(t)

	if helloAck.WitnessAckedStreamSeq != 0 {
		t.Fatalf("expected HelloAck witness sequence 0, got %d", helloAck.WitnessAckedStreamSeq)
	}
	acceptedEpoch := helloAck.GetEpoch()

	server.mu.RLock()
	stream := server.streams[streamID.String()]
	server.mu.RUnlock()

	if stream == nil {
		t.Fatalf("stream state not found for %s", streamID)
	}

	stream.mu.Lock()
	stream.inFlight = 2
	stream.mu.Unlock()

	server.commitItems(ctx, []incomingItem{
		{
			streamID:  streamID,
			streamSeq: 1,
			payload:   []byte("old"),
			epoch:     acceptedEpoch - 1,
		},
		{
			streamID:  streamID,
			streamSeq: 1,
			payload:   []byte("new"),
			epoch:     acceptedEpoch,
		},
	})

	var localRecords []*wal.LogRecord
	if err := server.localStore.ReadFrom(1, func(record *wal.LogRecord) error {
		localRecords = append(localRecords, record)
		return nil
	}); err != nil {
		t.Fatalf("localStore.ReadFrom failed: %v", err)
	}

	stream.mu.Lock()
	witnessSeq := stream.witnessSeq
	inFlight := stream.inFlight
	stream.mu.Unlock()

	if len(localRecords) != 1 {
		t.Fatalf("expected 1 committed local record, got %d", len(localRecords))
	}
	if !bytes.Equal(localRecords[0].Payload, []byte("new")) {
		t.Fatalf("expected committed payload %q, got %q", "new", localRecords[0].Payload)
	}
	if witnessSeq != 1 {
		t.Fatalf("expected witness watermark 1, got %d", witnessSeq)
	}
	if inFlight != 0 {
		t.Fatalf("expected inFlight 0, got %d", inFlight)
	}
}
