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

package buffer

import (
	"bytes"
	"context"
	"fmt"
	"testing"
	"time"

	pb "github.com/gke-labs/in-cluster-storage/pkg/api/wal/v1alpha1"
	"github.com/gke-labs/in-cluster-storage/pkg/objectstore/inmemorystorage"
	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

// session bundles the client stream and underlying gRPC connection for test sessions.
type session struct {
	stream     pb.WalBuffer_AppendClient
	connection *grpc.ClientConn
}

// close closes the underlying gRPC connection during test cleanup.
func (s *session) close(t *testing.T) {
	t.Helper()
	if err := s.connection.Close(); err != nil {
		t.Logf("connection close error: %v", err)
	}
}

// appendRecord sends a record on the stream and waits for the server acknowledgement.
// If Send fails because the server closed the stream with a status error, it calls Recv
// to retrieve the actual gRPC status error.
func (s *session) appendRecord(sequence uint64, payload []byte) (*pb.Ack, error) {
	if err := s.stream.Send(&pb.AppendRequest{
		Msg: &pb.AppendRequest_Record{
			Record: &pb.AppendRecord{StreamSeq: sequence, Payload: payload},
		},
	}); err != nil {
		response, receiveError := s.stream.Recv()
		if receiveError != nil {
			return nil, receiveError
		}
		return nil, fmt.Errorf("unexpected response on send error: %v", response)
	}

	response, err := s.stream.Recv()
	if err != nil {
		return nil, err
	}
	return response.GetAck(), nil
}

// openClientEpochSession dials address and performs the Hello handshake presenting
// streamID, epoch, and clientID.
func openClientEpochSession(ctx context.Context, t *testing.T, address string, streamID uuid.UUID, epoch uint64, clientID string) (*session, *pb.HelloAck, error) {
	t.Helper()
	connection, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("dial failed: %v", err)
	}

	stream, err := pb.NewWalBufferClient(connection).Append(ctx)
	if err != nil {
		if closeError := connection.Close(); closeError != nil {
			t.Logf("connection close error: %v", closeError)
		}
		return nil, nil, err
	}

	helloMessage := &pb.Hello{
		StreamId: streamID[:],
		Epoch:    epoch,
		ClientId: []byte(clientID),
	}
	if err := stream.Send(&pb.AppendRequest{
		Msg: &pb.AppendRequest_Hello{Hello: helloMessage},
	}); err != nil {
		if closeError := connection.Close(); closeError != nil {
			t.Logf("connection close error: %v", closeError)
		}
		return nil, nil, err
	}

	response, err := stream.Recv()
	if err != nil {
		return &session{stream: stream, connection: connection}, nil, err
	}

	helloAck := response.GetHelloAck()
	if helloAck == nil {
		t.Fatalf("expected HelloAck response, got %v", response)
	}
	return &session{stream: stream, connection: connection}, helloAck, nil
}

// openSession dials address and performs the Hello handshake using a default client ID.
func openSession(ctx context.Context, t *testing.T, address string, streamID uuid.UUID, epoch uint64) (*session, *pb.HelloAck, error) {
	t.Helper()
	return openClientEpochSession(ctx, t, address, streamID, epoch, "test-client")
}

// assertNotLeaderError verifies that err is a gRPC status error with codes.FailedPrecondition
// carrying pb.NotLeader in its details matching streamID, expectedWriterEpoch, and expectedAcceptedEpoch.
func assertNotLeaderError(t *testing.T, err error, streamID uuid.UUID, expectedWriterEpoch, expectedAcceptedEpoch uint64) {
	t.Helper()
	if err == nil {
		t.Fatal("expected not-leader error, got nil")
	}

	statusObject, ok := status.FromError(err)
	if !ok || statusObject.Code() != codes.FailedPrecondition {
		t.Fatalf("expected FailedPrecondition status, got code %v, err: %v", statusObject.Code(), err)
	}

	for _, detail := range statusObject.Details() {
		notLeader, isNotLeader := detail.(*pb.NotLeader)
		if isNotLeader {
			if !bytes.Equal(notLeader.StreamId, streamID[:]) || notLeader.WriterEpoch != expectedWriterEpoch || notLeader.AcceptedEpoch != expectedAcceptedEpoch {
				t.Fatalf("not-leader detail mismatch: got %+v, want streamID=%v, writerEpoch=%d, acceptedEpoch=%d",
					notLeader, streamID, expectedWriterEpoch, expectedAcceptedEpoch)
			}
			return
		}
	}
	t.Fatalf("expected pb.NotLeader detail in gRPC status details: %v", statusObject.Details())
}

// TestAppend_ClaimIssuesMonotonicEpoch verifies that a fresh claim (Hello.epoch == 0)
// seeds the stream's epoch from the clock when none was persisted and increments
// monotonically on each subsequent claim.
func TestAppend_ClaimIssuesMonotonicEpoch(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	startTime := time.Date(2026, 4, 1, 12, 0, 0, 0, time.UTC)
	clock := newFakeClock(startTime)
	_, address, cleanup := startTestServerWithConfig(t, ServerConfig{
		Backend:         inmemorystorage.New(),
		DataDir:         t.TempDir(),
		FlushInterval:   10 * time.Second,
		BatchMaxDelay:   2 * time.Millisecond,
		WriterLockGrace: 10 * time.Second,
		Clock:           clock,
	})
	defer cleanup()

	streamID := uuid.New()

	firstSession, firstAck, err := openClientEpochSession(ctx, t, address, streamID, 0, "client-1")
	if err != nil {
		t.Fatalf("first claim failed: %v", err)
	}
	wantSeed := uint64(startTime.UnixNano())
	if firstAck.GetEpoch() != wantSeed {
		firstSession.close(t)
		t.Fatalf("first claim epoch = %d, want %d", firstAck.GetEpoch(), wantSeed)
	}
	closeSessionCleanly(t, firstSession)
	firstSession.close(t)

	secondSession, secondAck, err := openClientEpochSession(ctx, t, address, streamID, 0, "client-2")
	if err != nil {
		t.Fatalf("second claim failed: %v", err)
	}
	if secondAck.GetEpoch() != wantSeed+1 {
		secondSession.close(t)
		t.Fatalf("second claim epoch = %d, want %d", secondAck.GetEpoch(), wantSeed+1)
	}
	closeSessionCleanly(t, secondSession)
	secondSession.close(t)

	thirdSession, thirdAck, err := openClientEpochSession(ctx, t, address, streamID, 0, "client-1")
	if err != nil {
		t.Fatalf("third claim failed: %v", err)
	}
	defer thirdSession.close(t)
	if thirdAck.GetEpoch() != wantSeed+2 {
		t.Fatalf("third claim epoch = %d, want %d", thirdAck.GetEpoch(), wantSeed+2)
	}
}

// TestAppend_MismatchedEpochRefusedBeforeLockCheck verifies that a confirmation
// presenting a stale lower epoch or an unrecognized higher epoch is refused
// immediately with NotLeader even while the current writer is attached.
func TestAppend_MismatchedEpochRefusedBeforeLockCheck(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	backend := inmemorystorage.New()
	_, address, cleanup := startTestServer(t, backend, t.TempDir())
	defer cleanup()

	streamID := uuid.New()

	firstSession, firstAck, err := openClientEpochSession(ctx, t, address, streamID, 0, "client-1")
	if err != nil {
		t.Fatalf("client-1 claim failed: %v", err)
	}
	epoch1 := firstAck.GetEpoch()
	if epoch1 == 0 {
		firstSession.close(t)
		t.Fatal("expected non-zero issued epoch on first claim")
	}
	ack, err := firstSession.appendRecord(1, []byte("record-1"))
	if err != nil || ack == nil || ack.WitnessAckedStreamSeq < 1 {
		firstSession.close(t)
		t.Fatalf("first session append failed: ack=%v, err=%v", ack, err)
	}
	closeSessionCleanly(t, firstSession)
	firstSession.close(t)

	secondSession, secondAck, err := openClientEpochSession(ctx, t, address, streamID, 0, "client-2")
	if err != nil {
		t.Fatalf("client-2 claim failed: %v", err)
	}
	defer secondSession.close(t)
	epoch2 := secondAck.GetEpoch()
	if epoch2 != epoch1+1 {
		t.Fatalf("client-2 epoch = %d, want %d", epoch2, epoch1+1)
	}

	// While client-2 is still attached, client-1 confirming its stale epoch1 must
	// be told NotLeader immediately rather than Unavailable.
	staleSession, _, err := openClientEpochSession(ctx, t, address, streamID, epoch1, "client-1")
	if staleSession != nil {
		staleSession.close(t)
	}
	assertNotLeaderError(t, err, streamID, epoch1, epoch2)

	// Unilateral client-asserted higher epochs must also be refused with NotLeader.
	higherEpoch := epoch2 + 100
	higherSession, _, err := openClientEpochSession(ctx, t, address, streamID, higherEpoch, "client-1")
	if higherSession != nil {
		higherSession.close(t)
	}
	assertNotLeaderError(t, err, streamID, higherEpoch, epoch2)
}

// TestAppend_EqualEpochConfirmationAccepted verifies that a writer reconnecting
// with its server-issued epoch is confirmed without advancing the epoch and can
// continue appending.
func TestAppend_EqualEpochConfirmationAccepted(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	backend := inmemorystorage.New()
	_, address, cleanup := startTestServer(t, backend, t.TempDir())
	defer cleanup()

	streamID := uuid.New()

	firstSession, firstAck, err := openClientEpochSession(ctx, t, address, streamID, 0, "client-1")
	if err != nil {
		t.Fatalf("first claim failed: %v", err)
	}
	issuedEpoch := firstAck.GetEpoch()
	ack, err := firstSession.appendRecord(1, []byte("record-1"))
	if err != nil || ack == nil || ack.WitnessAckedStreamSeq < 1 {
		firstSession.close(t)
		t.Fatalf("record 1 append failed: ack=%v, err=%v", ack, err)
	}
	firstSession.close(t)

	secondSession, helloAck, err := openClientEpochSession(ctx, t, address, streamID, issuedEpoch, "client-1")
	if err != nil {
		t.Fatalf("confirmation with issued epoch %d failed: %v", issuedEpoch, err)
	}
	defer secondSession.close(t)

	if helloAck.GetEpoch() != issuedEpoch {
		t.Fatalf("confirmation HelloAck epoch = %d, want %d", helloAck.GetEpoch(), issuedEpoch)
	}
	if helloAck.WitnessAckedStreamSeq < 1 {
		t.Fatalf("expected HelloAck witness watermark >= 1, got %d", helloAck.WitnessAckedStreamSeq)
	}

	secondAck, err := secondSession.appendRecord(2, []byte("record-2"))
	if err != nil || secondAck == nil || secondAck.WitnessAckedStreamSeq < 2 {
		t.Fatalf("record 2 append failed: ack=%v, err=%v", secondAck, err)
	}
}

// TestAppend_WipedDataDirRefusesOldEpochAndSeedsFreshEpoch verifies that wiping
// the server's data directory does not allow an old handle's epoch to collide
// with a new claim or bypass epoch refusal.
func TestAppend_WipedDataDirRefusesOldEpochAndSeedsFreshEpoch(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	streamID := uuid.New()
	t1 := time.Date(2026, 4, 1, 12, 0, 0, 0, time.UTC)
	_, address1, cleanup1 := startTestServerWithConfig(t, ServerConfig{
		Backend:         inmemorystorage.New(),
		DataDir:         t.TempDir(),
		FlushInterval:   10 * time.Second,
		BatchMaxDelay:   2 * time.Millisecond,
		WriterLockGrace: 10 * time.Second,
		Clock:           newFakeClock(t1),
	})

	oldSession, oldAck, err := openClientEpochSession(ctx, t, address1, streamID, 0, "client-1")
	if err != nil {
		cleanup1()
		t.Fatalf("initial claim failed: %v", err)
	}
	oldEpoch := oldAck.GetEpoch()
	oldSession.close(t)
	cleanup1()

	// Fresh server with a wiped data directory at a later timestamp.
	t2 := t1.Add(time.Second)
	_, address2, cleanup2 := startTestServerWithConfig(t, ServerConfig{
		Backend:         inmemorystorage.New(),
		DataDir:         t.TempDir(),
		FlushInterval:   10 * time.Second,
		BatchMaxDelay:   2 * time.Millisecond,
		WriterLockGrace: 10 * time.Second,
		Clock:           newFakeClock(t2),
	})
	defer cleanup2()

	// Before any new claim, presenting the old epoch against persisted epoch 0 is refused as not the leader.
	staleBeforeClaim, _, err := openClientEpochSession(ctx, t, address2, streamID, oldEpoch, "client-1")
	if staleBeforeClaim != nil {
		staleBeforeClaim.close(t)
	}
	assertNotLeaderError(t, err, streamID, oldEpoch, 0)

	// A new claim seeds from t2 and cannot collide with oldEpoch.
	newSession, newAck, err := openClientEpochSession(ctx, t, address2, streamID, 0, "client-2")
	if err != nil {
		t.Fatalf("new claim after wipe failed: %v", err)
	}
	defer newSession.close(t)
	newEpoch := newAck.GetEpoch()
	if newEpoch == 0 || newEpoch == oldEpoch {
		t.Fatalf("new epoch after wipe = %d, must be non-zero and differ from oldEpoch %d", newEpoch, oldEpoch)
	}

	staleAfterClaim, _, err := openClientEpochSession(ctx, t, address2, streamID, oldEpoch, "client-1")
	if staleAfterClaim != nil {
		staleAfterClaim.close(t)
	}
	assertNotLeaderError(t, err, streamID, oldEpoch, newEpoch)
}

// TestAppend_SameProcessSecondClaimSupersedesLiveSession verifies that a fresh claim
// (Hello.epoch == 0) from the same client ID advances the epoch and promptly
// closes an idle earlier session with NotLeader without waiting for it to send a record.
func TestAppend_SameProcessSecondClaimSupersedesLiveSession(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	backend := inmemorystorage.New()
	_, address, cleanup := startTestServer(t, backend, t.TempDir())
	defer cleanup()

	streamID := uuid.New()

	firstSession, firstAck, err := openClientEpochSession(ctx, t, address, streamID, 0, "same-client")
	if err != nil {
		t.Fatalf("first claim failed: %v", err)
	}
	defer firstSession.close(t)
	epoch1 := firstAck.GetEpoch()

	secondSession, secondAck, err := openClientEpochSession(ctx, t, address, streamID, 0, "same-client")
	if err != nil {
		t.Fatalf("second claim failed: %v", err)
	}
	defer secondSession.close(t)
	epoch2 := secondAck.GetEpoch()
	if epoch2 != epoch1+1 {
		t.Fatalf("second claim epoch = %d, want %d", epoch2, epoch1+1)
	}

	_, receiveError := firstSession.stream.Recv()
	assertNotLeaderError(t, receiveError, streamID, epoch1, epoch2)

	// The new session retains the writer lock and can append.
	ack, err := secondSession.appendRecord(1, []byte("record-1"))
	if err != nil || ack == nil || ack.WitnessAckedStreamSeq != 1 {
		t.Fatalf("second session append failed: ack=%v, err=%v", ack, err)
	}
	otherSession, _, otherErr := openClientEpochSession(ctx, t, address, streamID, 0, "other-client")
	if otherSession != nil {
		otherSession.close(t)
	}
	if status.Code(otherErr) != codes.Unavailable {
		t.Fatalf("expected Unavailable for other-client while second session is active, got %v", otherErr)
	}
}

// TestAppend_SupersededSessionHalfCloseReturnsNotLeader verifies that a superseded
// session half-closing its stream receives NotLeader rather than releasing the new
// writer's lock.
func TestAppend_SupersededSessionHalfCloseReturnsNotLeader(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	backend := inmemorystorage.New()
	_, address, cleanup := startTestServer(t, backend, t.TempDir())
	defer cleanup()

	streamID := uuid.New()

	firstSession, firstAck, err := openClientEpochSession(ctx, t, address, streamID, 0, "same-client")
	if err != nil {
		t.Fatalf("first claim failed: %v", err)
	}
	defer firstSession.close(t)
	epoch1 := firstAck.GetEpoch()

	secondSession, secondAck, err := openClientEpochSession(ctx, t, address, streamID, 0, "same-client")
	if err != nil {
		t.Fatalf("second claim failed: %v", err)
	}
	defer secondSession.close(t)
	epoch2 := secondAck.GetEpoch()

	if err := firstSession.stream.CloseSend(); err != nil {
		t.Logf("firstSession.stream.CloseSend returned: %v", err)
	}
	_, receiveError := firstSession.stream.Recv()
	assertNotLeaderError(t, receiveError, streamID, epoch1, epoch2)

	otherSession, _, otherErr := openClientEpochSession(ctx, t, address, streamID, 0, "other-client")
	if otherSession != nil {
		otherSession.close(t)
	}
	if status.Code(otherErr) != codes.Unavailable {
		t.Fatalf("expected second session's lock to remain held after first session half-closed, got %v", otherErr)
	}
}

// TestAppend_InFlightRecordFromSupersededSessionDiscarded verifies that commitItems discards
// queued in-flight records from superseded sessions whose epoch is lower than the stream's
// accepted epoch, leaving nothing stored, the witness watermark unchanged, and inFlight decremented.
func TestAppend_InFlightRecordFromSupersededSessionDiscarded(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	backend := inmemorystorage.New()
	server, address, cleanup := startTestServer(t, backend, t.TempDir())
	defer cleanup()

	streamID := uuid.New()

	activeSession, helloAck, err := openClientEpochSession(ctx, t, address, streamID, 0, "client-1")
	if err != nil {
		t.Fatalf("open session failed: %v", err)
	}
	defer activeSession.close(t)

	if helloAck.WitnessAckedStreamSeq != 0 {
		t.Fatalf("expected HelloAck witness sequence 0, got %d", helloAck.WitnessAckedStreamSeq)
	}
	acceptedEpoch := helloAck.GetEpoch()
	if acceptedEpoch == 0 {
		t.Fatal("expected non-zero issued epoch")
	}

	server.mu.RLock()
	stream := server.streams[streamID.String()]
	server.mu.RUnlock()

	if stream == nil {
		t.Fatalf("stream state not found for %s", streamID)
	}

	stream.mu.Lock()
	stream.inFlight = 1
	stream.mu.Unlock()

	server.commitItems(ctx, []incomingItem{
		{
			streamID:  streamID,
			streamSeq: 1,
			payload:   []byte("superseded-payload"),
			epoch:     acceptedEpoch - 1,
		},
	})

	server.mu.RLock()
	lastPosition := server.lastPosition
	server.mu.RUnlock()

	server.unflushedMu.Lock()
	unflushedCount := len(server.unflushedRecords)
	server.unflushedMu.Unlock()

	stream.mu.Lock()
	witnessSeq := stream.witnessSeq
	inFlight := stream.inFlight
	stream.mu.Unlock()

	if lastPosition != 0 {
		t.Fatalf("expected lastPosition 0, got %d", lastPosition)
	}
	if unflushedCount != 0 {
		t.Fatalf("expected 0 unflushed records, got %d", unflushedCount)
	}
	if witnessSeq != 0 {
		t.Fatalf("expected witness watermark 0, got %d", witnessSeq)
	}
	if inFlight != 0 {
		t.Fatalf("expected inFlight 0, got %d", inFlight)
	}
}
