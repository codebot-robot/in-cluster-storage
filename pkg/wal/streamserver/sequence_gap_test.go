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
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	pb "github.com/gke-labs/in-cluster-storage/pkg/api/wal/v1alpha1"
	"github.com/gke-labs/in-cluster-storage/pkg/grpcutil"
	"github.com/gke-labs/in-cluster-storage/pkg/objectstore/inmemorystorage"
	"github.com/gke-labs/in-cluster-storage/pkg/wal"
	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

func assertInvalidArgumentNoResend(t *testing.T, err error) {
	t.Helper()
	if err == nil {
		t.Fatal("expected InvalidArgument error, got nil")
	}
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("expected codes.InvalidArgument, got code %v: %v", status.Code(err), err)
	}
	if delay, resend := grpcutil.ResendDelay(err); resend {
		t.Fatalf("expected non-resendable error, got resend delay %v", delay)
	}
}

func tryOpenClientSession(ctx context.Context, t *testing.T, address string, streamID uuid.UUID, clientID string) (*session, *pb.HelloAck, error) {
	t.Helper()
	connection, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("dial failed: %v", err)
	}
	stream, err := pb.NewStreamServerClient(connection).Append(ctx)
	if err != nil {
		if closeErr := connection.Close(); closeErr != nil {
			t.Errorf("close connection: %v", closeErr)
		}
		return nil, nil, err
	}
	if err := stream.Send(&pb.AppendRequest{
		Msg: &pb.AppendRequest_Hello{
			Hello: &pb.Hello{
				StreamId: streamID[:],
				ClientId: []byte(clientID),
			},
		},
	}); err != nil {
		if closeErr := connection.Close(); closeErr != nil {
			t.Errorf("close connection: %v", closeErr)
		}
		return nil, nil, err
	}
	response, err := stream.Recv()
	if err != nil {
		if closeErr := connection.Close(); closeErr != nil {
			t.Errorf("close connection: %v", closeErr)
		}
		return nil, nil, err
	}
	helloAck := response.GetHelloAck()
	if helloAck == nil {
		if closeErr := connection.Close(); closeErr != nil {
			t.Errorf("close connection: %v", closeErr)
		}
		t.Fatalf("expected HelloAck, got %v", response)
	}
	return &session{stream: stream, connection: connection}, helloAck, nil
}

func openClientSession(ctx context.Context, t *testing.T, address string, streamID uuid.UUID, clientID string) (*session, *pb.HelloAck) {
	t.Helper()
	openedSession, helloAck, err := tryOpenClientSession(ctx, t, address, streamID, clientID)
	if err != nil {
		t.Fatalf("openClientSession(%q) failed: %v", clientID, err)
	}
	return openedSession, helloAck
}

func collectTailSequences(ctx context.Context, t *testing.T, address string, streamID uuid.UUID, count int) []uint64 {
	t.Helper()
	connection, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("dial failed: %v", err)
	}
	defer func() {
		if closeErr := connection.Close(); closeErr != nil {
			t.Errorf("close connection: %v", closeErr)
		}
	}()

	tailCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	tailStream, err := pb.NewStreamServerClient(connection).Tail(tailCtx, &pb.TailRequest{
		StreamId:      streamID[:],
		FromStreamSeq: 0,
	})
	if err != nil {
		t.Fatalf("Tail failed: %v", err)
	}
	sequences := make([]uint64, 0, count)
	for len(sequences) < count {
		response, err := tailStream.Recv()
		if err != nil {
			t.Fatalf("Tail recv failed after %d records: %v", len(sequences), err)
		}
		if record := response.GetRecord(); record != nil {
			sequences = append(sequences, record.StreamSeq)
		}
	}
	return sequences
}

func TestAppend_SequenceGapRefused(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	backend := inmemorystorage.New()
	server, address, cleanup := startTestServer(t, backend, t.TempDir())
	defer cleanup()

	streamID := uuid.New()
	firstSession, helloAck := openClientSession(ctx, t, address, streamID, "test-client")
	defer firstSession.close(t)
	if helloAck.WitnessAckedStreamSeq != 0 {
		t.Fatalf("expected initial witness watermark 0, got %d", helloAck.WitnessAckedStreamSeq)
	}

	for _, sequence := range []uint64{1, 2} {
		ack, err := firstSession.appendRecord(sequence, []byte(fmt.Sprintf("record-%d", sequence)))
		if err != nil || ack == nil || ack.WitnessAckedStreamSeq != sequence {
			t.Fatalf("append sequence %d failed: ack=%v, err=%v", sequence, ack, err)
		}
	}

	// Sequence 5 leaves a gap (expected 3) and must be refused.
	ack, err := firstSession.appendRecord(5, []byte("record-5"))
	assertInvalidArgumentNoResend(t, err)
	if ack != nil {
		t.Fatalf("expected nil ack on gap refusal, got %+v", ack)
	}

	// Sealing must cover only 1..2, not 1..5.
	if err := server.SealStream(ctx, streamID); err != nil {
		t.Fatalf("SealStream failed: %v", err)
	}
	var keys []string
	for entry, listErr := range backend.ListObjects(ctx, "", fmt.Sprintf("streams/%s/", streamID.String())) {
		if listErr != nil {
			t.Fatalf("ListObjects failed: %v", listErr)
		}
		keys = append(keys, entry.Key)
	}
	expectedKey := wal.FormatStreamObjectKey(streamID, 1, 2)
	if len(keys) != 1 || keys[0] != expectedKey {
		t.Fatalf("expected single sealed object %s, got %+v", expectedKey, keys)
	}

	// Reconnect: replay 1 and 2 as duplicates, then accept next sequence 3.
	secondSession, reconnectAck := openClientSession(ctx, t, address, streamID, "test-client")
	defer secondSession.close(t)
	if reconnectAck.WitnessAckedStreamSeq != 2 {
		t.Fatalf("expected reconnect witness watermark 2, got %d", reconnectAck.WitnessAckedStreamSeq)
	}
	for _, duplicate := range []uint64{1, 2} {
		replayAck, err := secondSession.appendRecord(duplicate, []byte(fmt.Sprintf("record-%d", duplicate)))
		if err != nil || replayAck == nil || replayAck.WitnessAckedStreamSeq != 2 {
			t.Fatalf("replay sequence %d failed: ack=%v, err=%v", duplicate, replayAck, err)
		}
	}
	nextAck, err := secondSession.appendRecord(3, []byte("record-3"))
	if err != nil || nextAck == nil || nextAck.WitnessAckedStreamSeq != 3 {
		t.Fatalf("append sequence 3 failed: ack=%v, err=%v", nextAck, err)
	}

	sequences := collectTailSequences(ctx, t, address, streamID, 3)
	for i, want := range []uint64{1, 2, 3} {
		if sequences[i] != want {
			t.Fatalf("tail sequence[%d] = %d, want %d (all: %v)", i, sequences[i], want, sequences)
		}
	}
}

func TestAppend_FirstRecordMustBeOne(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	backend := inmemorystorage.New()
	_, address, cleanup := startTestServer(t, backend, t.TempDir())
	defer cleanup()

	streamID := uuid.New()

	for _, badFirst := range []uint64{0, 2} {
		attempt, _ := openClientSession(ctx, t, address, streamID, "test-client")
		_, err := attempt.appendRecord(badFirst, []byte("bad"))
		attempt.close(t)
		assertInvalidArgumentNoResend(t, err)
	}

	validSession, helloAck := openClientSession(ctx, t, address, streamID, "test-client")
	defer validSession.close(t)
	if helloAck.WitnessAckedStreamSeq != 0 {
		t.Fatalf("expected witness watermark 0 after rejected first records, got %d", helloAck.WitnessAckedStreamSeq)
	}
	ack, err := validSession.appendRecord(1, []byte("record-1"))
	if err != nil || ack == nil || ack.WitnessAckedStreamSeq != 1 {
		t.Fatalf("append sequence 1 failed: ack=%v, err=%v", ack, err)
	}
}

func TestAppend_BatchWithValidPrefixAndGapAcceptedUpToGap(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	backend := inmemorystorage.New()
	_, address, cleanup := startTestServerWithBatchDelay(t, backend, t.TempDir(), 50*time.Millisecond)
	defer cleanup()

	streamID := uuid.New()
	firstSession, _ := openClientSession(ctx, t, address, streamID, "test-client")
	defer firstSession.close(t)

	// Pipeline valid prefix (1, 2), a gap (5), and a trailing record (3) in one batch.
	for _, sequence := range []uint64{1, 2, 5, 3} {
		if err := firstSession.stream.Send(&pb.AppendRequest{
			Msg: &pb.AppendRequest_Record{
				Record: &pb.AppendRecord{StreamSeq: sequence, Payload: []byte(fmt.Sprintf("record-%d", sequence))},
			},
		}); err != nil {
			t.Fatalf("send sequence %d failed: %v", sequence, err)
		}
	}

	var streamErr error
	for {
		_, err := firstSession.stream.Recv()
		if err != nil {
			streamErr = err
			break
		}
	}
	assertInvalidArgumentNoResend(t, streamErr)

	// Records 1 and 2 were accepted up to the gap; neither 5 nor trailing 3 was accepted.
	secondSession, reconnectAck := openClientSession(ctx, t, address, streamID, "test-client")
	defer secondSession.close(t)
	if reconnectAck.WitnessAckedStreamSeq != 2 {
		t.Fatalf("expected witness watermark 2 after partial batch acceptance, got %d", reconnectAck.WitnessAckedStreamSeq)
	}
	ack, err := secondSession.appendRecord(3, []byte("record-3"))
	if err != nil || ack == nil || ack.WitnessAckedStreamSeq != 3 {
		t.Fatalf("append sequence 3 after reconnect failed: ack=%v, err=%v", ack, err)
	}
}

func TestAppend_NewWriterContinuesFromHeadAfterLockLoss(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	backend := inmemorystorage.New()
	_, address, cleanup := startTestServer(t, backend, t.TempDir())
	defer cleanup()

	streamID := uuid.New()

	writerOne, writerOneAck := openClientSession(ctx, t, address, streamID, "writer-1")
	for _, sequence := range []uint64{1, 2} {
		ack, err := writerOne.appendRecord(sequence, []byte(fmt.Sprintf("record-%d", sequence)))
		if err != nil || ack == nil || ack.WitnessAckedStreamSeq != sequence {
			t.Fatalf("writer-1 append %d failed: ack=%v, err=%v", sequence, ack, err)
		}
	}
	if err := writerOne.stream.CloseSend(); err != nil {
		t.Fatalf("writer-1 CloseSend failed: %v", err)
	}
	if _, err := writerOne.stream.Recv(); err != io.EOF {
		t.Fatalf("writer-1 expected EOF on clean release, got %v", err)
	}
	writerOne.close(t)

	// New writer takes the lock after writer-1 releases it and must continue from head (2).
	writerTwo, helloAck := openClientSession(ctx, t, address, streamID, "writer-2")
	if helloAck.WitnessAckedStreamSeq != 2 || helloAck.GetEpoch() != writerOneAck.GetEpoch()+1 {
		t.Fatalf("expected head=2, epoch=%d, got %+v", writerOneAck.GetEpoch()+1, helloAck)
	}
	_, err := writerTwo.appendRecord(4, []byte("gap"))
	writerTwo.close(t)
	assertInvalidArgumentNoResend(t, err)

	writerTwoRetry, _ := openClientSession(ctx, t, address, streamID, "writer-2")
	defer writerTwoRetry.close(t)
	replayAck, err := writerTwoRetry.appendRecord(2, []byte("record-2"))
	if err != nil || replayAck == nil || replayAck.WitnessAckedStreamSeq != 2 {
		t.Fatalf("writer-2 replay 2 failed: ack=%v, err=%v", replayAck, err)
	}
	nextAck, err := writerTwoRetry.appendRecord(3, []byte("record-3"))
	if err != nil || nextAck == nil || nextAck.WitnessAckedStreamSeq != 3 {
		t.Fatalf("writer-2 append 3 failed: ack=%v, err=%v", nextAck, err)
	}
}

func TestAppend_HalfCloseAfterRefusedRecordDoesNotReleaseLock(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	clock := newFakeClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	_, address, cleanup := startTestServerWithConfig(t, ServerConfig{
		Backend:         inmemorystorage.New(),
		DataDir:         t.TempDir(),
		BatchMaxDelay:   30 * time.Millisecond,
		WriterLockGrace: 15 * time.Second,
		Clock:           clock,
	})
	defer cleanup()

	streamID := uuid.New()
	writerOne, _ := openClientSession(ctx, t, address, streamID, "writer-1")

	ack, err := writerOne.appendRecord(1, []byte("record-1"))
	if err != nil || ack == nil || ack.WitnessAckedStreamSeq != 1 {
		t.Fatalf("writer-1 append 1 failed: ack=%v, err=%v", ack, err)
	}

	// Send a gap record and half-close immediately while it is still in flight so
	// Append enters the io.EOF drain path.
	if err := writerOne.stream.Send(&pb.AppendRequest{
		Msg: &pb.AppendRequest_Record{
			Record: &pb.AppendRecord{StreamSeq: 5, Payload: []byte("record-5")},
		},
	}); err != nil {
		t.Fatalf("writer-1 send gap failed: %v", err)
	}
	if err := writerOne.stream.CloseSend(); err != nil {
		t.Fatalf("writer-1 CloseSend failed: %v", err)
	}

	var streamErr error
	for {
		_, err := writerOne.stream.Recv()
		if err != nil {
			streamErr = err
			break
		}
	}
	writerOne.close(t)
	assertInvalidArgumentNoResend(t, streamErr)

	// Because the session ended with a refusal rather than a clean close, the
	// writer lock must remain reserved for writer-1 during the grace period.
	writerTwo, _, writerTwoErr := tryOpenClientSession(ctx, t, address, streamID, "writer-2")
	if writerTwo != nil {
		writerTwo.close(t)
		t.Fatal("expected writer-2 to be refused while writer-1 lock is still reserved")
	}
	if status.Code(writerTwoErr) != codes.Unavailable {
		t.Fatalf("expected codes.Unavailable for writer-2, got %v: %v", status.Code(writerTwoErr), writerTwoErr)
	}
	if _, resend := grpcutil.ResendDelay(writerTwoErr); !resend {
		t.Fatalf("expected resendable writer lock refusal, got %v", writerTwoErr)
	}

	// writer-1 itself can still reclaim and append sequence 2.
	writerOneResume, resumeAck := openClientSession(ctx, t, address, streamID, "writer-1")
	defer writerOneResume.close(t)
	if resumeAck.GetEpoch() == 0 || resumeAck.WitnessAckedStreamSeq != 1 {
		t.Fatalf("expected writer-1 reclaim at head 1 with non-zero epoch, got %+v", resumeAck)
	}
	ack, err = writerOneResume.appendRecord(2, []byte("record-2"))
	if err != nil || ack == nil || ack.WitnessAckedStreamSeq != 2 {
		t.Fatalf("writer-1 append 2 failed: ack=%v, err=%v", ack, err)
	}
}

func TestAppend_RefusedSessionItemsInLaterBatchNotAccepted(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	backend := inmemorystorage.New()
	server, address, cleanup := startTestServer(t, backend, t.TempDir())
	defer cleanup()

	streamID := uuid.New()
	const clientID = "test-client"
	streamState, _, _, sessionEpoch, err := server.attachSession(ctx, streamID, 0, clientID)
	if err != nil {
		t.Fatalf("attachSession(%s) failed: %v", streamID, err)
	}
	detached := false
	defer func() {
		if !detached {
			server.detachSession(ctx, streamID, streamState, sessionEpoch, clientID, true)
		}
	}()

	streamState.mu.Lock()
	streamState.inFlight = 3
	streamState.mu.Unlock()

	var sessionError atomic.Pointer[error]
	// Batch 1 accepts 1 and refuses 5, marking this session rejected.
	server.commitItems(ctx, []incomingItem{
		{streamID: streamID, streamSeq: 1, payload: []byte("record-1"), epoch: sessionEpoch, sessionError: &sessionError},
		{streamID: streamID, streamSeq: 5, payload: []byte("record-5"), epoch: sessionEpoch, sessionError: &sessionError},
	})
	if rejectedError := sessionError.Load(); rejectedError == nil {
		t.Fatal("expected sessionError after batch 1 gap")
	} else {
		assertInvalidArgumentNoResend(t, *rejectedError)
	}

	// Batch 2 arrives later with head+1 (2) from the same refused session and must not be accepted.
	server.commitItems(ctx, []incomingItem{
		{streamID: streamID, streamSeq: 2, payload: []byte("record-2-stale"), epoch: sessionEpoch, sessionError: &sessionError},
	})

	streamState.mu.Lock()
	witnessSeq := streamState.witnessSeq
	inFlight := streamState.inFlight
	ackNeeded := streamState.ackNeeded
	streamState.mu.Unlock()

	server.detachSession(ctx, streamID, streamState, sessionEpoch, clientID, true)
	detached = true

	if witnessSeq != 1 {
		t.Fatalf("expected witness watermark 1 after later batch from refused session, got %d", witnessSeq)
	}
	if inFlight != 0 {
		t.Fatalf("expected inFlight 0, got %d", inFlight)
	}
	if ackNeeded {
		t.Fatal("expected ackNeeded false after skipping refused session item")
	}

	// A new session sees head 1 and can append sequence 2 cleanly.
	freshSession, helloAck := openClientSession(ctx, t, address, streamID, "test-client")
	defer freshSession.close(t)
	if helloAck.WitnessAckedStreamSeq != 1 {
		t.Fatalf("expected witness watermark 1 on fresh session, got %d", helloAck.WitnessAckedStreamSeq)
	}
	ack, err := freshSession.appendRecord(2, []byte("record-2-fresh"))
	if err != nil || ack == nil || ack.WitnessAckedStreamSeq != 2 {
		t.Fatalf("append sequence 2 on fresh session failed: ack=%v, err=%v", ack, err)
	}

	var storedPayloads [][]byte
	if err := server.localStore.ReadFrom(1, func(record *wal.LogRecord) error {
		if record.StreamID == streamID {
			storedPayloads = append(storedPayloads, append([]byte(nil), record.Payload...))
		}
		return nil
	}); err != nil {
		t.Fatalf("localStore.ReadFrom failed: %v", err)
	}
	if len(storedPayloads) != 2 || !bytes.Equal(storedPayloads[1], []byte("record-2-fresh")) {
		t.Fatalf("expected 2 stored records ending with record-2-fresh, got %q", storedPayloads)
	}
}

func TestAppend_PartlyDuplicateBurst(t *testing.T) {
	assertStoredSequences := func(t *testing.T, server *Server, streamID uuid.UUID, want []uint64) {
		t.Helper()
		var got []uint64
		if err := server.localStore.ReadFrom(1, func(record *wal.LogRecord) error {
			if record.StreamID == streamID {
				got = append(got, record.StreamSeq)
			}
			return nil
		}); err != nil {
			t.Fatalf("localStore.ReadFrom failed: %v", err)
		}
		if len(got) != len(want) {
			t.Fatalf("stored sequences = %v, want %v", got, want)
		}
		for i := range want {
			if got[i] != want[i] {
				t.Fatalf("stored sequence[%d] = %d, want %d (all: %v)", i, got[i], want[i], got)
			}
		}
	}

	t.Run("via grpc", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()

		server, address, cleanup := startTestServerWithBatchDelay(t, inmemorystorage.New(), t.TempDir(), 50*time.Millisecond)
		defer cleanup()

		streamID := uuid.New()
		firstSession, _ := openClientSession(ctx, t, address, streamID, "test-client")
		for sequence := uint64(1); sequence <= 5; sequence++ {
			ack, err := firstSession.appendRecord(sequence, fmt.Appendf(nil, "record-%d", sequence))
			if err != nil || ack == nil || ack.WitnessAckedStreamSeq != sequence {
				t.Fatalf("append %d failed: ack=%v, err=%v", sequence, ack, err)
			}
		}
		firstSession.close(t)

		burstSession, helloAck := openClientSession(ctx, t, address, streamID, "test-client")
		defer burstSession.close(t)
		if helloAck.WitnessAckedStreamSeq != 5 {
			t.Fatalf("expected head 5, got %d", helloAck.WitnessAckedStreamSeq)
		}
		for _, sequence := range []uint64{4, 5, 6, 7} {
			if err := burstSession.stream.Send(&pb.AppendRequest{
				Msg: &pb.AppendRequest_Record{
					Record: &pb.AppendRecord{StreamSeq: sequence, Payload: fmt.Appendf(nil, "record-%d", sequence)},
				},
			}); err != nil {
				t.Fatalf("send %d failed: %v", sequence, err)
			}
		}
		var watermark uint64
		for watermark < 7 {
			response, err := burstSession.stream.Recv()
			if err != nil {
				t.Fatalf("recv ack failed at watermark %d: %v", watermark, err)
			}
			if ack := response.GetAck(); ack != nil {
				watermark = ack.WitnessAckedStreamSeq
			}
		}

		assertStoredSequences(t, server, streamID, []uint64{1, 2, 3, 4, 5, 6, 7})
		tailSequences := collectTailSequences(ctx, t, address, streamID, 7)
		for i, want := range []uint64{1, 2, 3, 4, 5, 6, 7} {
			if tailSequences[i] != want {
				t.Fatalf("tail sequence[%d] = %d, want %d (all: %v)", i, tailSequences[i], want, tailSequences)
			}
		}
	})

	t.Run("within single commit batch", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()

		server, _, cleanup := startTestServer(t, inmemorystorage.New(), t.TempDir())
		defer cleanup()

		streamID := uuid.New()
		for sequence := uint64(1); sequence <= 5; sequence++ {
			appendDirectRecord(t, server, streamID, sequence, fmt.Appendf(nil, "record-%d", sequence))
		}

		const clientID = "test-client"
		streamState, _, _, sessionEpoch, err := server.attachSession(ctx, streamID, 0, clientID)
		if err != nil {
			t.Fatalf("attachSession(%s) failed: %v", streamID, err)
		}
		defer server.detachSession(ctx, streamID, streamState, sessionEpoch, clientID, true)

		streamState.mu.Lock()
		streamState.inFlight += 4
		streamState.mu.Unlock()

		var sessionError atomic.Pointer[error]
		server.commitItems(ctx, []incomingItem{
			{streamID: streamID, streamSeq: 4, payload: []byte("dup-4"), epoch: sessionEpoch, sessionError: &sessionError},
			{streamID: streamID, streamSeq: 5, payload: []byte("dup-5"), epoch: sessionEpoch, sessionError: &sessionError},
			{streamID: streamID, streamSeq: 6, payload: []byte("record-6"), epoch: sessionEpoch, sessionError: &sessionError},
			{streamID: streamID, streamSeq: 7, payload: []byte("record-7"), epoch: sessionEpoch, sessionError: &sessionError},
		})
		if rejectedError := sessionError.Load(); rejectedError != nil {
			t.Fatalf("unexpected refusal on partly-duplicate burst: %v", *rejectedError)
		}

		streamState.mu.Lock()
		witnessSeq := streamState.witnessSeq
		inFlight := streamState.inFlight
		streamState.mu.Unlock()
		if witnessSeq != 7 || inFlight != 0 {
			t.Fatalf("expected witnessSeq=7 inFlight=0, got witnessSeq=%d inFlight=%d", witnessSeq, inFlight)
		}
		assertStoredSequences(t, server, streamID, []uint64{1, 2, 3, 4, 5, 6, 7})
	})
}

func TestAppend_FailedWriteLeavesHeadUnchangedAndRefusesNext(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	backend := inmemorystorage.New()
	dataDir := t.TempDir()
	streamID := uuid.New()

	handleOne := startTestServerHandle(t, backend, dataDir)
	firstSession, _ := openClientSession(ctx, t, handleOne.addr, streamID, "test-client")
	ack, err := firstSession.appendRecord(1, []byte("record-1"))
	if err != nil || ack == nil || ack.WitnessAckedStreamSeq != 1 {
		t.Fatalf("append 1 failed: ack=%v, err=%v", ack, err)
	}

	// Force the next localStore write (position 2) to fail while keeping segment 1 intact.
	if err := handleOne.srv.localStore.Close(); err != nil {
		t.Fatalf("localStore.Close failed: %v", err)
	}
	blockingPath := filepath.Join(dataDir, "segments", "log-0000000000000000002.wal")
	if err := os.Mkdir(blockingPath, 0o755); err != nil {
		t.Fatalf("os.Mkdir(%s) failed: %v", blockingPath, err)
	}

	_, writeErr := firstSession.appendRecord(2, []byte("record-2"))
	firstSession.close(t)
	if status.Code(writeErr) != codes.Unavailable {
		t.Fatalf("expected codes.Unavailable when write of 2 stops the server, got %v: %v", status.Code(writeErr), writeErr)
	}
	select {
	case runErr := <-handleOne.runDone:
		if runErr == nil {
			t.Fatal("expected server Run to return an error after failed local write")
		}
	case <-ctx.Done():
		t.Fatal("timed out waiting for server Run to exit after failed local write")
	}
	handleOne.stopOnce.Do(func() {
		handleOne.grpcServer.Stop()
		handleOne.cancelRun()
		_ = handleOne.listener.Close()
	})

	if witnessSeq, _ := streamWatermarks(t, ctx, handleOne.srv, streamID); witnessSeq != 1 {
		t.Fatalf("expected witnessSeq to remain 1 after failed write of 2, got %d", witnessSeq)
	}

	if err := os.Remove(blockingPath); err != nil {
		t.Fatalf("os.Remove(%s) failed: %v", blockingPath, err)
	}

	// Restarting on the same dataDir recovers head 1; sequence 3 must still be refused over gRPC.
	_, addressTwo, cleanupTwo := startTestServer(t, backend, dataDir)
	defer cleanupTwo()

	recoveredSession, helloAck := openClientSession(ctx, t, addressTwo, streamID, "test-client")
	if helloAck.WitnessAckedStreamSeq != 1 {
		recoveredSession.close(t)
		t.Fatalf("expected recovered head 1, got %d", helloAck.WitnessAckedStreamSeq)
	}
	_, gapErr := recoveredSession.appendRecord(3, []byte("record-3"))
	recoveredSession.close(t)
	assertInvalidArgumentNoResend(t, gapErr)

	resumeSession, _ := openClientSession(ctx, t, addressTwo, streamID, "test-client")
	defer resumeSession.close(t)
	for _, sequence := range []uint64{2, 3} {
		nextAck, err := resumeSession.appendRecord(sequence, fmt.Appendf(nil, "record-%d", sequence))
		if err != nil || nextAck == nil || nextAck.WitnessAckedStreamSeq != sequence {
			t.Fatalf("append %d after recovery failed: ack=%v, err=%v", sequence, nextAck, err)
		}
	}
	tailSequences := collectTailSequences(ctx, t, addressTwo, streamID, 3)
	for i, want := range []uint64{1, 2, 3} {
		if tailSequences[i] != want {
			t.Fatalf("tail sequence[%d] = %d, want %d (all: %v)", i, tailSequences[i], want, tailSequences)
		}
	}
}
