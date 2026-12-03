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

package client

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	pb "github.com/gke-labs/in-cluster-storage/pkg/api/wal/v1alpha1"
	"github.com/gke-labs/in-cluster-storage/pkg/grpcutil"
	"github.com/gke-labs/in-cluster-storage/pkg/wal"
	"github.com/gke-labs/in-cluster-storage/pkg/wal/buffer/buffertest"
	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

// countingWalBuffer wraps a real in-process buffer.Server, delegating all RPCs
// (Append, Flush, Tail, ...) while recording Append sessions by client ID.
type countingWalBuffer struct {
	pb.WalBufferServer
	appendOverride func(stream pb.WalBuffer_AppendServer) error

	mu            sync.Mutex
	helloByClient map[string]int
}

func (b *countingWalBuffer) Append(stream pb.WalBuffer_AppendServer) error {
	wrapper := &clientIDRecordingStream{
		WalBuffer_AppendServer: stream,
		onHello: func(clientID string) {
			b.mu.Lock()
			b.helloByClient[clientID]++
			b.mu.Unlock()
		},
	}
	if b.appendOverride != nil {
		return b.appendOverride(wrapper)
	}
	return b.WalBufferServer.Append(wrapper)
}

func (b *countingWalBuffer) helloCount(clientID string) int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.helloByClient[clientID]
}

type clientIDRecordingStream struct {
	pb.WalBuffer_AppendServer
	onHello func(clientID string)
}

func (s *clientIDRecordingStream) Recv() (*pb.AppendRequest, error) {
	req, err := s.WalBuffer_AppendServer.Recv()
	if err == nil && req.GetHello() != nil {
		s.onHello(string(req.GetHello().GetClientId()))
	}
	return req, err
}

func startCountingBuffer(t *testing.T, appendOverride func(pb.WalBufferServer, pb.WalBuffer_AppendServer) error) (*countingWalBuffer, []grpc.DialOption) {
	t.Helper()
	bufferTest, _ := buffertest.Start(t.Context(), t)
	wrapper := &countingWalBuffer{
		WalBufferServer: bufferTest.Server,
		helloByClient:   make(map[string]int),
	}
	if appendOverride != nil {
		wrapper.appendOverride = func(stream pb.WalBuffer_AppendServer) error {
			return appendOverride(bufferTest.Server, stream)
		}
	}

	listener := bufconn.Listen(1024 * 1024)
	grpcServer := grpc.NewServer()
	pb.RegisterWalBufferServer(grpcServer, wrapper)
	go func() {
		_ = grpcServer.Serve(listener)
	}()
	t.Cleanup(func() {
		grpcServer.Stop()
		_ = listener.Close()
	})

	dialOptions := []grpc.DialOption{
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return listener.DialContext(ctx)
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	}
	return wrapper, dialOptions
}

type seqRewritingClientStream struct {
	grpc.ClientStream
	fromSeq uint64
	toSeq   uint64
}

func (s *seqRewritingClientStream) SendMsg(message any) error {
	if request, ok := message.(*pb.AppendRequest); ok {
		if record := request.GetRecord(); record != nil && record.StreamSeq == s.fromSeq {
			rewritten := &pb.AppendRequest{
				Msg: &pb.AppendRequest_Record{
					Record: &pb.AppendRecord{
						StreamSeq: s.toSeq,
						Payload:   record.Payload,
					},
				},
			}
			return s.ClientStream.SendMsg(rewritten)
		}
	}
	return s.ClientStream.SendMsg(message)
}

func appendAndWaitWitnessCtx(t *testing.T, ctx context.Context, stream Stream, payload string) uint64 {
	t.Helper()
	seq, err := stream.Append(ctx, []byte(payload))
	if err != nil {
		t.Fatalf("Append(%q) failed: %v", payload, err)
	}
	if err := stream.Wait(ctx, seq, Witness, false); err != nil {
		t.Fatalf("Wait(seq=%d, Witness) failed: %v", seq, err)
	}
	return seq
}

func waitForReplicationDone(t *testing.T, ctx context.Context, stream Stream) {
	t.Helper()
	impl, ok := stream.(*streamImpl)
	if !ok {
		t.Fatalf("expected *streamImpl, got %T", stream)
	}
	select {
	case <-impl.replicationDone:
	case <-ctx.Done():
		t.Fatalf("timed out waiting for replication loop to stop: %v", ctx.Err())
	}
}

func assertSequenceGapError(t *testing.T, err error, streamID uuid.UUID, expectedSeq, actualSeq uint64) {
	t.Helper()
	if err == nil {
		t.Fatalf("expected sequence gap error, got nil")
	}
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("expected codes.InvalidArgument, got code=%v err=%v", status.Code(err), err)
	}
	wantSubstring := fmt.Sprintf("stream %s sequence gap: expected %d, got %d", streamID, expectedSeq, actualSeq)
	if !strings.Contains(err.Error(), wantSubstring) {
		t.Fatalf("expected error containing %q, got %v", wantSubstring, err)
	}
}

func TestSequenceGapRefusal_LiveAppendStopsReSending(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	recorder, dialOptions := startCountingBuffer(t, nil)
	gapStreamID := uuid.New()
	healthyStreamID := uuid.New()

	rewriteInterceptor := func(
		ctx context.Context,
		desc *grpc.StreamDesc,
		cc *grpc.ClientConn,
		method string,
		streamer grpc.Streamer,
		opts ...grpc.CallOption,
	) (grpc.ClientStream, error) {
		clientStream, err := streamer(ctx, desc, cc, method, opts...)
		if err != nil || method != "/wal.v1alpha1.WalBuffer/Append" {
			return clientStream, err
		}
		return &seqRewritingClientStream{
			ClientStream: clientStream,
			fromSeq:      3,
			toSeq:        5,
		}, nil
	}

	gapDialOptions := append(append([]grpc.DialOption(nil), dialOptions...),
		grpc.WithStreamInterceptor(rewriteInterceptor))
	gapClient, err := Open(ctx, t.TempDir(), gapStreamID, "passthrough://bufnet",
		WithDialOptions(gapDialOptions...), WithClientID("gap-client"), WithoutFsync())
	if err != nil {
		t.Fatalf("Open gapClient failed: %v", err)
	}

	// Records 1 and 2 commit normally.
	appendAndWaitWitnessCtx(t, ctx, gapClient, "record-1")
	appendAndWaitWitnessCtx(t, ctx, gapClient, "record-2")

	// Record 3 is rewritten on the wire to sequence 5, leaving a gap (expected 3, got 5).
	seq3, err := gapClient.Append(ctx, []byte("record-3"))
	if err != nil {
		t.Fatalf("Append(3) failed unexpectedly: %v", err)
	}
	waitErr := gapClient.Wait(ctx, seq3, Witness, false)
	assertSequenceGapError(t, waitErr, gapStreamID, 3, 5)

	// Replication loop exits without opening another session.
	waitForReplicationDone(t, ctx, gapClient)
	if got := recorder.helloCount("gap-client"); got != 1 {
		t.Fatalf("expected server to see exactly 1 session from gap-client, got %d", got)
	}

	// Subsequent Append, Wait, and Flush fail immediately with the server's refusal.
	_, appendErr := gapClient.Append(ctx, []byte("record-4"))
	assertSequenceGapError(t, appendErr, gapStreamID, 3, 5)
	assertSequenceGapError(t, gapClient.Wait(ctx, seq3, Witness, false), gapStreamID, 3, 5)
	assertSequenceGapError(t, gapClient.Flush(ctx), gapStreamID, 3, 5)
	if deg := gapClient.Degraded(); deg != nil {
		t.Fatalf("expected Degraded() to be nil for server refusal, got %v", deg)
	}

	// Close cleans up without opening another session and transitions to ErrClosed.
	if err := gapClient.Close(); err != nil {
		t.Fatalf("Close after refusal failed: %v", err)
	}
	if got := recorder.helloCount("gap-client"); got != 1 {
		t.Fatalf("expected server session count to stay 1 after Close, got %d", got)
	}
	if _, err := gapClient.Append(ctx, []byte("after-close")); !errors.Is(err, ErrClosed) {
		t.Fatalf("expected ErrClosed after Close, got %v", err)
	}

	// A healthy client against the same real server is unaffected.
	healthyClient, err := Open(ctx, t.TempDir(), healthyStreamID, "passthrough://bufnet",
		WithDialOptions(dialOptions...), WithClientID("healthy-client"), WithoutFsync())
	if err != nil {
		t.Fatalf("Open healthyClient failed: %v", err)
	}
	defer func() {
		if err := healthyClient.Close(); err != nil {
			t.Errorf("healthyClient.Close failed: %v", err)
		}
	}()
	appendAndWaitWitnessCtx(t, ctx, healthyClient, "healthy-1")
	appendAndWaitWitnessCtx(t, ctx, healthyClient, "healthy-2")
	if err := healthyClient.Flush(ctx); err != nil {
		t.Fatalf("healthyClient.Flush failed: %v", err)
	}
	if got := recorder.helloCount("healthy-client"); got != 1 {
		t.Fatalf("expected 1 session from healthy-client, got %d", got)
	}
}

func TestSequenceGapRefusal_ReplayBurstStopsReSending(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	recorder, dialOptions := startCountingBuffer(t, nil)
	streamID := uuid.New()

	// Seed the real server with records 1 and 2 via a healthy client.
	seedStream, err := Open(ctx, t.TempDir(), streamID, "passthrough://bufnet",
		WithDialOptions(dialOptions...), WithClientID("seed-client"), WithoutFsync())
	if err != nil {
		t.Fatalf("Open seedStream failed: %v", err)
	}
	appendAndWaitWitnessCtx(t, ctx, seedStream, "record-1")
	appendAndWaitWitnessCtx(t, ctx, seedStream, "record-2")
	if err := seedStream.Close(); err != nil {
		t.Fatalf("seedStream.Close failed: %v", err)
	}

	// Build a local segment directory with matching records 1..2 and a gap burst 5..7.
	clientDir := t.TempDir()
	store, _, err := wal.NewClientSegmentStore(clientDir, fmt.Sprintf("stream-%s", streamID.String()), wal.DefaultMaxSegmentSize, wal.WithNoFsync(true))
	if err != nil {
		t.Fatalf("NewClientSegmentStore failed: %v", err)
	}
	for _, entry := range []struct {
		seq     uint64
		payload string
	}{
		{1, "record-1"},
		{2, "record-2"},
		{5, "record-5"},
		{6, "record-6"},
		{7, "record-7"},
	} {
		if err := store.Append(&wal.ClientRecord{
			StreamID:  streamID,
			StreamSeq: entry.seq,
			Payload:   []byte(entry.payload),
		}); err != nil {
			t.Fatalf("store.Append(%d) failed: %v", entry.seq, err)
		}
	}
	if err := store.Close(); err != nil {
		t.Fatalf("store.Close failed: %v", err)
	}

	// Open replays 5..7 against server head 2; server refuses 5 (expected 3, got 5).
	replayClient, err := Open(ctx, clientDir, streamID, "passthrough://bufnet",
		WithDialOptions(dialOptions...), WithClientID("replay-client"), WithoutFsync())
	if err != nil {
		t.Fatalf("Open replayClient failed: %v", err)
	}
	defer func() {
		if err := replayClient.Close(); err != nil {
			t.Errorf("replayClient.Close failed: %v", err)
		}
	}()

	assertSequenceGapError(t, replayClient.Wait(ctx, 5, Witness, false), streamID, 3, 5)
	assertSequenceGapError(t, replayClient.Wait(ctx, 5, Permanent, true), streamID, 3, 5)

	waitForReplicationDone(t, ctx, replayClient)
	if got := recorder.helloCount("replay-client"); got != 1 {
		t.Fatalf("expected server to see exactly 1 session from replay-client, got %d", got)
	}
	_, appendErr := replayClient.Append(ctx, []byte("record-8"))
	assertSequenceGapError(t, appendErr, streamID, 3, 5)
}

func TestFencedRefusal_MidSessionAndOpenStopReSending(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	recorder, dialOptions := startCountingBuffer(t, nil)
	streamID := uuid.New()

	var clientSessions atomic.Int32
	countingInterceptor := func(
		ctx context.Context,
		desc *grpc.StreamDesc,
		cc *grpc.ClientConn,
		method string,
		streamer grpc.Streamer,
		opts ...grpc.CallOption,
	) (grpc.ClientStream, error) {
		if method == "/wal.v1alpha1.WalBuffer/Append" {
			clientSessions.Add(1)
		}
		return streamer(ctx, desc, cc, method, opts...)
	}

	clientDialOptions := append(append([]grpc.DialOption(nil), dialOptions...),
		grpc.WithStreamInterceptor(countingInterceptor))
	stream, err := Open(ctx, t.TempDir(), streamID, "passthrough://bufnet",
		WithDialOptions(clientDialOptions...), WithClientID("fenced-client"), WithoutFsync())
	if err != nil {
		t.Fatalf("Open fenced-client failed: %v", err)
	}
	defer func() {
		if err := stream.Close(); err != nil {
			t.Errorf("stream.Close failed: %v", err)
		}
	}()
	appendAndWaitWitnessCtx(t, ctx, stream, "record-1")

	// A higher-epoch session for the same client ID supersedes epoch 0 on the real server.
	conn, err := grpc.NewClient("passthrough://bufnet", dialOptions...)
	if err != nil {
		t.Fatalf("dial failed: %v", err)
	}
	defer func() {
		if err := conn.Close(); err != nil {
			t.Errorf("conn.Close failed: %v", err)
		}
	}()
	higherEpochStream, err := pb.NewWalBufferClient(conn).Append(ctx)
	if err != nil {
		t.Fatalf("higher-epoch Append failed: %v", err)
	}
	if err := higherEpochStream.Send(&pb.AppendRequest{
		Msg: &pb.AppendRequest_Hello{
			Hello: &pb.Hello{
				StreamId: streamID[:],
				Epoch:    1,
				ClientId: []byte("fenced-client"),
			},
		},
	}); err != nil {
		t.Fatalf("higher-epoch Hello send failed: %v", err)
	}
	helloResp, err := higherEpochStream.Recv()
	if err != nil || helloResp.GetHelloAck() == nil {
		t.Fatalf("higher-epoch HelloAck failed: resp=%v err=%v", helloResp, err)
	}

	// The fenced client must stop replication without opening a second session.
	waitForReplicationDone(t, ctx, stream)
	if got := clientSessions.Load(); got != 1 {
		t.Fatalf("expected fenced client to stop after 1 session, got %d", got)
	}

	_, appendErr := stream.Append(ctx, []byte("after-fence"))
	if status.Code(appendErr) != codes.FailedPrecondition {
		t.Fatalf("expected FailedPrecondition from Append after fence, got code=%v err=%v", status.Code(appendErr), appendErr)
	}
	if !strings.Contains(appendErr.Error(), "writer epoch 0 is lower than accepted epoch 1") {
		t.Fatalf("expected fencing message in Append error, got %v", appendErr)
	}
	if statusObject, ok := status.FromError(appendErr); !ok {
		t.Fatalf("expected gRPC status in error chain, got %v", appendErr)
	} else {
		var sawFenced bool
		for _, detail := range statusObject.Details() {
			if fenced, ok := detail.(*pb.Fenced); ok && fenced.WriterEpoch == 0 && fenced.AcceptedEpoch == 1 {
				sawFenced = true
			}
		}
		if !sawFenced {
			t.Fatalf("expected pb.Fenced{0, 1} detail preserved in error, got %v", statusObject.Details())
		}
	}

	if err := stream.Wait(ctx, 1, Witness, false); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("expected FailedPrecondition from Wait after fence, got code=%v err=%v", status.Code(err), err)
	}

	// Release the higher-epoch session cleanly; accepted epoch remains 1 on the server.
	if err := higherEpochStream.CloseSend(); err != nil {
		t.Fatalf("higherEpochStream.CloseSend failed: %v", err)
	}
	if _, err := higherEpochStream.Recv(); !errors.Is(err, io.EOF) {
		t.Fatalf("expected EOF on clean close of higherEpochStream, got %v", err)
	}

	// A new Open with epoch 0 fails immediately on FailedPrecondition after 1 Hello.
	start := time.Now()
	_, openErr := Open(ctx, t.TempDir(), streamID, "passthrough://bufnet",
		WithDialOptions(dialOptions...), WithClientID("fenced-opener"), WithoutFsync())
	if elapsed := time.Since(start); openErr == nil || elapsed >= 500*time.Millisecond {
		t.Fatalf("expected immediate Open failure on FailedPrecondition, err=%v elapsed=%v", openErr, elapsed)
	}
	if status.Code(openErr) != codes.FailedPrecondition {
		t.Fatalf("expected FailedPrecondition from Open, got code=%v err=%v", status.Code(openErr), openErr)
	}
	if got := recorder.helloCount("fenced-opener"); got != 1 {
		t.Fatalf("expected 1 Hello from fenced-opener, got %d", got)
	}
}

func TestRetryableErrors_KeepReconnecting(t *testing.T) {
	tests := []struct {
		name      string
		injectErr error
	}{
		{
			name:      "resend_unavailable_on_reconnect",
			injectErr: grpcutil.ResendStatus("stream writer lock is held by another client", 10*time.Millisecond),
		},
		{
			name:      "plain_unavailable",
			injectErr: status.Error(codes.Unavailable, "server shutting down"),
		},
		{
			name:      "server_internal",
			injectErr: status.Error(codes.Internal, "commit failed: injected disk error"),
		},
	}

	for _, testCase := range tests {
		t.Run(testCase.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()

			var sessions atomic.Int32
			dropFirst := make(chan struct{})
			session1Ended := make(chan struct{})

			_, dialOptions := startCountingBuffer(t, func(realServer pb.WalBufferServer, stream pb.WalBuffer_AppendServer) error {
				sessionNumber := sessions.Add(1)
				switch sessionNumber {
				case 1:
					defer close(session1Ended)
					sessionCtx, cancelSession := context.WithCancel(stream.Context())
					defer cancelSession()
					go func() {
						select {
						case <-dropFirst:
							cancelSession()
						case <-sessionCtx.Done():
						}
					}()
					err := realServer.Append(&contextOverrideStream{
						WalBuffer_AppendServer: stream,
						ctx:                    sessionCtx,
					})
					if dropFirstClosed(dropFirst) {
						return status.Error(codes.Unavailable, "transport drop")
					}
					return err
				case 2:
					return testCase.injectErr
				default:
					return realServer.Append(stream)
				}
			})

			streamID := uuid.New()
			stream, err := Open(ctx, t.TempDir(), streamID, "passthrough://bufnet",
				WithDialOptions(dialOptions...), WithClientID("retry-client"), WithoutFsync())
			if err != nil {
				t.Fatalf("Open retry-client failed: %v", err)
			}
			defer func() {
				if err := stream.Close(); err != nil {
					t.Errorf("stream.Close failed: %v", err)
				}
			}()
			appendAndWaitWitnessCtx(t, ctx, stream, "record-1")

			// Drop session 1 and wait for it to end; session 2 returns the retryable error; session 3 succeeds.
			close(dropFirst)
			select {
			case <-session1Ended:
			case <-ctx.Done():
				t.Fatalf("timed out waiting for session 1 to end: %v", ctx.Err())
			}
			appendAndWaitWitnessCtx(t, ctx, stream, "record-2")

			if got := sessions.Load(); got < 3 {
				t.Fatalf("expected at least 3 sessions (initial + failed retry + recovered), got %d", got)
			}
		})
	}
}

type contextOverrideStream struct {
	pb.WalBuffer_AppendServer
	ctx context.Context
}

func (s *contextOverrideStream) Context() context.Context {
	return s.ctx
}

func dropFirstClosed(ch <-chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

func TestStreamState_RefusedTransitionsOnlyToClosed(t *testing.T) {
	refusedErr := fmt.Errorf("WAL stream refused by server: %w", status.Error(codes.InvalidArgument, "sequence gap"))
	refusedState := stateRefused{err: refusedErr}

	stream := &streamImpl{state: stateReady{}}
	stream.mu.Lock()
	defer stream.mu.Unlock()

	if previous := stream.setStateLocked(refusedState); previous != (stateReady{}) {
		t.Fatalf("expected previous state stateReady, got %T", previous)
	}
	if got := stream.state.UnusableError(); got != refusedErr {
		t.Fatalf("UnusableError() = %v, want %v", got, refusedErr)
	}
	if got := stream.state.DegradedError(); got != nil {
		t.Fatalf("DegradedError() = %v, want nil", got)
	}

	for _, next := range []streamState{
		stateConnecting{},
		stateVerifying{},
		stateReady{},
		stateDegraded{err: &DegradedError{Cause: errors.New("truncate failed")}, truncateSeq: 1},
		stateRefused{err: errors.New("other refusal")},
	} {
		if previous := stream.setStateLocked(next); previous != refusedState {
			t.Fatalf("setStateLocked(%T): expected previous state %+v, got %+v", next, refusedState, previous)
		}
		if stream.state != refusedState {
			t.Fatalf("setStateLocked(%T): expected state to stay %+v, got %+v", next, refusedState, stream.state)
		}
	}

	closedState := stateClosed{}
	if previous := stream.setStateLocked(closedState); previous != refusedState {
		t.Fatalf("setStateLocked(stateClosed): expected previous state %+v, got %+v", refusedState, previous)
	}
	if stream.state != closedState {
		t.Fatalf("expected state to transition to stateClosed, got %+v", stream.state)
	}
	if previous := stream.setStateLocked(refusedState); previous != closedState {
		t.Fatalf("expected stateClosed to remain terminal, got %+v", previous)
	}
}
