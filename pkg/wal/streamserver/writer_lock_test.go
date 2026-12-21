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

package streamserver

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	pb "github.com/gke-labs/in-cluster-storage/pkg/api/wal/v1alpha1"
	"github.com/gke-labs/in-cluster-storage/pkg/errutil"
	"github.com/gke-labs/in-cluster-storage/pkg/grpcutil"
	"github.com/gke-labs/in-cluster-storage/pkg/objectstore/inmemorystorage"
	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func newFakeClock(start time.Time) *fakeClock {
	return &fakeClock{now: start}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

func newTestServer(t *testing.T) *Server {
	t.Helper()
	return newTestServerWithGrace(t, 0, nil)
}

func newTestServerWithGrace(t *testing.T, grace time.Duration, clock Clock) *Server {
	t.Helper()
	return runServer(t, t.Context(), ServerConfig{
		Backend:         inmemorystorage.New(),
		DataDir:         t.TempDir(),
		FlushInterval:   10 * time.Second,
		BatchMaxDelay:   time.Millisecond,
		WriterLockGrace: grace,
		Clock:           clock,
	})
}

func TestDecideGrant(t *testing.T) {
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	grace := 15 * time.Second

	for _, testCase := range []struct {
		name         string
		inputs       grantDecisionInputs
		requester    string
		now          time.Time
		wantDecision grantDecision
		wantNextWake time.Time
	}{
		{"empty holder", grantDecisionInputs{holder: "", lastSessionEnd: t0}, "client-1", t0, grantDecisionLockGranted, time.Time{}},
		{"same client reacquires with session", grantDecisionInputs{holder: "client-1", attachedSessions: 1, lastSessionEnd: t0}, "client-1", t0, grantDecisionLockGranted, time.Time{}},
		{"same client reacquires after detach", grantDecisionInputs{holder: "client-1", inFlight: 1, lastSessionEnd: t0}, "client-1", t0, grantDecisionLockGranted, time.Time{}},
		{"another client refused while attached", grantDecisionInputs{holder: "client-1", attachedSessions: 1, lastSessionEnd: t0}, "client-2", t0, grantDecisionRefusedLockAlreadyHeld, time.Time{}},
		{"another client refused on in flight", grantDecisionInputs{holder: "client-1", inFlight: 1, lastSessionEnd: t0}, "client-2", t0, grantDecisionRefusedRecordsInFlight, time.Time{}},
		{"another client granted when free", grantDecisionInputs{holder: "client-1", lastSessionEnd: t0}, "client-2", t0, grantDecisionLockGranted, time.Time{}},
		{"another client refused inside grace period", grantDecisionInputs{holder: "client-1", lastSessionEnd: t0, gracePeriod: grace}, "client-2", t0.Add(5 * time.Second), grantDecisionRefusedGracePeriod, t0.Add(grace)},
		{"another client granted at grace expiry", grantDecisionInputs{holder: "client-1", lastSessionEnd: t0, gracePeriod: grace}, "client-2", t0.Add(grace), grantDecisionLockGranted, time.Time{}},
		{"another client granted after grace period", grantDecisionInputs{holder: "client-1", lastSessionEnd: t0, gracePeriod: grace}, "client-2", t0.Add(20 * time.Second), grantDecisionLockGranted, time.Time{}},
		{"same client granted inside grace period", grantDecisionInputs{holder: "client-1", lastSessionEnd: t0, gracePeriod: grace}, "client-1", t0.Add(5 * time.Second), grantDecisionLockGranted, time.Time{}},
		{"same client granted after grace period", grantDecisionInputs{holder: "client-1", lastSessionEnd: t0, gracePeriod: grace}, "client-1", t0.Add(20 * time.Second), grantDecisionLockGranted, time.Time{}},
		{"another client refused on in flight after grace period", grantDecisionInputs{holder: "client-1", inFlight: 1, lastSessionEnd: t0, gracePeriod: grace}, "client-2", t0.Add(20 * time.Second), grantDecisionRefusedRecordsInFlight, time.Time{}},
		{"another client refused on in flight inside grace period", grantDecisionInputs{holder: "client-1", inFlight: 1, lastSessionEnd: t0, gracePeriod: grace}, "client-2", t0.Add(5 * time.Second), grantDecisionRefusedRecordsInFlight, time.Time{}},
		{"zero lastSessionEnd with grace period is granted", grantDecisionInputs{holder: "client-1", gracePeriod: grace}, "client-2", t0, grantDecisionLockGranted, time.Time{}},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			gotDecision, gotNextWake := decideGrant(testCase.inputs, testCase.requester, testCase.now)
			if gotDecision != testCase.wantDecision || !gotNextWake.Equal(testCase.wantNextWake) {
				t.Fatalf("decideGrant(%+v, %q, %v) = (%v, %v), want (%v, %v)",
					testCase.inputs, testCase.requester, testCase.now,
					gotDecision, gotNextWake,
					testCase.wantDecision, testCase.wantNextWake)
			}
		})
	}
}

func TestWriterLock_GrantAndConfirm(t *testing.T) {
	server := newTestServer(t)
	ctx := t.Context()
	streamID := uuid.New()

	state, _, _, epoch1, err := server.attachSession(ctx, streamID, 0, "client-1")
	if err != nil || epoch1 == 0 {
		t.Fatalf("claim client-1: err=%v, epoch=%d", err, epoch1)
	}
	if _, _, _, confirmedEpoch, err := server.attachSession(ctx, streamID, epoch1, "client-1"); err != nil || confirmedEpoch != epoch1 {
		t.Fatalf("confirm client-1: err=%v, epoch=%d (want %d)", err, confirmedEpoch, epoch1)
	}

	// Another client claiming while client-1 is attached is refused with Unavailable.
	if _, _, _, _, err = server.attachSession(ctx, streamID, 0, "client-2"); status.Code(err) != codes.Unavailable {
		t.Fatalf("expected Unavailable while attached, got %v", err)
	}

	server.detachSession(ctx, streamID, state, epoch1, "client-1", false)

	// Another client while client-1 still has one attached session is refused with Unavailable.
	if _, _, _, _, err = server.attachSession(ctx, streamID, 0, "client-2"); status.Code(err) != codes.Unavailable {
		t.Fatalf("expected Unavailable while first session attached, got %v", err)
	}

	server.detachSession(ctx, streamID, state, epoch1, "client-1", false)

	// Both sessions of client-1 detached: client-2 claim is granted with epoch1+1.
	client2State, _, _, epoch2, err := server.attachSession(ctx, streamID, 0, "client-2")
	if err != nil || epoch2 != epoch1+1 {
		t.Fatalf("claim client-2: err=%v, epoch=%d (want %d)", err, epoch2, epoch1+1)
	}
	server.detachSession(ctx, streamID, client2State, epoch2, "client-2", false)
	if _, _, _, confirmedEpoch, err := server.attachSession(ctx, streamID, epoch2, "client-2"); err != nil || confirmedEpoch != epoch2 {
		t.Fatalf("confirm client-2: err=%v, epoch=%d (want %d)", err, confirmedEpoch, epoch2)
	}
	server.detachSession(ctx, streamID, client2State, epoch2, "client-2", false)
	state3, _, _, epoch3, err := server.attachSession(ctx, streamID, 0, "client-1")
	if err != nil || epoch3 != epoch2+1 {
		t.Fatalf("claim client-1: err=%v, epoch=%d (want %d)", err, epoch3, epoch2+1)
	}
	server.detachSession(ctx, streamID, state3, epoch3, "client-1", false)
}

func TestWriterLock_RefusedWhileHolderAttached(t *testing.T) {
	server := newTestServer(t)
	ctx := t.Context()
	streamID := uuid.New()

	state, _, _, epoch1, err := server.attachSession(ctx, streamID, 0, "client-1")
	if err != nil {
		t.Fatalf("attach client-1: %v", err)
	}
	defer server.detachSession(ctx, streamID, state, epoch1, "client-1", false)

	_, _, _, _, err = server.attachSession(ctx, streamID, 0, "client-2")
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("expected codes.Unavailable, got %v", err)
	}
	if delay, resend := grpcutil.ResendDelay(err); !resend || delay != writerLockResendDelay {
		t.Fatalf("ResendDelay(%v) = (%v, %v), want (%v, true)", err, delay, resend, writerLockResendDelay)
	}
	if !strings.Contains(err.Error(), "stream writer lock is held by another client") {
		t.Fatalf("expected lock held message, got %v", err)
	}
	if strings.Contains(err.Error(), "client-1") || strings.Contains(err.Error(), "client-2") {
		t.Fatalf("message must not leak client IDs: %v", err)
	}
}

func TestWriterLock_InFlightRefusedUntilCommitted(t *testing.T) {
	server := newTestServer(t)
	ctx := t.Context()
	streamID := uuid.New()

	state, _, _, epoch1, err := server.attachSession(ctx, streamID, 0, "client-1")
	if err != nil {
		t.Fatalf("attach client-1: %v", err)
	}
	state.mu.Lock()
	state.inFlight = 1
	state.mu.Unlock()
	server.detachSession(ctx, streamID, state, epoch1, "client-1", false)

	// Another client while records are still in flight is refused with Unavailable.
	_, _, _, _, err = server.attachSession(ctx, streamID, 0, "client-2")
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("expected codes.Unavailable, got %v", err)
	}
	if delay, resend := grpcutil.ResendDelay(err); !resend || delay != writerLockResendDelay {
		t.Fatalf("ResendDelay(%v) = (%v, %v), want (%v, true)", err, delay, resend, writerLockResendDelay)
	}
	if !strings.Contains(err.Error(), "stream writer lock is waiting for records of its previous holder to be committed") {
		t.Fatalf("expected records in flight message, got %v", err)
	}
	if strings.Contains(err.Error(), "client-1") || strings.Contains(err.Error(), "client-2") {
		t.Fatalf("message must not leak client IDs: %v", err)
	}

	// Commit the in-flight item.
	server.commitItems(ctx, []incomingItem{{streamID: streamID, streamSeq: 1, epoch: epoch1, payload: []byte("rec")}})

	// Client-2 claims again: granted with epoch1+1, and watermark equals stream's watermark (1).
	client2State, witnessSeq, _, epoch2, err := server.attachSession(ctx, streamID, 0, "client-2")
	if err != nil || epoch2 != epoch1+1 {
		t.Fatalf("attach client-2 after commit: err=%v, epoch=%d (want %d)", err, epoch2, epoch1+1)
	}
	if witnessSeq != 1 {
		t.Fatalf("expected witness watermark 1, got %d", witnessSeq)
	}
	server.detachSession(ctx, streamID, client2State, epoch2, "client-2", false)
}

func TestWriterLock_EmptyClientIDRejected(t *testing.T) {
	server, address, cleanup := startTestServer(t, inmemorystorage.New(), t.TempDir())
	t.Cleanup(cleanup)

	ctx := t.Context()
	streamID := uuid.New()

	if _, _, _, _, err := server.attachSession(ctx, streamID, 0, ""); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("attachSession with empty client_id = %v, want InvalidArgument", err)
	}

	session, _, err := openClientEpochSession(ctx, t, address, streamID, 0, "")
	if session != nil {
		session.close(t)
	}
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("Append Hello with empty client_id = %v, want InvalidArgument", err)
	}
}

func TestWriterLock_NotLeaderLeavesNoHolderOrSessionCount(t *testing.T) {
	server := newTestServer(t)
	ctx := t.Context()
	streamID := uuid.New()

	state, _, _, epoch1, err := server.attachSession(ctx, streamID, 0, "client-1")
	if err != nil {
		t.Fatalf("initial attach: %v", err)
	}
	server.detachSession(ctx, streamID, state, epoch1, "client-1", false)

	// Attempt confirmation with a stale epoch: refused with NotLeader without altering state.
	staleEpoch := epoch1 - 1
	if staleEpoch == 0 {
		staleEpoch = epoch1 + 1
	}
	_, _, _, _, err = server.attachSession(ctx, streamID, staleEpoch, "client-not-leader")
	assertNotLeaderError(t, err, streamID, staleEpoch, epoch1)
	if delay, resend := grpcutil.ResendDelay(err); resend {
		t.Fatalf("expected not-leader status not to satisfy ResendDelay, got delay %v", delay)
	}

	state.mu.Lock()
	defer state.mu.Unlock()
	if state.holder != "client-1" {
		t.Fatalf("expected holder to remain client-1, got %q", state.holder)
	}
	if state.epoch != epoch1 {
		t.Fatalf("expected epoch to remain %d, got %d", epoch1, state.epoch)
	}
	if state.holderSessions != 0 {
		t.Fatalf("expected holderSessions 0, got %d", state.holderSessions)
	}
	if state.attachments != 0 {
		t.Fatalf("expected attachments 0, got %d", state.attachments)
	}
	if state.waiters != 0 {
		t.Fatalf("expected waiters 0, got %d", state.waiters)
	}
}

func TestAppend_WriterLockOverWire(t *testing.T) {
	ctx := t.Context()
	server, address, cleanup := startTestServer(t, inmemorystorage.New(), t.TempDir())
	t.Cleanup(func() {
		cleanup()
	})

	streamID := uuid.New()
	clientID1 := []byte("client-wire-1")
	clientID2 := []byte("client-wire-2")

	openAppend := func(sessionCtx context.Context, epoch uint64, clientID []byte) (*grpc.ClientConn, *pb.HelloAck) {
		connection, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			t.Fatalf("grpc.NewClient: %v", err)
		}
		stream, err := pb.NewStreamServerClient(connection).Append(sessionCtx)
		if err != nil {
			errutil.CloseAndLog(connection, "client connection")
			t.Fatalf("Append: %v", err)
		}
		if err := stream.Send(&pb.AppendRequest{
			Msg: &pb.AppendRequest_Hello{
				Hello: &pb.Hello{
					StreamId: streamID[:],
					Epoch:    epoch,
					ClientId: clientID,
				},
			},
		}); err != nil {
			errutil.CloseAndLog(connection, "client connection")
			t.Fatalf("Send Hello: %v", err)
		}
		response, err := stream.Recv()
		if err != nil {
			errutil.CloseAndLog(connection, "client connection")
			t.Fatalf("Recv HelloAck: %v", err)
		}
		helloAck := response.GetHelloAck()
		if helloAck == nil {
			errutil.CloseAndLog(connection, "client connection")
			t.Fatalf("expected HelloAck, got %v", response)
		}
		return connection, helloAck
	}

	// 1. Client 1 claims: HelloAck returns a non-zero server-issued epoch.
	session1Ctx, cancel1 := context.WithCancel(ctx)
	connection1, helloAck1 := openAppend(session1Ctx, 0, clientID1)
	defer func() {
		if err := connection1.Close(); err != nil {
			t.Errorf("connection1.Close failed: %v", err)
		}
	}()
	epoch1 := helloAck1.GetEpoch()
	if epoch1 == 0 {
		t.Fatalf("expected non-zero epoch on first claim, got 0")
	}

	// 2. Client 1 confirms its issued epoch on a second session: same epoch returned.
	session2Ctx, cancel2 := context.WithCancel(ctx)
	connection2, helloAck2 := openAppend(session2Ctx, epoch1, clientID1)
	defer func() {
		if err := connection2.Close(); err != nil {
			t.Errorf("connection2.Close failed: %v", err)
		}
	}()
	if helloAck2.GetEpoch() != epoch1 {
		t.Fatalf("expected confirmation epoch %d, got %d", epoch1, helloAck2.GetEpoch())
	}

	// 3. Client 1 leaves (cancel both sessions).
	cancel1()
	cancel2()

	server.mu.RLock()
	state := server.streams[streamID.String()]
	server.mu.RUnlock()

	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(time.Millisecond) {
		state.mu.Lock()
		sessions := state.holderSessions
		state.mu.Unlock()
		if sessions == 0 {
			break
		}
	}
	state.mu.Lock()
	sessions := state.holderSessions
	state.mu.Unlock()
	if sessions != 0 {
		t.Fatalf("timed out waiting for client 1 sessions to detach")
	}

	// 4. Different client claims after client 1 leaves: epoch advances by 1.
	session3Ctx, cancel3 := context.WithCancel(ctx)
	defer cancel3()
	connection3, helloAck3 := openAppend(session3Ctx, 0, clientID2)
	defer func() {
		if err := connection3.Close(); err != nil {
			t.Errorf("connection3.Close failed: %v", err)
		}
	}()
	if helloAck3.GetEpoch() != epoch1+1 {
		t.Fatalf("expected epoch %d for different client claim, got %d", epoch1+1, helloAck3.GetEpoch())
	}
}

func setupGraceTest(t *testing.T) (*Server, *fakeClock, *streamState, uuid.UUID, uint64) {
	t.Helper()
	clock := newFakeClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	server := newTestServerWithGrace(t, 15*time.Second, clock)
	streamID := uuid.New()
	state, _, _, epoch1, err := server.attachSession(t.Context(), streamID, 0, "client-1")
	if err != nil {
		t.Fatalf("attach client-1: %v", err)
	}
	server.detachSession(t.Context(), streamID, state, epoch1, "client-1", false)
	return server, clock, state, streamID, epoch1
}

func TestWriterLock_GracePeriodRefusesOtherClient(t *testing.T) {
	server, clock, state, streamID, epoch1 := setupGraceTest(t)
	ctx := t.Context()

	// Advance clock within grace period.
	clock.Advance(5 * time.Second)

	// Another client claiming inside the grace period is refused with Unavailable and leaves waiters at zero.
	_, _, _, _, err := server.attachSession(ctx, streamID, 0, "client-2")
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("expected codes.Unavailable, got %v", err)
	}
	if delay, resend := grpcutil.ResendDelay(err); !resend || delay != 10*time.Second {
		t.Fatalf("ResendDelay(%v) = (%v, %v), want (%v, true)", err, delay, resend, 10*time.Second)
	}
	if !strings.Contains(err.Error(), "stream writer lock is reserved for its previous holder") {
		t.Fatalf("expected reservation message, got %v", err)
	}
	if strings.Contains(err.Error(), "client-1") || strings.Contains(err.Error(), "client-2") {
		t.Fatalf("message must not leak client IDs: %v", err)
	}
	state.mu.Lock()
	waiters := state.waiters
	state.mu.Unlock()
	if waiters != 0 {
		t.Fatalf("expected waiters=0, got %d", waiters)
	}

	// The holder itself confirming its epoch is granted at once without advancing the epoch.
	holderState, _, _, confirmedEpoch, err := server.attachSession(ctx, streamID, epoch1, "client-1")
	if err != nil || confirmedEpoch != epoch1 {
		t.Fatalf("confirm client-1 within grace: err=%v, epoch=%d (want %d)", err, confirmedEpoch, epoch1)
	}
	server.detachSession(ctx, streamID, holderState, confirmedEpoch, "client-1", false)

	// Advance clock past the grace period.
	clock.Advance(20 * time.Second)

	// After the clock passes the grace period the other client's claim is granted with epoch1+1.
	client2State, _, _, epoch2, err := server.attachSession(ctx, streamID, 0, "client-2")
	if err != nil || epoch2 != epoch1+1 {
		t.Fatalf("claim client-2 after grace period: err=%v, epoch=%d (want %d)", err, epoch2, epoch1+1)
	}
	server.detachSession(ctx, streamID, client2State, epoch2, "client-2", false)
}

func TestWriterLock_SameClientGrantedInsideGracePeriod(t *testing.T) {
	server, clock, state, streamID, epoch1 := setupGraceTest(t)

	// Advance clock within grace period.
	clock.Advance(5 * time.Second)

	// Same client reconnects confirming its epoch: granted at once.
	_, _, _, confirmedEpoch, err := server.attachSession(t.Context(), streamID, epoch1, "client-1")
	if err != nil || confirmedEpoch != epoch1 {
		t.Fatalf("confirm client-1 within grace: err=%v, epoch=%d (want %d)", err, confirmedEpoch, epoch1)
	}
	server.detachSession(t.Context(), streamID, state, confirmedEpoch, "client-1", false)
}

func TestAppend_RefusedHelloOverWire(t *testing.T) {
	ctx := t.Context()
	_, address, cleanup := startTestServer(t, inmemorystorage.New(), t.TempDir())
	t.Cleanup(func() {
		cleanup()
	})

	streamID := uuid.New()
	clientID1 := []byte("client-wire-1")
	clientID2 := []byte("client-wire-2")

	// Client 1 connects and claims.
	session1Ctx, cancel1 := context.WithCancel(ctx)
	defer cancel1()

	connection1, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}
	defer func() {
		if err := connection1.Close(); err != nil {
			t.Errorf("connection1.Close: %v", err)
		}
	}()

	stream1, err := pb.NewStreamServerClient(connection1).Append(session1Ctx)
	if err != nil {
		t.Fatalf("Append 1: %v", err)
	}
	if err := stream1.Send(&pb.AppendRequest{
		Msg: &pb.AppendRequest_Hello{
			Hello: &pb.Hello{
				StreamId: streamID[:],
				ClientId: clientID1,
			},
		},
	}); err != nil {
		t.Fatalf("Send Hello 1: %v", err)
	}
	response1, err := stream1.Recv()
	if err != nil {
		t.Fatalf("Recv HelloAck 1: %v", err)
	}
	if response1.GetHelloAck() == nil {
		t.Fatalf("expected HelloAck, got %v", response1)
	}

	// Client 2 claims the same stream: Hello is refused and ends RPC with Unavailable.
	connection2, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}
	defer func() {
		if err := connection2.Close(); err != nil {
			t.Errorf("connection2.Close: %v", err)
		}
	}()

	stream2, err := pb.NewStreamServerClient(connection2).Append(ctx)
	if err != nil {
		t.Fatalf("Append 2: %v", err)
	}
	if err := stream2.Send(&pb.AppendRequest{
		Msg: &pb.AppendRequest_Hello{
			Hello: &pb.Hello{
				StreamId: streamID[:],
				ClientId: clientID2,
			},
		},
	}); err != nil {
		t.Fatalf("Send Hello 2: %v", err)
	}
	_, err = stream2.Recv()
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("expected codes.Unavailable, got %v", err)
	}
	if delay, resend := grpcutil.ResendDelay(err); !resend || delay != writerLockResendDelay {
		t.Fatalf("ResendDelay(%v) = (%v, %v), want (%v, true)", err, delay, resend, writerLockResendDelay)
	}
	if !strings.Contains(err.Error(), "stream writer lock is held by another client") {
		t.Fatalf("expected lock held message, got %v", err)
	}
	if strings.Contains(err.Error(), "client-wire-1") || strings.Contains(err.Error(), "client-wire-2") {
		t.Fatalf("message must not leak client IDs: %v", err)
	}
}

func TestAppend_CleanlyEndedSessionExitsForwarder(t *testing.T) {
	ctx := t.Context()
	server, address, cleanup := startTestServer(t, inmemorystorage.New(), t.TempDir())
	t.Cleanup(func() {
		cleanup()
	})

	streamID := uuid.New()
	clientID := []byte("client-clean-close")

	connection, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}
	defer func() {
		if err := connection.Close(); err != nil {
			t.Errorf("connection.Close: %v", err)
		}
	}()

	stream, err := pb.NewStreamServerClient(connection).Append(ctx)
	if err != nil {
		t.Fatalf("Append: %v", err)
	}

	if err := stream.Send(&pb.AppendRequest{
		Msg: &pb.AppendRequest_Hello{
			Hello: &pb.Hello{
				StreamId: streamID[:],
				ClientId: clientID,
			},
		},
	}); err != nil {
		t.Fatalf("Send Hello: %v", err)
	}

	response, err := stream.Recv()
	if err != nil {
		t.Fatalf("Recv HelloAck: %v", err)
	}
	if response.GetHelloAck() == nil {
		t.Fatalf("expected HelloAck, got %v", response)
	}

	if err := stream.CloseSend(); err != nil {
		t.Fatalf("CloseSend: %v", err)
	}

	// Read until the stream closes (io.EOF).
	for {
		_, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("Recv to end: %v", err)
		}
	}

	// Verify that waiters and attachments reach zero.
	server.mu.RLock()
	state := server.streams[streamID.String()]
	server.mu.RUnlock()

	if state == nil {
		t.Fatalf("stream state not found for %s", streamID)
	}

	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(time.Millisecond) {
		state.mu.Lock()
		waiters := state.waiters
		attachments := state.attachments
		state.mu.Unlock()

		if waiters == 0 && attachments == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for forwarder to exit: waiters=%d, attachments=%d", waiters, attachments)
		}
	}
}

func TestAppend_CleanEndReleasesWriterLock(t *testing.T) {
	ctx := t.Context()
	clock := newFakeClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	server, address, cleanup := startTestServerWithConfig(t, ServerConfig{
		Backend:         inmemorystorage.New(),
		DataDir:         t.TempDir(),
		WriterLockGrace: 15 * time.Second,
		Clock:           clock,
	})
	t.Cleanup(cleanup)

	openAppendStream := func(sessionCtx context.Context) (*grpc.ClientConn, pb.StreamServer_AppendClient) {
		conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			t.Fatalf("grpc.NewClient: %v", err)
		}
		stream, err := pb.NewStreamServerClient(conn).Append(sessionCtx)
		if err != nil {
			errutil.CloseAndLog(conn, "client connection")
			t.Fatalf("Append: %v", err)
		}
		return conn, stream
	}

	sendHello := func(stream pb.StreamServer_AppendClient, streamID uuid.UUID, epoch uint64, clientID []byte) error {
		return stream.Send(&pb.AppendRequest{
			Msg: &pb.AppendRequest_Hello{
				Hello: &pb.Hello{
					StreamId: streamID[:],
					Epoch:    epoch,
					ClientId: clientID,
				},
			},
		})
	}

	recvHelloAck := func(stream pb.StreamServer_AppendClient) (*pb.HelloAck, error) {
		resp, err := stream.Recv()
		if err != nil {
			return nil, err
		}
		ack := resp.GetHelloAck()
		if ack == nil {
			return nil, fmt.Errorf("expected HelloAck, got %v", resp)
		}
		return ack, nil
	}

	closeSendAndDrainEOF := func(stream pb.StreamServer_AppendClient) {
		if err := stream.CloseSend(); err != nil {
			t.Fatalf("CloseSend: %v", err)
		}
		for {
			_, err := stream.Recv()
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				t.Fatalf("Recv until EOF: %v", err)
			}
		}
	}

	// 1. Client 1 claims, half-closes, the handler returns; client 2's claim is granted with epoch+1.
	t.Run("clean end releases lock", func(t *testing.T) {
		streamID := uuid.New()
		clientID1 := []byte("client-1")
		clientID2 := []byte("client-2")

		conn1, stream1 := openAppendStream(ctx)
		defer func() {
			_ = conn1.Close()
		}()

		if err := sendHello(stream1, streamID, 0, clientID1); err != nil {
			t.Fatalf("sendHello client-1: %v", err)
		}
		ack1, err := recvHelloAck(stream1)
		if err != nil {
			t.Fatalf("recvHelloAck client-1: %v", err)
		}
		if ack1.GetEpoch() == 0 {
			t.Fatalf("expected non-zero epoch for client-1 claim, got 0")
		}

		closeSendAndDrainEOF(stream1)

		conn2, stream2 := openAppendStream(ctx)
		defer func() {
			_ = conn2.Close()
		}()

		if err := sendHello(stream2, streamID, 0, clientID2); err != nil {
			t.Fatalf("sendHello client-2: %v", err)
		}
		ack2, err := recvHelloAck(stream2)
		if err != nil {
			t.Fatalf("expected client-2 Hello to be granted, got: %v", err)
		}
		if ack2.GetEpoch() != ack1.GetEpoch()+1 {
			t.Fatalf("expected client-2 epoch %d, got %d", ack1.GetEpoch()+1, ack2.GetEpoch())
		}
		closeSendAndDrainEOF(stream2)
	})

	// 2. Client 1 claims and its session is cancelled instead; client 2's claim is refused with the grace-period reason.
	t.Run("cancelled session retains lock for grace period", func(t *testing.T) {
		streamID := uuid.New()
		clientID1 := []byte("client-1")
		clientID2 := []byte("client-2")

		session1Ctx, cancel1 := context.WithCancel(ctx)
		conn1, stream1 := openAppendStream(session1Ctx)
		defer func() {
			_ = conn1.Close()
		}()

		if err := sendHello(stream1, streamID, 0, clientID1); err != nil {
			t.Fatalf("sendHello client-1: %v", err)
		}
		ack1, err := recvHelloAck(stream1)
		if err != nil {
			t.Fatalf("recvHelloAck client-1: %v", err)
		}
		if ack1.GetEpoch() == 0 {
			t.Fatalf("expected non-zero epoch for client-1 claim, got 0")
		}

		cancel1()

		// Wait for client 1 session to finish detaching on server.
		server.mu.RLock()
		st := server.streams[streamID.String()]
		server.mu.RUnlock()
		if st == nil {
			t.Fatalf("stream state not found for %s", streamID)
		}
		for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(time.Millisecond) {
			st.mu.Lock()
			sessions := st.holderSessions
			st.mu.Unlock()
			if sessions == 0 {
				break
			}
		}
		st.mu.Lock()
		sessions := st.holderSessions
		st.mu.Unlock()
		if sessions != 0 {
			t.Fatalf("timed out waiting for client 1 session to detach after cancel")
		}

		conn2, stream2 := openAppendStream(ctx)
		defer func() {
			_ = conn2.Close()
		}()

		if err := sendHello(stream2, streamID, 0, clientID2); err != nil {
			t.Fatalf("sendHello client-2: %v", err)
		}
		_, err = recvHelloAck(stream2)
		if status.Code(err) != codes.Unavailable {
			t.Fatalf("expected codes.Unavailable inside grace period, got %v", err)
		}
		if !strings.Contains(err.Error(), "stream writer lock is reserved for its previous holder") {
			t.Fatalf("expected grace period reservation message, got %v", err)
		}
	})

	// 3. Client 1 has two confirmed sessions of the same epoch and half-closes one; client 2 is refused as held by another client.
	t.Run("two sessions and half-close one keeps lock held", func(t *testing.T) {
		streamID := uuid.New()
		clientID1 := []byte("client-1")
		clientID2 := []byte("client-2")

		session1Ctx, cancel1 := context.WithCancel(ctx)
		defer cancel1()
		conn1, stream1 := openAppendStream(session1Ctx)
		defer func() {
			_ = conn1.Close()
		}()

		if err := sendHello(stream1, streamID, 0, clientID1); err != nil {
			t.Fatalf("sendHello client-1 session 1: %v", err)
		}
		ack1, err := recvHelloAck(stream1)
		if err != nil {
			t.Fatalf("recvHelloAck client-1 session 1: %v", err)
		}
		epoch1 := ack1.GetEpoch()
		if epoch1 == 0 {
			t.Fatalf("expected non-zero epoch for first session, got 0")
		}

		session2Ctx, cancel2 := context.WithCancel(ctx)
		defer cancel2()
		conn2, stream2 := openAppendStream(session2Ctx)
		defer func() {
			_ = conn2.Close()
		}()

		if err := sendHello(stream2, streamID, epoch1, clientID1); err != nil {
			t.Fatalf("sendHello client-1 session 2: %v", err)
		}
		ack2, err := recvHelloAck(stream2)
		if err != nil {
			t.Fatalf("recvHelloAck client-1 session 2: %v", err)
		}
		if ack2.GetEpoch() != epoch1 {
			t.Fatalf("expected confirmation epoch %d for second session, got %d", epoch1, ack2.GetEpoch())
		}

		closeSendAndDrainEOF(stream1)

		conn3, stream3 := openAppendStream(ctx)
		defer func() {
			_ = conn3.Close()
		}()

		if err := sendHello(stream3, streamID, 0, clientID2); err != nil {
			t.Fatalf("sendHello client-2: %v", err)
		}
		_, err = recvHelloAck(stream3)
		if status.Code(err) != codes.Unavailable {
			t.Fatalf("expected codes.Unavailable while another session is held, got %v", err)
		}
		if !strings.Contains(err.Error(), "stream writer lock is held by another client") {
			t.Fatalf("expected lock held message, got %v", err)
		}
	})
}

func TestWriterLock_IdleEvictionKeepsStreamInsideGracePeriod(t *testing.T) {
	server, clock, _, _, _ := setupGraceTest(t)

	// Advance within grace period: eviction must keep the stream.
	clock.Advance(5 * time.Second)
	server.evictIdleStreams(t.Context())
	if count := server.StreamCount(); count != 1 {
		t.Fatalf("expected stream retained during grace period, got count %d", count)
	}

	// Advance past grace period: eviction removes the idle stream.
	clock.Advance(15 * time.Second)
	server.evictIdleStreams(t.Context())
	if count := server.StreamCount(); count != 0 {
		t.Fatalf("expected stream evicted after grace period, got count %d", count)
	}
}

func startTestServerWithConfig(t *testing.T, config ServerConfig) (*Server, string, func()) {
	t.Helper()
	ctx := t.Context()
	if config.FlushInterval <= 0 {
		config.FlushInterval = 10 * time.Second
	}
	if config.BatchMaxDelay <= 0 {
		config.BatchMaxDelay = 2 * time.Millisecond
	}
	server, stopServer := startServer(t, ctx, config)

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to listen: %v", err)
	}

	grpcServer := grpc.NewServer()
	pb.RegisterStreamServerServer(grpcServer, server)

	go func() {
		if serveErr := grpcServer.Serve(listener); serveErr != nil && !errors.Is(serveErr, net.ErrClosed) {
			t.Errorf("grpc serve error: %v", serveErr)
		}
	}()

	cleanup := func() {
		grpcServer.GracefulStop()
		if closeErr := listener.Close(); closeErr != nil && !errors.Is(closeErr, net.ErrClosed) {
			t.Errorf("listener.Close: %v", closeErr)
		}
		if err := stopServer(); err != nil {
			t.Errorf("server.Run: %v", err)
		}
	}
	return server, listener.Addr().String(), cleanup
}

func TestWriterLock_RestartRemembersHolder(t *testing.T) {
	ctx := t.Context()
	dataDir := t.TempDir()
	backend := inmemorystorage.New()
	streamID := uuid.New()
	clientID1 := []byte("client-wire-1")
	clientID2 := []byte("client-wire-2")

	openAppend := func(address string, sessionCtx context.Context, epoch uint64, clientID []byte) (*grpc.ClientConn, *pb.HelloAck, error) {
		connection, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			return nil, nil, err
		}
		stream, err := pb.NewStreamServerClient(connection).Append(sessionCtx)
		if err != nil {
			errutil.CloseAndLog(connection, "client connection")
			return nil, nil, err
		}
		if err := stream.Send(&pb.AppendRequest{
			Msg: &pb.AppendRequest_Hello{
				Hello: &pb.Hello{
					StreamId: streamID[:],
					Epoch:    epoch,
					ClientId: clientID,
				},
			},
		}); err != nil {
			errutil.CloseAndLog(connection, "client connection")
			return nil, nil, err
		}
		response, err := stream.Recv()
		if err != nil {
			errutil.CloseAndLog(connection, "client connection")
			return nil, nil, err
		}
		helloAck := response.GetHelloAck()
		if helloAck == nil {
			errutil.CloseAndLog(connection, "client connection")
			return nil, nil, fmt.Errorf("expected HelloAck, got %v", response)
		}
		return connection, helloAck, nil
	}

	// 1. Start server 1 with a grace period of 15 seconds.
	_, address1, cleanup1 := startTestServerWithConfig(t, ServerConfig{
		Backend:         backend,
		DataDir:         dataDir,
		WriterLockGrace: 15 * time.Second,
	})

	// Client 1 claims: server issues a non-zero epoch.
	session1Ctx, cancel1 := context.WithCancel(ctx)
	connection1, helloAck1, err := openAppend(address1, session1Ctx, 0, clientID1)
	if err != nil {
		t.Fatalf("openAppend client 1 on server 1: %v", err)
	}
	epoch1 := helloAck1.GetEpoch()
	if epoch1 == 0 {
		t.Fatalf("expected non-zero epoch on first claim, got 0")
	}

	// Client 1 closes session and server 1 shuts down.
	cancel1()
	if err := connection1.Close(); err != nil {
		t.Errorf("connection1.Close failed: %v", err)
	}
	cleanup1()

	// 2. Start server 2 with the same data directory and grace period.
	_, address2, cleanup2 := startTestServerWithConfig(t, ServerConfig{
		Backend:         backend,
		DataDir:         dataDir,
		WriterLockGrace: 15 * time.Second,
	})
	defer cleanup2()

	// Client 2 claims: server 2 lazily loads holder file, sees client 1 was holder,
	// and refuses client 2 during the grace period.
	session2Ctx, cancel2 := context.WithCancel(ctx)
	defer cancel2()
	connection2, _, err := openAppend(address2, session2Ctx, 0, clientID2)
	if connection2 != nil {
		t.Cleanup(func() {
			if err := connection2.Close(); err != nil {
				t.Errorf("connection2.Close: %v", err)
			}
		})
	}
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("expected Unavailable for different client during grace period, got %v", err)
	}
	if !strings.Contains(err.Error(), "stream writer lock is reserved for its previous holder") {
		t.Fatalf("expected reservation message, got %v", err)
	}

	// Client 1 confirms its persisted epoch: recognized at once without advancing epoch.
	session3Ctx, cancel3 := context.WithCancel(ctx)
	defer cancel3()
	connection3, helloAck3, err := openAppend(address2, session3Ctx, epoch1, clientID1)
	if err != nil {
		t.Fatalf("openAppend client 1 on server 2: %v", err)
	}
	t.Cleanup(func() {
		if err := connection3.Close(); err != nil {
			t.Errorf("connection3.Close: %v", err)
		}
	})
	if helloAck3.GetEpoch() != epoch1 {
		t.Fatalf("expected confirmed epoch %d on server 2, got %d", epoch1, helloAck3.GetEpoch())
	}
}

// testHolderStore wraps writerLockStore to allow blocking or failing save calls.
type testHolderStore struct {
	writerLockStore
	saveStarted chan struct{}
	unblockSave chan struct{}
	failSave    atomic.Bool
	saves       atomic.Int32
}

func (s *testHolderStore) save(streamID uuid.UUID, record writerLockRecord) error {
	s.saves.Add(1)
	if s.saveStarted != nil {
		select {
		case <-s.saveStarted:
		default:
			close(s.saveStarted)
		}
	}
	if s.unblockSave != nil {
		<-s.unblockSave
	}
	if s.failSave.Swap(false) {
		return errors.New("simulated save failure")
	}
	return s.writerLockStore.save(streamID, record)
}

var _ = (*testHolderStore).save

func TestWriterLock_BlockedSave(t *testing.T) {
	ctx := t.Context()
	server := newTestServer(t)

	blocker := &testHolderStore{
		writerLockStore: server.holderStore,
		saveStarted:     make(chan struct{}),
		unblockSave:     make(chan struct{}),
	}
	server.holderStore = blocker

	streamID := uuid.New()

	client1Err := make(chan error, 1)
	go func() {
		_, _, _, _, err := server.attachSession(ctx, streamID, 0, "client-1")
		client1Err <- err
	}()

	select {
	case <-blocker.saveStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for save to start")
	}

	// A second claimant's Hello does not return while the save is blocked.
	client2Err := make(chan error, 1)
	go func() {
		_, _, _, _, err := server.attachSession(ctx, streamID, 0, "client-2")
		client2Err <- err
	}()

	select {
	case err := <-client2Err:
		t.Fatalf("client 2 returned while save was blocked: %v", err)
	case <-time.After(50 * time.Millisecond):
	}

	// Stopping Server.Run returns promptly meanwhile.
	closeServer, stopCloseServer := startServer(t, ctx, ServerConfig{
		Backend:       inmemorystorage.New(),
		DataDir:       t.TempDir(),
		FlushInterval: 10 * time.Second,
		BatchMaxDelay: time.Millisecond,
	})
	closeBlocker := &testHolderStore{
		writerLockStore: closeServer.holderStore,
		saveStarted:     make(chan struct{}),
		unblockSave:     make(chan struct{}),
	}
	closeServer.holderStore = closeBlocker

	closeAttachDone := make(chan struct{})
	go func() {
		defer close(closeAttachDone)
		_, _, _, _, _ = closeServer.attachSession(ctx, uuid.New(), 0, "client-close")
	}()
	select {
	case <-closeBlocker.saveStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for close save to start")
	}

	closeDone := make(chan error, 1)
	go func() {
		closeDone <- stopCloseServer()
	}()
	select {
	case err := <-closeDone:
		if err != nil {
			t.Fatalf("stopCloseServer failed: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Server.Run blocked waiting for save in progress")
	}
	close(closeBlocker.unblockSave)
	<-closeAttachDone

	// After the save is released the second claimant is refused as held by another client.
	close(blocker.unblockSave)
	if err1 := <-client1Err; err1 != nil {
		t.Fatalf("client 1 attach failed: %v", err1)
	}

	err2 := <-client2Err
	if status.Code(err2) != codes.Unavailable {
		t.Fatalf("expected Unavailable for second claimant, got %v", err2)
	}
	if !strings.Contains(err2.Error(), "stream writer lock is held by another client") {
		t.Fatalf("expected 'held by another client', got %v", err2)
	}
}

func TestWriterLock_FailedSave(t *testing.T) {
	ctx := t.Context()
	clock := newFakeClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	server := newTestServerWithGrace(t, 15*time.Second, clock)

	failingStore := &testHolderStore{
		writerLockStore: server.holderStore,
	}
	failingStore.failSave.Store(true)
	server.holderStore = failingStore

	streamID := uuid.New()

	// 1. Initial claim fails during save: no grant, holder and epoch in memory unchanged.
	_, _, _, _, err := server.attachSession(ctx, streamID, 0, "client-1")
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("expected Unavailable on failed save, got %v", err)
	}

	server.mu.RLock()
	state := server.streams[streamID.String()]
	server.mu.RUnlock()
	if state == nil {
		t.Fatal("expected stream state to exist")
	}

	state.mu.Lock()
	holder := state.holder
	sessions := state.holderSessions
	epoch := state.epoch
	state.mu.Unlock()
	if holder != "" || sessions != 0 || epoch != 0 {
		t.Fatalf("expected empty holder, 0 sessions, epoch 0 after failed save, got holder=%q, sessions=%d, epoch=%d", holder, sessions, epoch)
	}

	// 2. Run the eviction pass: the state must survive it because saveFailed is in memory.
	server.evictIdleStreams(ctx)
	if count := server.StreamCount(); count != 1 {
		t.Fatalf("expected stream state to survive eviction after failed save, got count %d", count)
	}

	// 3. The same client's next claim writes the file again and is granted.
	state, _, _, epoch1, err := server.attachSession(ctx, streamID, 0, "client-1")
	if err != nil || epoch1 == 0 {
		t.Fatalf("claim client-1 retry: err=%v, epoch=%d", err, epoch1)
	}

	if failingStore.saves.Load() != 2 {
		t.Fatalf("expected 2 save calls, got %d", failingStore.saves.Load())
	}

	state.mu.Lock()
	holder = state.holder
	state.mu.Unlock()
	if holder != "client-1" {
		t.Fatalf("expected holder=client-1, got %q", holder)
	}

	loaded, err := server.holderStore.load(streamID)
	if err != nil || loaded != (writerLockRecord{epoch: epoch1, holder: "client-1"}) {
		t.Fatalf("load on disk: got (%+v, %v), want ({epoch:%d holder:client-1}, nil)", loaded, err, epoch1)
	}

	// Confirmation with matching epoch and holder writes nothing.
	state2, _, _, confirmedEpoch, err := server.attachSession(ctx, streamID, epoch1, "client-1")
	if err != nil || confirmedEpoch != epoch1 {
		t.Fatalf("confirm client-1: err=%v, epoch=%d (want %d)", err, confirmedEpoch, epoch1)
	}

	if failingStore.saves.Load() != 2 {
		t.Fatalf("repeat confirmation must not save, got %d saves", failingStore.saves.Load())
	}

	// Detach both sessions of client A so holderSessions is 0.
	server.detachSession(ctx, streamID, state, epoch1, "client-1", false)
	server.detachSession(ctx, streamID, state2, epoch1, "client-1", false)

	// 4. Client A has detached. After the grace period, client B's claim save fails
	// (the wrapper fails it after writing nothing).
	clock.Advance(20 * time.Second)
	failingStore.failSave.Store(true)

	_, _, _, _, err = server.attachSession(ctx, streamID, 0, "client-2")
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("expected Unavailable on client-2 failed save, got %v", err)
	}
	if failingStore.saves.Load() != 3 {
		t.Fatalf("expected 3 save calls after client-2 failed save, got %d", failingStore.saves.Load())
	}

	// Client A confirms its epoch: granted, and save must have been called for A
	// because saveFailed is set, even though the file was last known to name A.
	state3, _, _, confirmedEpoch, err := server.attachSession(ctx, streamID, epoch1, "client-1")
	if err != nil || confirmedEpoch != epoch1 {
		t.Fatalf("confirm client-1 after client-2 failed save: err=%v, epoch=%d (want %d)", err, confirmedEpoch, epoch1)
	}
	defer server.detachSession(ctx, streamID, state3, confirmedEpoch, "client-1", false)

	if failingStore.saves.Load() != 4 {
		t.Fatalf("expected 4 save calls (save must be called for client-1 after failed save), got %d", failingStore.saves.Load())
	}
}

func TestWriterLock_FailedClear(t *testing.T) {
	ctx := t.Context()
	clock := newFakeClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	server := newTestServerWithGrace(t, 15*time.Second, clock)

	failingStore := &testHolderStore{
		writerLockStore: server.holderStore,
	}
	server.holderStore = failingStore

	streamID := uuid.New()

	state, _, _, epoch1, err := server.attachSession(ctx, streamID, 0, "client-1")
	if err != nil || epoch1 == 0 {
		t.Fatalf("claim client-1: err=%v, epoch=%d", err, epoch1)
	}

	// Clean release with clear failing still frees the lock in memory.
	failingStore.failSave.Store(true)
	server.detachSession(ctx, streamID, state, epoch1, "client-1", true)

	if failingStore.saves.Load() != 2 {
		t.Fatalf("expected 2 save calls (client-1 then failed clear), got %d", failingStore.saves.Load())
	}

	state.mu.Lock()
	holder := state.holder
	state.mu.Unlock()
	if holder != "" {
		t.Fatalf("expected lock freed in memory after failed clear, got holder %q", holder)
	}

	state.holderFile.mu.Lock()
	recordedContents := state.holderFile.contents
	state.holderFile.mu.Unlock()
	if recordedContents != (writerLockRecord{epoch: epoch1, holder: "client-1"}) {
		t.Fatalf("expected holderFile to keep last record on failed clear, got %+v", recordedContents)
	}

	// Without advancing the clock, another client's claim is granted and writes the file.
	client2State, _, _, epoch2, err := server.attachSession(ctx, streamID, 0, "client-2")
	if err != nil || epoch2 != epoch1+1 {
		t.Fatalf("claim client-2 after failed clear: err=%v, epoch=%d (want %d)", err, epoch2, epoch1+1)
	}
	defer server.detachSession(ctx, streamID, client2State, epoch2, "client-2", false)

	if failingStore.saves.Load() != 3 {
		t.Fatalf("expected 3 save calls (client-1, failed clear, client-2), got %d", failingStore.saves.Load())
	}
	loaded, err := server.holderStore.load(streamID)
	if err != nil || loaded != (writerLockRecord{epoch: epoch2, holder: "client-2"}) {
		t.Fatalf("load on disk after client-2 grant: got (%+v, %v), want ({epoch:%d holder:client-2}, nil)", loaded, err, epoch2)
	}
}

// schedHolderStore wraps writerLockStore to yield execution inside save so
// idle eviction can run while a save is in progress.
type schedHolderStore struct {
	writerLockStore
}

func (s *schedHolderStore) save(streamID uuid.UUID, record writerLockRecord) error {
	runtime.Gosched()
	return s.writerLockStore.save(streamID, record)
}

var _ = (*schedHolderStore).save

func TestWriterLock_ContentionWithEviction(t *testing.T) {
	ctx := t.Context()
	server := newTestServer(t)

	diskStore, ok := server.holderStore.(*diskWriterLockStore)
	if !ok {
		t.Fatalf("expected *diskWriterLockStore, got %T", server.holderStore)
	}
	locksDir := diskStore.directory
	server.holderStore = &schedHolderStore{writerLockStore: server.holderStore}

	streamID := uuid.New()
	stopEviction := make(chan struct{})
	var evictionWg sync.WaitGroup

	evictionWg.Add(1)
	go func() {
		defer evictionWg.Done()
		for {
			select {
			case <-stopEviction:
				return
			default:
				server.evictIdleStreams(ctx)
				runtime.Gosched()
			}
		}
	}()

	var activeHolders atomic.Int32
	var attachWg sync.WaitGroup

	const targetGrants = 5
	clients := []string{"client-A", "client-B", "client-C", "client-D"}
	for _, clientID := range clients {
		attachWg.Add(1)
		go func(clientID string) {
			defer attachWg.Done()
			grants := 0
			for grants < targetGrants {
				state, _, _, epoch, err := server.attachSession(ctx, streamID, 0, clientID)
				if err != nil {
					runtime.Gosched()
					continue
				}
				grants++
				current := activeHolders.Add(1)
				if current != 1 {
					t.Errorf("client %s: activeHolders = %d, want exactly 1", clientID, current)
				}
				freshStore := newDiskWriterLockStore(locksDir)
				record, err := freshStore.load(streamID)
				if err != nil {
					t.Errorf("client %s: freshStore.load failed: %v", clientID, err)
				} else if record != (writerLockRecord{epoch: epoch, holder: clientID}) {
					t.Errorf("client %s: holder file on disk = %+v, want {epoch:%d holder:%q}", clientID, record, epoch, clientID)
				}
				activeHolders.Add(-1)
				server.detachSession(ctx, streamID, state, epoch, clientID, false)
				runtime.Gosched()
			}
		}(clientID)
	}

	attachWg.Wait()
	close(stopEviction)
	evictionWg.Wait()
}

func TestWriterLock_CorruptAndUnreadableFile(t *testing.T) {
	ctx := t.Context()
	dataDir := t.TempDir()
	server := runServer(t, ctx, ServerConfig{
		Backend: inmemorystorage.New(),
		DataDir: dataDir,
	})

	locksDir := filepath.Join(dataDir, "writer-locks")
	if err := os.MkdirAll(locksDir, 0755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}

	// 1. Corrupt file: not valid hex.
	corruptID := uuid.New()
	corruptPath := filepath.Join(locksDir, corruptID.String())
	if err := os.WriteFile(corruptPath, []byte("not-valid-hex\n"), 0644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	_, _, _, _, err := server.attachSession(ctx, corruptID, 0, "client-1")
	if status.Code(err) != codes.Internal {
		t.Fatalf("expected codes.Internal for corrupt file, got %v", err)
	}
	if strings.Contains(err.Error(), corruptPath) || strings.Contains(err.Error(), dataDir) {
		t.Fatalf("error message must not contain file paths: %v", err)
	}

	// 2. Corrupt file: missing trailing newline.
	noNewlineID := uuid.New()
	noNewlinePath := filepath.Join(locksDir, noNewlineID.String())
	if err := os.WriteFile(noNewlinePath, []byte("636c69656e74"), 0644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	_, _, _, _, err = server.attachSession(ctx, noNewlineID, 0, "client-1")
	if status.Code(err) != codes.Internal {
		t.Fatalf("expected codes.Internal for file without newline, got %v", err)
	}
	if strings.Contains(err.Error(), noNewlinePath) || strings.Contains(err.Error(), dataDir) {
		t.Fatalf("error message must not contain file paths: %v", err)
	}

	// 3. Unreadable file: directory instead of a regular file triggers EISDIR.
	unreadableID := uuid.New()
	unreadablePath := filepath.Join(locksDir, unreadableID.String())
	if err := os.MkdirAll(unreadablePath, 0755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	_, _, _, _, err = server.attachSession(ctx, unreadableID, 0, "client-1")
	if status.Code(err) != codes.Internal {
		t.Fatalf("expected codes.Internal for unreadable file, got %v", err)
	}
	if strings.Contains(err.Error(), unreadablePath) || strings.Contains(err.Error(), dataDir) {
		t.Fatalf("error message must not contain file paths: %v", err)
	}
}

func TestAppend_CleanEndSurvivesEvictionAndRestart(t *testing.T) {
	sayHelloAndClose := func(t *testing.T, address string, streamID uuid.UUID, clientID []byte) *pb.HelloAck {
		t.Helper()
		connection, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			t.Fatalf("grpc.NewClient: %v", err)
		}
		defer func() {
			if err := connection.Close(); err != nil {
				t.Errorf("connection.Close: %v", err)
			}
		}()

		stream, err := pb.NewStreamServerClient(connection).Append(t.Context())
		if err != nil {
			t.Fatalf("Append: %v", err)
		}
		if err := stream.Send(&pb.AppendRequest{
			Msg: &pb.AppendRequest_Hello{
				Hello: &pb.Hello{
					StreamId: streamID[:],
					ClientId: clientID,
				},
			},
		}); err != nil {
			t.Fatalf("Send Hello: %v", err)
		}
		response, err := stream.Recv()
		if err != nil {
			t.Fatalf("Recv HelloAck for %s: %v", clientID, err)
		}
		helloAck := response.GetHelloAck()
		if helloAck == nil {
			t.Fatalf("expected HelloAck, got %v", response)
		}
		if err := stream.CloseSend(); err != nil {
			t.Fatalf("CloseSend: %v", err)
		}
		for {
			_, err := stream.Recv()
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				t.Fatalf("Recv until EOF: %v", err)
			}
		}
		return helloAck
	}

	t.Run("idle eviction", func(t *testing.T) {
		clock := newFakeClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
		server, address, cleanup := startTestServerWithConfig(t, ServerConfig{
			Backend:         inmemorystorage.New(),
			DataDir:         t.TempDir(),
			WriterLockGrace: 15 * time.Second,
			Clock:           clock,
		})
		t.Cleanup(cleanup)

		streamID := uuid.New()
		helloAckA := sayHelloAndClose(t, address, streamID, []byte("client-A"))
		if helloAckA.GetEpoch() == 0 {
			t.Fatalf("expected non-zero epoch for client-A, got 0")
		}

		// Wait for the forwarder goroutine to exit before running the eviction pass.
		server.mu.RLock()
		state := server.streams[streamID.String()]
		server.mu.RUnlock()
		if state == nil {
			t.Fatalf("expected stream state for %s before eviction", streamID)
		}
		for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(time.Millisecond) {
			state.mu.Lock()
			waiters := state.waiters
			state.mu.Unlock()
			if waiters == 0 {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("timed out waiting for forwarder to exit: waiters=%d", waiters)
			}
		}

		server.evictIdleStreams(t.Context())
		if count := server.StreamCount(); count != 0 {
			t.Fatalf("expected stream state to be evicted, got count %d", count)
		}

		helloAckB := sayHelloAndClose(t, address, streamID, []byte("client-B"))
		if helloAckB.GetEpoch() != helloAckA.GetEpoch()+1 {
			t.Fatalf("expected epoch %d for client-B after eviction, got %d", helloAckA.GetEpoch()+1, helloAckB.GetEpoch())
		}
	})

	t.Run("server restart", func(t *testing.T) {
		clock := newFakeClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
		backend := inmemorystorage.New()
		dataDir := t.TempDir()
		streamID := uuid.New()

		_, address1, cleanup1 := startTestServerWithConfig(t, ServerConfig{
			Backend:         backend,
			DataDir:         dataDir,
			WriterLockGrace: 15 * time.Second,
			Clock:           clock,
		})
		helloAckA := sayHelloAndClose(t, address1, streamID, []byte("client-A"))
		if helloAckA.GetEpoch() == 0 {
			t.Fatalf("expected non-zero epoch for client-A, got 0")
		}
		cleanup1()

		_, address2, cleanup2 := startTestServerWithConfig(t, ServerConfig{
			Backend:         backend,
			DataDir:         dataDir,
			WriterLockGrace: 15 * time.Second,
			Clock:           clock,
		})
		t.Cleanup(cleanup2)

		helloAckB := sayHelloAndClose(t, address2, streamID, []byte("client-B"))
		if helloAckB.GetEpoch() != helloAckA.GetEpoch()+1 {
			t.Fatalf("expected epoch %d for client-B after restart, got %d", helloAckA.GetEpoch()+1, helloAckB.GetEpoch())
		}
	})
}

func TestWriterLock_ExpiredHolderEviction(t *testing.T) {
	ctx := t.Context()
	holderPath := func(server *Server, streamID uuid.UUID) string {
		return filepath.Join(server.cfg.DataDir, "writer-locks", streamID.String())
	}
	assertHolderKept := func(t *testing.T, server *Server, streamID uuid.UUID) {
		t.Helper()
		record, err := server.holderStore.load(streamID)
		if err != nil || record.holder != "client-1" {
			t.Fatalf("expected holder client-1 retained on disk, got (%+v, %v)", record, err)
		}
		if _, _, _, _, err := server.attachSession(ctx, streamID, 0, "client-2"); status.Code(err) != codes.Unavailable {
			t.Fatalf("expected codes.Unavailable for client-2, got %v", err)
		}
	}
	assertHolderClearedOnDisk := func(t *testing.T, server *Server, streamID uuid.UUID) {
		t.Helper()
		if _, err := os.Stat(holderPath(server, streamID)); err != nil {
			t.Fatalf("expected writer-lock file retained on disk, stat err=%v", err)
		}
		record, err := server.holderStore.load(streamID)
		if err != nil || record.holder != "" {
			t.Fatalf("expected empty holder on disk, got (%+v, %v)", record, err)
		}
	}

	t.Run("expired holder forgotten", func(t *testing.T) {
		server, clock, _, streamID, epoch1 := setupGraceTest(t)

		clock.Advance(20 * time.Second)
		server.evictIdleStreams(ctx)
		if count := server.StreamCount(); count != 0 {
			t.Fatalf("expected stream evicted after grace period, got count %d", count)
		}
		assertHolderClearedOnDisk(t, server, streamID)

		client2State, _, _, epoch2, err := server.attachSession(ctx, streamID, 0, "client-2")
		if err != nil || epoch2 != epoch1+1 {
			t.Fatalf("claim client-2 after idle eviction past grace: err=%v, epoch=%d (want %d)", err, epoch2, epoch1+1)
		}
		server.detachSession(ctx, streamID, client2State, epoch2, "client-2", false)
	})

	t.Run("attached holder kept", func(t *testing.T) {
		clock := newFakeClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
		server := newTestServerWithGrace(t, 15*time.Second, clock)
		streamID := uuid.New()

		state, _, _, epoch1, err := server.attachSession(ctx, streamID, 0, "client-1")
		if err != nil {
			t.Fatalf("attach client-1: %v", err)
		}
		defer server.detachSession(ctx, streamID, state, epoch1, "client-1", false)

		clock.Advance(60 * time.Second)
		server.evictIdleStreams(ctx)
		assertHolderKept(t, server, streamID)
	})

	t.Run("in-flight appends kept", func(t *testing.T) {
		server, clock, state, streamID, _ := setupGraceTest(t)
		state.mu.Lock()
		state.inFlight = 1
		state.mu.Unlock()
		defer func() {
			state.mu.Lock()
			state.inFlight = 0
			state.mu.Unlock()
		}()

		clock.Advance(60 * time.Second)
		server.evictIdleStreams(ctx)
		assertHolderKept(t, server, streamID)
	})

	t.Run("inside grace period kept", func(t *testing.T) {
		server, clock, _, streamID, _ := setupGraceTest(t)

		clock.Advance(15*time.Second - time.Nanosecond)
		server.evictIdleStreams(ctx)

		record, err := server.holderStore.load(streamID)
		if err != nil || record.holder != "client-1" {
			t.Fatalf("expected holder client-1 retained 1ns before grace expiry, got (%+v, %v)", record, err)
		}
		_, _, _, _, err = server.attachSession(ctx, streamID, 0, "client-2")
		if status.Code(err) != codes.Unavailable {
			t.Fatalf("expected codes.Unavailable 1ns before grace expiry, got %v", err)
		}
		if delay, resend := grpcutil.ResendDelay(err); !resend || delay != time.Nanosecond {
			t.Fatalf("ResendDelay(%v) = (%v, %v), want (1ns, true)", err, delay, resend)
		}

		clock.Advance(time.Nanosecond)
		server.evictIdleStreams(ctx)
		assertHolderClearedOnDisk(t, server, streamID)
	})

	t.Run("failed clear retried", func(t *testing.T) {
		server, clock, state, streamID, epoch1 := setupGraceTest(t)
		failingStore := &testHolderStore{writerLockStore: server.holderStore}
		server.holderStore = failingStore

		clock.Advance(20 * time.Second)
		failingStore.failSave.Store(true)
		server.evictIdleStreams(ctx)

		if count := server.StreamCount(); count != 1 {
			t.Fatalf("expected stream retained after failed clear, got count %d", count)
		}
		record, err := server.holderStore.load(streamID)
		if err != nil || record.holder != "client-1" {
			t.Fatalf("expected holder client-1 retained on disk after failed clear, got (%+v, %v)", record, err)
		}
		state.mu.Lock()
		holder, lastSessionEnd := state.holder, state.lastSessionEnd
		state.mu.Unlock()
		if holder != "client-1" || lastSessionEnd.IsZero() {
			t.Fatalf("expected holder state unchanged after failed clear, got holder=%q lastSessionEnd=%v", holder, lastSessionEnd)
		}

		server.evictIdleStreams(ctx)
		if count := server.StreamCount(); count != 0 {
			t.Fatalf("expected stream evicted after retry, got count %d", count)
		}
		assertHolderClearedOnDisk(t, server, streamID)
		client2State, _, _, epoch2, err := server.attachSession(ctx, streamID, 0, "client-2")
		if err != nil || epoch2 != epoch1+1 {
			t.Fatalf("claim client-2 after retried eviction: err=%v, epoch=%d (want %d)", err, epoch2, epoch1+1)
		}
		server.detachSession(ctx, streamID, client2State, epoch2, "client-2", false)
	})
}

func TestWriterLock_RestartGraceFromServerStart(t *testing.T) {
	ctx := t.Context()
	dataDirectory := t.TempDir()
	store := newDiskWriterLockStore(filepath.Join(dataDirectory, "writer-locks"))
	beforeExpiryStream := uuid.New()
	afterExpiryStream := uuid.New()
	for _, streamID := range []uuid.UUID{beforeExpiryStream, afterExpiryStream} {
		if err := store.save(streamID, writerLockRecord{epoch: 10, holder: "client-1"}); err != nil {
			t.Fatalf("save holder file: %v", err)
		}
	}

	clock := newFakeClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	server := runServer(t, ctx, ServerConfig{
		Backend:         inmemorystorage.New(),
		DataDir:         dataDirectory,
		FlushInterval:   10 * time.Second,
		BatchMaxDelay:   time.Millisecond,
		WriterLockGrace: 15 * time.Second,
		Clock:           clock,
	})

	clock.Advance(5 * time.Second)
	_, _, _, _, err := server.attachSession(ctx, beforeExpiryStream, 0, "client-2")
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("expected codes.Unavailable before grace expiry, got %v", err)
	}
	if delay, resend := grpcutil.ResendDelay(err); !resend || delay != 10*time.Second {
		t.Fatalf("ResendDelay(%v) = (%v, %v), want (%v, true)", err, delay, resend, 10*time.Second)
	}

	clock.Advance(15 * time.Second)
	state, _, _, epoch, err := server.attachSession(ctx, afterExpiryStream, 0, "client-2")
	if err != nil || epoch != 11 {
		t.Fatalf("claim client-2 after server grace period: err=%v, epoch=%d (want 11)", err, epoch)
	}
	server.detachSession(ctx, afterExpiryStream, state, epoch, "client-2", false)
}

func TestDiskWriterLockStore(t *testing.T) {
	directory := filepath.Join(t.TempDir(), "writer-locks")
	store := newDiskWriterLockStore(directory)

	t.Run("missing file returns zero record", func(t *testing.T) {
		record, err := store.load(uuid.New())
		if err != nil {
			t.Fatalf("load missing file: %v", err)
		}
		if record != (writerLockRecord{}) {
			t.Fatalf("load missing file = %+v, want zero record", record)
		}
	})

	for _, testCase := range []struct {
		name   string
		record writerLockRecord
	}{
		{"holder with epoch zero", writerLockRecord{epoch: 0, holder: "client-1"}},
		{"holder with non-zero epoch", writerLockRecord{epoch: 42, holder: "client-1"}},
		{"holder with max epoch and binary bytes", writerLockRecord{epoch: math.MaxUint64, holder: "a b\nc\x00\xff"}},
		{"empty holder with non-zero epoch", writerLockRecord{epoch: 7, holder: ""}},
		{"empty holder with epoch zero", writerLockRecord{epoch: 0, holder: ""}},
	} {
		t.Run("round trip "+testCase.name, func(t *testing.T) {
			streamID := uuid.New()
			if err := store.save(streamID, testCase.record); err != nil {
				t.Fatalf("save(%+v): %v", testCase.record, err)
			}
			got, err := store.load(streamID)
			if err != nil {
				t.Fatalf("load: %v", err)
			}
			if got != testCase.record {
				t.Fatalf("load = %+v, want %+v", got, testCase.record)
			}
		})
	}

	t.Run("legacy holder-only file decodes with epoch zero", func(t *testing.T) {
		streamID := uuid.New()
		legacyContent := hex.EncodeToString([]byte("legacy-client")) + "\n"
		if err := os.WriteFile(filepath.Join(directory, streamID.String()), []byte(legacyContent), 0644); err != nil {
			t.Fatalf("WriteFile: %v", err)
		}
		got, err := store.load(streamID)
		if err != nil {
			t.Fatalf("load legacy file: %v", err)
		}
		want := writerLockRecord{epoch: 0, holder: "legacy-client"}
		if got != want {
			t.Fatalf("load legacy file = %+v, want %+v", got, want)
		}
	})

	for _, testCase := range []struct {
		name    string
		content string
	}{
		{"empty", ""},
		{"blank line", "\n"},
		{"legacy missing newline", "636c69656e74"},
		{"legacy invalid hex", "not-valid-hex\n"},
		{"missing newline", "5 636c69656e74"},
		{"truncated after space", "5 "},
		{"empty epoch", " 636c\n"},
		{"negative epoch", "-1 636c\n"},
		{"non-numeric epoch", "abc 636c\n"},
		{"overflow epoch", "18446744073709551616 \n"},
		{"invalid holder hex", "5 not-hex\n"},
		{"odd holder hex", "5 636\n"},
		{"extra field", "5 636c extra\n"},
		{"extra line", "5 636c\n6 636c\n"},
	} {
		t.Run("corrupt "+testCase.name, func(t *testing.T) {
			streamID := uuid.New()
			if err := os.WriteFile(filepath.Join(directory, streamID.String()), []byte(testCase.content), 0644); err != nil {
				t.Fatalf("WriteFile: %v", err)
			}
			if _, err := store.load(streamID); err == nil {
				t.Fatalf("load(%q) succeeded, want error", testCase.content)
			}
		})
	}
}

func TestWriterLock_EpochSurvivesReleaseExpiryEvictionAndRestart(t *testing.T) {
	ctx := t.Context()
	dataDirectory := t.TempDir()
	locksDirectory := filepath.Join(dataDirectory, "writer-locks")
	store := newDiskWriterLockStore(locksDirectory)
	streamID := uuid.New()

	if err := store.save(streamID, writerLockRecord{epoch: 7, holder: ""}); err != nil {
		t.Fatalf("seed writer-lock file: %v", err)
	}

	clock := newFakeClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	backend := inmemorystorage.New()
	server1, stopServer1 := startServer(t, ctx, ServerConfig{
		Backend:         backend,
		DataDir:         dataDirectory,
		FlushInterval:   10 * time.Second,
		BatchMaxDelay:   time.Millisecond,
		WriterLockGrace: 15 * time.Second,
		Clock:           clock,
	})

	// Claim advances the recorded epoch from 7 to 8 and persists it on disk.
	state, _, _, epoch8, err := server1.attachSession(ctx, streamID, 0, "client-1")
	if err != nil || epoch8 != 8 {
		t.Fatalf("claim client-1: err=%v, epoch=%d (want 8)", err, epoch8)
	}
	got, err := store.load(streamID)
	if err != nil || got != (writerLockRecord{epoch: 8, holder: "client-1"}) {
		t.Fatalf("after claim: got (%+v, %v), want ({epoch:8 holder:client-1}, nil)", got, err)
	}

	// Clean release + idle eviction clears holder while keeping epoch 8 on disk.
	server1.detachSession(ctx, streamID, state, epoch8, "client-1", true)
	server1.evictIdleStreams(ctx)
	if count := server1.StreamCount(); count != 0 {
		t.Fatalf("expected stream evicted after clean release, got count %d", count)
	}
	got, err = store.load(streamID)
	if err != nil || got != (writerLockRecord{epoch: 8, holder: ""}) {
		t.Fatalf("after clean release and eviction: got (%+v, %v), want ({epoch:8 holder:}, nil)", got, err)
	}

	// Another client claims (advancing epoch to 9), disconnects uncleanly, and expires on idle eviction.
	state, _, _, epoch9, err := server1.attachSession(ctx, streamID, 0, "client-2")
	if err != nil || epoch9 != 9 {
		t.Fatalf("claim client-2: err=%v, epoch=%d (want 9)", err, epoch9)
	}
	server1.detachSession(ctx, streamID, state, epoch9, "client-2", false)
	clock.Advance(20 * time.Second)
	server1.evictIdleStreams(ctx)
	if count := server1.StreamCount(); count != 0 {
		t.Fatalf("expected stream evicted after grace expiry, got count %d", count)
	}
	got, err = store.load(streamID)
	if err != nil || got != (writerLockRecord{epoch: 9, holder: ""}) {
		t.Fatalf("after grace expiry and eviction: got (%+v, %v), want ({epoch:9 holder:}, nil)", got, err)
	}

	if err := stopServer1(); err != nil {
		t.Fatalf("stopServer1: %v", err)
	}

	// Restart server on the same DataDir: epoch 9 survives restart, stale epoch 8 is refused as not the leader,
	// confirmation with epoch 9 succeeds without advancing, and a fresh claim advances to 10.
	server2 := runServer(t, ctx, ServerConfig{
		Backend:         backend,
		DataDir:         dataDirectory,
		FlushInterval:   10 * time.Second,
		BatchMaxDelay:   time.Millisecond,
		WriterLockGrace: 15 * time.Second,
		Clock:           clock,
	})
	_, _, _, _, staleErr := server2.attachSession(ctx, streamID, 8, "client-1")
	assertNotLeaderError(t, staleErr, streamID, 8, 9)

	state, _, _, confirmed9, err := server2.attachSession(ctx, streamID, 9, "client-2")
	if err != nil || confirmed9 != 9 {
		t.Fatalf("confirm epoch 9 after restart: err=%v, epoch=%d (want 9)", err, confirmed9)
	}
	server2.detachSession(ctx, streamID, state, confirmed9, "client-2", true)

	state, _, _, epoch10, err := server2.attachSession(ctx, streamID, 0, "client-1")
	if err != nil || epoch10 != 10 {
		t.Fatalf("claim client-1 after restart: err=%v, epoch=%d (want 10)", err, epoch10)
	}
	server2.detachSession(ctx, streamID, state, epoch10, "client-1", false)
	got, err = store.load(streamID)
	if err != nil || got != (writerLockRecord{epoch: 10, holder: "client-1"}) {
		t.Fatalf("after restart claim: got (%+v, %v), want ({epoch:10 holder:client-1}, nil)", got, err)
	}
}
