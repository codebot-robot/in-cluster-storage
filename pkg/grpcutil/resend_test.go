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

package grpcutil

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	testpb "google.golang.org/grpc/interop/grpc_testing"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

func TestResendDelay(t *testing.T) {
	resendErr := ResendStatus("writer lock reserved", 75*time.Millisecond)
	for _, testCase := range []struct {
		name      string
		err       error
		wantDelay time.Duration
		wantOK    bool
	}{
		{"resend status", resendErr, 75 * time.Millisecond, true},
		{"wrapped resend status", fmt.Errorf("controller call: %w", resendErr), 75 * time.Millisecond, true},
		{"plain unavailable", status.Error(codes.Unavailable, "transport down"), 0, false},
		{"deadline exceeded", status.Error(codes.DeadlineExceeded, "timed out"), 0, false},
		{"non-status error", errors.New("boom"), 0, false},
		{"nil error", nil, 0, false},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			delay, ok := ResendDelay(testCase.err)
			if ok != testCase.wantOK || delay != testCase.wantDelay {
				t.Fatalf("ResendDelay(%v) = (%v, %v), want (%v, %v)", testCase.err, delay, ok, testCase.wantDelay, testCase.wantOK)
			}
		})
	}
}

func TestNextRetryDelay(t *testing.T) {
	plain := status.Error(codes.Unavailable, "connection reset")
	backoff := minimumRetryDelay
	for _, want := range []time.Duration{20 * time.Millisecond, 40 * time.Millisecond, 80 * time.Millisecond, 160 * time.Millisecond, 320 * time.Millisecond, 640 * time.Millisecond, 1 * time.Second, 1 * time.Second} {
		var delay time.Duration
		delay, backoff = nextRetryDelay(plain, backoff)
		if delay != want {
			t.Fatalf("plain backoff delay = %v, want %v", delay, want)
		}
	}

	for _, testCase := range []struct{ hint, want time.Duration }{
		{-10 * time.Millisecond, minimumRetryDelay},
		{5 * time.Millisecond, minimumRetryDelay},
		{60 * time.Millisecond, 60 * time.Millisecond},
		{5 * time.Second, maximumRetryDelay},
	} {
		delay, nextBackoff := nextRetryDelay(ResendStatus("busy", testCase.hint), 40*time.Millisecond)
		if delay != testCase.want || nextBackoff != 40*time.Millisecond {
			t.Fatalf("nextRetryDelay(hint=%v) = (%v, %v), want (%v, 40ms)", testCase.hint, delay, nextBackoff, testCase.want)
		}
	}
}

func TestRetry_FakeCall(t *testing.T) {
	t.Run("unavailable once then success", func(t *testing.T) {
		attempts := 0
		got, err := Retry(t.Context(), func(context.Context) (string, error) {
			attempts++
			if attempts == 1 {
				return "", status.Error(codes.Unavailable, "connection refused")
			}
			return "ok", nil
		})
		if err != nil || got != "ok" || attempts != 2 {
			t.Fatalf("got (%q, %v) after %d attempts, want (%q, nil) after 2", got, err, attempts, "ok")
		}
	})

	t.Run("honours RetryInfo delay and clamps minimum", func(t *testing.T) {
		attempts := 0
		start := time.Now()
		_, err := Retry(t.Context(), func(context.Context) (int, error) {
			attempts++
			if attempts == 1 {
				return 0, ResendStatus("pause", 50*time.Millisecond)
			}
			if attempts == 2 {
				return 0, ResendStatus("too short", 5*time.Millisecond)
			}
			return 1, nil
		})
		elapsed := time.Since(start)
		if err != nil || attempts != 3 || elapsed < 50*time.Millisecond+minimumRetryDelay {
			t.Fatalf("err=%v attempts=%d elapsed=%v, want nil, 3, >=70ms", err, attempts, elapsed)
		}
	})

	t.Run("backs off without RetryInfo", func(t *testing.T) {
		attempts := 0
		start := time.Now()
		_, err := Retry(t.Context(), func(context.Context) (int, error) {
			attempts++
			if attempts <= 3 {
				return 0, status.Error(codes.Unavailable, "restarting")
			}
			return 1, nil
		})
		elapsed := time.Since(start)
		if err != nil || attempts != 4 || elapsed < 140*time.Millisecond {
			t.Fatalf("err=%v attempts=%d elapsed=%v, want nil, 4, >=140ms", err, attempts, elapsed)
		}
	})

	t.Run("stops when context ends", func(t *testing.T) {
		unavailable := status.Error(codes.Unavailable, "still down")
		ctx, cancel := context.WithTimeout(t.Context(), 120*time.Millisecond)
		defer cancel()
		start := time.Now()
		_, err := Retry(ctx, func(context.Context) (int, error) {
			return 0, unavailable
		})
		elapsed := time.Since(start)
		if err != unavailable {
			t.Fatalf("got err %v, want %v", err, unavailable)
		}
		if elapsed < 110*time.Millisecond || elapsed > 300*time.Millisecond {
			t.Fatalf("elapsed %v, want near 120ms deadline", elapsed)
		}
	})

	t.Run("does not wait past context during long RetryInfo delay", func(t *testing.T) {
		resendErr := ResendStatus("busy", 1*time.Second)
		ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
		defer cancel()
		attempts := 0
		start := time.Now()
		_, err := Retry(ctx, func(context.Context) (int, error) {
			attempts++
			return 0, resendErr
		})
		elapsed := time.Since(start)
		if err != resendErr || attempts != 1 {
			t.Fatalf("got (err=%v, attempts=%d), want (%v, 1)", err, attempts, resendErr)
		}
		if elapsed < 90*time.Millisecond || elapsed > 200*time.Millisecond {
			t.Fatalf("elapsed %v, want near 100ms deadline (well below 1s RetryInfo delay)", elapsed)
		}
	})

	t.Run("non-retryable errors and success return once", func(t *testing.T) {
		for _, wantErr := range []error{
			nil,
			status.Error(codes.NotFound, "missing"),
			status.Error(codes.Internal, "bug"),
			status.Error(codes.DeadlineExceeded, "timed out"),
			errors.New("plain error"),
		} {
			attempts := 0
			_, err := Retry(t.Context(), func(context.Context) (int, error) {
				attempts++
				return 1, wantErr
			})
			if err != wantErr || attempts != 1 {
				t.Fatalf("wantErr=%v: got (%v, attempts=%d), want (%v, 1)", wantErr, err, attempts, wantErr)
			}
		}
	})
}

type retryTestServer struct {
	testpb.UnimplementedTestServiceServer
	attempts atomic.Int32
}

func (s *retryTestServer) EmptyCall(ctx context.Context, _ *testpb.Empty) (*testpb.Empty, error) {
	switch s.attempts.Add(1) {
	case 1:
		return nil, ResendStatus("writer lock reserved", minimumRetryDelay)
	case 2:
		return nil, status.Error(codes.Unavailable, "transient transport error")
	default:
		return &testpb.Empty{}, nil
	}
}

func TestRetry_InProcessGRPC(t *testing.T) {
	listener := bufconn.Listen(1024 * 1024)
	t.Cleanup(func() {
		if err := listener.Close(); err != nil {
			t.Errorf("close listener: %v", err)
		}
	})

	server := grpc.NewServer()
	handler := &retryTestServer{}
	testpb.RegisterTestServiceServer(server, handler)
	serveDone := make(chan error, 1)
	go func() {
		serveDone <- server.Serve(listener)
	}()
	t.Cleanup(func() {
		server.Stop()
		if err := <-serveDone; err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			t.Errorf("server.Serve: %v", err)
		}
	})

	connection, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return listener.Dial() }),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}
	t.Cleanup(func() {
		if closeErr := connection.Close(); closeErr != nil {
			t.Errorf("close connection: %v", closeErr)
		}
	})

	client := testpb.NewTestServiceClient(connection)
	response, err := Retry(t.Context(), func(ctx context.Context) (*testpb.Empty, error) {
		return client.EmptyCall(ctx, &testpb.Empty{})
	})
	if err != nil || response == nil {
		t.Fatalf("Retry(EmptyCall) = (%v, %v), want non-nil response and nil error", response, err)
	}
	if got := handler.attempts.Load(); got != 3 {
		t.Fatalf("server attempts = %d, want 3", got)
	}
}
