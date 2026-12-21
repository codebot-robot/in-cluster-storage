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
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	testpb "google.golang.org/grpc/interop/grpc_testing"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

func TestConnectParams(t *testing.T) {
	params := ConnectParams()

	if params.Backoff.BaseDelay != 200*time.Millisecond {
		t.Errorf("expected BaseDelay 200ms, got %v", params.Backoff.BaseDelay)
	}
	if params.Backoff.Multiplier != 1.6 {
		t.Errorf("expected Multiplier 1.6, got %v", params.Backoff.Multiplier)
	}
	if params.Backoff.Jitter != 0.2 {
		t.Errorf("expected Jitter 0.2, got %v", params.Backoff.Jitter)
	}
	if params.Backoff.MaxDelay != 2*time.Second {
		t.Errorf("expected MaxDelay 2s, got %v", params.Backoff.MaxDelay)
	}
	if params.MinConnectTimeout != 1*time.Second {
		t.Errorf("expected MinConnectTimeout 1s, got %v", params.MinConnectTimeout)
	}
}

func TestDialOptions(t *testing.T) {
	parameters := KeepaliveClientParameters()
	if parameters.Time != 15*time.Second || parameters.Timeout != 5*time.Second || !parameters.PermitWithoutStream {
		t.Fatalf("KeepaliveClientParameters() = %+v, want {Time:15s Timeout:5s PermitWithoutStream:true}", parameters)
	}
	if got := len(DialOptions()); got != 2 {
		t.Fatalf("expected 2 dial options, got %d", got)
	}
	optionsWithExtra := DialOptions(grpc.WithTransportCredentials(insecure.NewCredentials()))
	if len(optionsWithExtra) != 3 {
		t.Fatalf("expected 3 dial options, got %d", len(optionsWithExtra))
	}
	if got := len(ServerKeepaliveOptions()); got != 2 {
		t.Fatalf("expected 2 server keepalive options, got %d", got)
	}

	connection, err := grpc.NewClient("passthrough:///test", optionsWithExtra...)
	if err != nil {
		t.Fatalf("grpc.NewClient failed with DialOptions: %v", err)
	}
	if err := connection.Close(); err != nil {
		t.Fatalf("failed to close connection: %v", err)
	}
}

type keepaliveTestServer struct {
	testpb.UnimplementedTestServiceServer
}

func (*keepaliveTestServer) EmptyCall(context.Context, *testpb.Empty) (*testpb.Empty, error) {
	return &testpb.Empty{}, nil
}

type blackholeConnection struct {
	net.Conn
	blackholed *atomic.Bool
	closed     chan struct{}
	closeOnce  sync.Once
}

func (c *blackholeConnection) Read(buffer []byte) (int, error) {
	count, err := c.Conn.Read(buffer)
	if c.blackholed.Load() {
		<-c.closed
		return 0, net.ErrClosed
	}
	return count, err
}

func (c *blackholeConnection) Write(buffer []byte) (int, error) {
	if c.blackholed.Load() {
		return len(buffer), nil
	}
	return c.Conn.Write(buffer)
}

func (c *blackholeConnection) Close() error {
	c.closeOnce.Do(func() { close(c.closed) })
	return c.Conn.Close()
}

func dialKeepaliveTestServer(t *testing.T, blackholed *atomic.Bool) (testpb.TestServiceClient, *atomic.Int32) {
	t.Helper()
	listener := bufconn.Listen(1024 * 1024)
	server := grpc.NewServer(ServerKeepaliveOptions()...)
	testpb.RegisterTestServiceServer(server, &keepaliveTestServer{})
	serveDone := make(chan error, 1)
	go func() { serveDone <- server.Serve(listener) }()
	t.Cleanup(func() {
		server.Stop()
		if err := <-serveDone; err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			t.Errorf("server.Serve: %v", err)
		}
		if err := listener.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
			t.Errorf("close listener: %v", err)
		}
	})

	var dials atomic.Int32
	connection, err := grpc.NewClient("passthrough:///bufnet",
		DialOptions(
			grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) {
				dials.Add(1)
				rawConnection, dialErr := listener.Dial()
				if dialErr != nil || blackholed == nil {
					return rawConnection, dialErr
				}
				return &blackholeConnection{Conn: rawConnection, blackholed: blackholed, closed: make(chan struct{})}, nil
			}),
			grpc.WithTransportCredentials(insecure.NewCredentials()),
		)...,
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
	if _, err := client.EmptyCall(t.Context(), &testpb.Empty{}); err != nil {
		t.Fatalf("initial EmptyCall failed: %v", err)
	}
	return client, &dials
}

func TestKeepalive(t *testing.T) {
	t.Run("healthy_across_keepalive_intervals", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			client, dials := dialKeepaliveTestServer(t, nil)
			// Advance past three 15s client keepalive intervals; without ServerKeepaliveOptions
			// the server's default EnforcementPolicy sends ENHANCE_YOUR_CALM GOAWAY by strike 3.
			time.Sleep(47 * time.Second)
			if _, err := client.EmptyCall(t.Context(), &testpb.Empty{}); err != nil {
				t.Fatalf("post-keepalive EmptyCall failed: %v", err)
			}
			if got := dials.Load(); got != 1 {
				t.Fatalf("connection redialed across keepalive intervals: dials = %d, want 1", got)
			}
		})
	})

	t.Run("blackholed_connection", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var blackholed atomic.Bool
			client, _ := dialKeepaliveTestServer(t, &blackholed)
			blackholed.Store(true)
			callCtx, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()
			start := time.Now()
			_, err := client.EmptyCall(callCtx, &testpb.Empty{})
			if status.Code(err) != codes.Unavailable {
				t.Fatalf("blackholed EmptyCall error = %v (code %v), want Unavailable", err, status.Code(err))
			}
			if elapsed := time.Since(start); elapsed >= 30*time.Second {
				t.Fatalf("blackholed EmptyCall took %v, want keepalive detection under 30s", elapsed)
			}
		})
	})
}
