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

package grpcrunnable

import (
	"context"
	"net"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	testpb "google.golang.org/grpc/interop/grpc_testing"
)

type blockingTestService struct {
	testpb.UnimplementedTestServiceServer
	entered chan struct{}
}

func (s *blockingTestService) EmptyCall(ctx context.Context, _ *testpb.Empty) (*testpb.Empty, error) {
	close(s.entered)
	<-ctx.Done()
	return nil, ctx.Err()
}

func TestServerForceStopsAfterTimeout(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen: %v", err)
	}
	handlerEntered := make(chan struct{})
	server := grpc.NewServer(grpc.WaitForHandlers(true))
	testpb.RegisterTestServiceServer(server, &blockingTestService{entered: handlerEntered})

	runCtx, cancel := context.WithCancel(t.Context())
	defer cancel()
	runErr := make(chan error, 1)
	go func() {
		runErr <- New(server, listener, 50*time.Millisecond).Run(runCtx)
	}()

	connection, err := grpc.NewClient(listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}
	t.Cleanup(func() {
		if closeErr := connection.Close(); closeErr != nil {
			t.Errorf("close connection: %v", closeErr)
		}
	})

	callDone := make(chan error, 1)
	go func() {
		_, callErr := testpb.NewTestServiceClient(connection).EmptyCall(t.Context(), &testpb.Empty{})
		callDone <- callErr
	}()
	select {
	case <-handlerEntered:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for RPC handler to start")
	}

	cancel()
	if err := <-runErr; err != nil {
		t.Fatalf("Run() = %v, want nil", err)
	}
	if err := <-callDone; err == nil {
		t.Fatal("expected blocked RPC to fail after forced Stop")
	}
}
