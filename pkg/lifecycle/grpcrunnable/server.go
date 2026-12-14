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

// Package grpcrunnable adapts a *grpc.Server and net.Listener to lifecycle.Runnable.
package grpcrunnable

import (
	"context"
	"errors"
	"net"
	"time"

	"github.com/gke-labs/in-cluster-storage/pkg/lifecycle"
	"github.com/gke-labs/in-cluster-storage/pkg/scoped"
	"google.golang.org/grpc"
)

var _ lifecycle.Runnable = (*Server)(nil)

// Server adapts a *grpc.Server and its net.Listener to lifecycle.Runnable.
type Server struct {
	server              *grpc.Server
	listener            net.Listener
	gracefulStopTimeout time.Duration
}

// New wraps server and listener as a lifecycle.Runnable.
// gracefulStopTimeout bounds how long GracefulStop waits for in-flight RPCs on
// cancellation before falling back to Stop; a non-positive timeout waits for
// GracefulStop without a bound.
func New(server *grpc.Server, listener net.Listener, gracefulStopTimeout time.Duration) *Server {
	if server == nil {
		panic("grpcrunnable: New called with nil server")
	}
	if listener == nil {
		panic("grpcrunnable: New called with nil listener")
	}
	return &Server{
		server:              server,
		listener:            listener,
		gracefulStopTimeout: gracefulStopTimeout,
	}
}

// Run serves incoming gRPC connections until ctx is cancelled or Serve fails.
// On cancellation, it runs GracefulStop (falling back to Stop if
// gracefulStopTimeout is positive and expires) and waits for Serve to return.
func (s *Server) Run(ctx context.Context) error {
	serveDone := make(chan error, 1)
	go func() {
		serveDone <- s.server.Serve(s.listener)
	}()

	select {
	case err := <-serveDone:
		return err
	case <-ctx.Done():
		s.stop(ctx)
		err := <-serveDone
		if errors.Is(err, grpc.ErrServerStopped) {
			return nil
		}
		return err
	}
}

func (s *Server) stop(ctx context.Context) {
	if s.gracefulStopTimeout <= 0 {
		s.server.GracefulStop()
		return
	}
	stopped := make(chan struct{})
	go func() {
		s.server.GracefulStop()
		close(stopped)
	}()
	timer := time.NewTimer(s.gracefulStopTimeout)
	defer timer.Stop()
	select {
	case <-stopped:
	case <-timer.C:
		scoped.Log(ctx).Info("gRPC GracefulStop timed out; forcing Stop", "address", s.listener.Addr().String(), "timeout", s.gracefulStopTimeout)
		s.server.Stop()
		<-stopped
	}
}
