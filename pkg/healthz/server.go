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

// Package healthz provides a minimal HTTP server exposing /healthz and /readyz.
package healthz

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gke-labs/in-cluster-storage/pkg/scoped"
)

// Server exposes /healthz and /readyz on a dedicated HTTP listener.
// All methods are safe to call on a nil Server.
type Server struct {
	ready atomic.Bool

	// mu guards liveCheck.
	mu sync.RWMutex
	// liveCheck reports whether the process's main loops are still making progress. Guarded by mu.
	liveCheck func() error

	listener   net.Listener
	httpServer *http.Server
}

// Start binds address and begins serving /healthz and /readyz in the background.
// If address is empty, Start returns (nil, nil).
func Start(ctx context.Context, address string) (*Server, error) {
	if address == "" {
		return nil, nil
	}
	listener, err := net.Listen("tcp", address)
	if err != nil {
		return nil, fmt.Errorf("failed to listen on health address %s: %w", address, err)
	}
	server := &Server{listener: listener}
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", server.handleHealthz)
	mux.HandleFunc("/readyz", server.handleReadyz)
	server.httpServer = &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}
	go func() {
		if serveErr := server.httpServer.Serve(listener); serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
			scoped.Log(ctx).Error(serveErr, "health server stopped unexpectedly", "address", listener.Addr().String())
		}
	}()
	return server, nil
}

// Address returns the bound TCP address, or empty string if s is nil.
func (s *Server) Address() string {
	if s == nil {
		return ""
	}
	return s.listener.Addr().String()
}

// SetReady sets whether /readyz reports ready.
func (s *Server) SetReady(ready bool) {
	if s == nil {
		return
	}
	s.ready.Store(ready)
}

// SetLiveCheck sets an optional check evaluated by /healthz and /readyz.
func (s *Server) SetLiveCheck(check func() error) {
	if s == nil {
		return
	}
	s.mu.Lock()
	s.liveCheck = check
	s.mu.Unlock()
}

// Close gracefully shuts down the HTTP server.
func (s *Server) Close(ctx context.Context) error {
	if s == nil {
		return nil
	}
	shutdownCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	return s.httpServer.Shutdown(shutdownCtx)
}

func (s *Server) checkLive() error {
	s.mu.RLock()
	check := s.liveCheck
	s.mu.RUnlock()
	if check == nil {
		return nil
	}
	return check()
}

func (s *Server) handleHealthz(writer http.ResponseWriter, request *http.Request) {
	if err := s.checkLive(); err != nil {
		http.Error(writer, err.Error(), http.StatusInternalServerError)
		return
	}
	writeOK(writer, request)
}

func (s *Server) handleReadyz(writer http.ResponseWriter, request *http.Request) {
	if !s.ready.Load() {
		http.Error(writer, "not ready", http.StatusServiceUnavailable)
		return
	}
	if err := s.checkLive(); err != nil {
		http.Error(writer, err.Error(), http.StatusServiceUnavailable)
		return
	}
	writeOK(writer, request)
}

func writeOK(writer http.ResponseWriter, request *http.Request) {
	writer.WriteHeader(http.StatusOK)
	if _, err := fmt.Fprintln(writer, "ok"); err != nil {
		scoped.Log(request.Context()).V(4).Info("failed to write health response", "err", err)
	}
}
