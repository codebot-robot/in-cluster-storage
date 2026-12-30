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

// Command fakegcs serves an in-memory fake Google Cloud Storage HTTP API for tests.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"
	"unicode"

	"github.com/gke-labs/in-cluster-storage/pkg/objectstore/fakegcs"
	"github.com/gke-labs/in-cluster-storage/pkg/scoped"
)

func run(ctx context.Context, arguments []string, onListen func(string)) error {
	flagSet := flag.NewFlagSet("fakegcs", flag.ContinueOnError)
	listen := flagSet.String("listen", ":4443", "Listen address")
	bucketsFlag := flagSet.String("buckets", "", "Comma-separated buckets to pre-create")
	latency := flagSet.Duration("latency", 0, "Base simulated request latency")
	latencyJitter := flagSet.Duration("latency-jitter", 0, "Maximum random jitter added to --latency")
	maxPageSize := flagSet.Int("max-page-size", 1000, "Maximum objects per list page")
	if err := flagSet.Parse(arguments); err != nil {
		return err
	}
	if *latency < 0 || *latencyJitter < 0 || *maxPageSize <= 0 {
		return fmt.Errorf("invalid flags: latency=%v latency-jitter=%v max-page-size=%d", *latency, *latencyJitter, *maxPageSize)
	}
	buckets := strings.FieldsFunc(*bucketsFlag, func(r rune) bool { return r == ',' || unicode.IsSpace(r) })
	gcsHandler := fakegcs.New(fakegcs.WithBuckets(buckets...), fakegcs.WithMaxPageSize(*maxPageSize), fakegcs.WithLatency(*latency, *latencyJitter))
	listener, err := net.Listen("tcp", *listen)
	if err != nil {
		return fmt.Errorf("listen on %s: %w", *listen, err)
	}
	if onListen != nil {
		onListen("http://" + listener.Addr().String())
	}
	scoped.Log(ctx).Info("fakegcs listening", "address", listener.Addr().String(), "buckets", buckets, "maxPageSize", *maxPageSize, "latency", *latency, "latencyJitter", *latencyJitter)
	handler := http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.URL.Path == "/healthz" && (request.Method == http.MethodGet || request.Method == http.MethodHead) {
			writer.WriteHeader(http.StatusOK)
			return
		}
		gcsHandler.ServeHTTP(writer, request)
	})
	httpServer := &http.Server{Handler: handler, ReadHeaderTimeout: 30 * time.Second}
	serveErrors := make(chan error, 1)
	go func() { serveErrors <- httpServer.Serve(listener) }()
	select {
	case err := <-serveErrors:
		return err
	case <-ctx.Done():
	}
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	shutdownErr := httpServer.Shutdown(shutdownCtx)
	if serveErr := <-serveErrors; shutdownErr == nil && serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
		return serveErr
	}
	return shutdownErr
}

func main() {
	ctx, stopSignals := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stopSignals()
	if err := run(ctx, os.Args[1:], func(endpoint string) {
		if _, err := fmt.Fprintln(os.Stdout, "fakegcs listening on", endpoint); err != nil {
			scoped.Log(ctx).Error(err, "failed to write listen endpoint")
		}
	}); err != nil && !errors.Is(err, flag.ErrHelp) {
		scoped.Log(ctx).Error(err, "fakegcs failed")
		os.Exit(1)
	}
}
