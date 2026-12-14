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

package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	pb "github.com/gke-labs/in-cluster-storage/pkg/api/wal/v1alpha1"
	"github.com/gke-labs/in-cluster-storage/pkg/healthz"
	"github.com/gke-labs/in-cluster-storage/pkg/lifecycle"
	"github.com/gke-labs/in-cluster-storage/pkg/objectstore"
	"github.com/gke-labs/in-cluster-storage/pkg/scoped"
	"github.com/gke-labs/in-cluster-storage/pkg/scoped/otlp"
	"github.com/gke-labs/in-cluster-storage/pkg/wal/buffer"
	"google.golang.org/grpc"
	"k8s.io/klog/v2"
)

var (
	port                      = flag.Int("port", 50051, "gRPC server port")
	healthAddress             = flag.String("health-address", "", "HTTP address for /healthz and /readyz probes (e.g. :8081; empty disables)")
	dataDir                   = flag.String("data-dir", "/data", "Local directory for caching WAL segments")
	dataDirLockTimeout        = flag.Duration("data-dir-lock-timeout", 30*time.Second, "How long to wait for data directory lock before failing (0 fails immediately)")
	backendType               = flag.String("backend", "", "Object storage backend URL (e.g. gs://bucket/prefix, s3://bucket/prefix, memory://)")
	flushInterval             = flag.Duration("flush-interval", 60*time.Second, "Periodic flush interval to backend object storage")
	flushBytes                = flag.Int64("flush-bytes", 64*1024*1024, "Unflushed bytes threshold to trigger S3 flush")
	tailCacheBytes            = flag.Int64("tail-cache-bytes", 64*1024*1024, "Retained bytes in local cache for tailing")
	batchMaxDelay             = flag.Duration("batch-max-delay", 5*time.Millisecond, "Maximum delay for group commit batching")
	batchMaxSize              = flag.Int64("batch-max-size", 1024*1024, "Maximum byte size for group commit batching")
	acceptUnversionedSegments = flag.Bool("accept-unversioned-segments", false, "Accept unversioned WAL segments and streams for one-time upgrade")
	writerLockGrace           = flag.Duration("writer-lock-grace", buffer.DefaultWriterLockGrace, "Grace period for stream writer lock reservation after holder disconnects")
)

const spanStartup = "wal.buffer.startup"

func main() {
	ctx := scoped.WithLog(context.Background(), klog.Background())
	scoped.Log(ctx).Info("process starting", "binary", "wal-buffer", "startTime", scoped.ProcessStartTime().UTC().Format(time.RFC3339Nano))

	klog.InitFlags(nil)
	flag.Parse()

	if *backendType == "" {
		klog.Fatalf("missing required flag: --backend (e.g. gs://bucket/prefix, s3://bucket/prefix, memory://)")
	}

	if err := run(ctx); err != nil {
		klog.Fatalf("%v", err)
	}
}

func startup(ctx context.Context) (listener net.Listener, grpcServer *grpc.Server, srv *buffer.Server, err error) {
	startupCtx, span := scoped.StartStartupSpan(ctx, spanStartup)
	defer scoped.EndSpan(span, &err)

	backend, err := objectstore.Open(startupCtx, *backendType)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("failed to initialize backend %q: %w", *backendType, err)
	}
	scoped.Log(startupCtx).Info("startup step complete", "step", "objectstore.open", "elapsed", time.Since(scoped.ProcessStartTime()))

	cfg := buffer.ServerConfig{
		Backend:            backend,
		DataDir:            *dataDir,
		DataDirLockTimeout: *dataDirLockTimeout,
		FlushInterval:      *flushInterval,
		FlushBytes:         *flushBytes,
		TailCacheBytes:     *tailCacheBytes,
		BatchMaxDelay:      *batchMaxDelay,
		BatchMaxSize:       *batchMaxSize,
		AcceptUnversioned:  *acceptUnversionedSegments,
		WriterLockGrace:    *writerLockGrace,
	}

	srv, err = buffer.NewServerWithRetry(startupCtx, cfg)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("failed to initialize WAL buffer server: %w", err)
	}
	scoped.Log(startupCtx).Info("startup step complete", "step", "wal.recover", "elapsed", time.Since(scoped.ProcessStartTime()))

	listener, err = net.Listen("tcp", fmt.Sprintf(":%d", *port))
	if err != nil {
		return nil, nil, nil, fmt.Errorf("failed to listen on port %d: %w", *port, err)
	}

	grpcServer = grpc.NewServer()
	pb.RegisterWalBufferServer(grpcServer, srv)

	return listener, grpcServer, srv, nil
}

func run(ctx context.Context) error {
	healthServer, err := healthz.Start(ctx, *healthAddress)
	if err != nil {
		return fmt.Errorf("failed to start health server: %w", err)
	}
	defer func() {
		if closeErr := healthServer.Close(context.Background()); closeErr != nil {
			scoped.Log(ctx).Error(closeErr, "failed to close health server")
		}
	}()

	shutdownTelemetry, err := otlp.Setup(ctx, "wal-buffer")
	if err != nil {
		return fmt.Errorf("failed to initialize telemetry: %w", err)
	}
	defer func() {
		if shutdownErr := shutdownTelemetry(context.Background()); shutdownErr != nil {
			scoped.Log(ctx).Error(shutdownErr, "failed to shut down telemetry")
		}
	}()

	listener, grpcServer, srv, err := startup(ctx)
	if err != nil {
		return err
	}

	var group lifecycle.Group
	group.Add("buffer", srv)
	group.Add("grpc", lifecycle.RunnableFunc(func(runCtx context.Context) error {
		serveDone := make(chan error, 1)
		go func() {
			serveDone <- grpcServer.Serve(listener)
		}()
		select {
		case err := <-serveDone:
			return err
		case <-runCtx.Done():
			grpcServer.GracefulStop()
			err := <-serveDone
			if errors.Is(err, grpc.ErrServerStopped) {
				return nil
			}
			return err
		}
	}))

	signalCtx, stopSignals := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stopSignals()

	if err := group.Start(ctx); err != nil {
		return fmt.Errorf("failed to start WAL buffer: %w", err)
	}

	healthServer.SetReady(true)
	scoped.Log(ctx).Info("WAL Buffer Service listening", "port", *port, "lastPosition", srv.LastPosition(), "backend", *backendType, "dataDir", *dataDir, "elapsed", time.Since(scoped.ProcessStartTime()))

	select {
	case <-signalCtx.Done():
		scoped.Log(ctx).Info("Shutting down WAL buffer server...")
	case <-group.Done():
	}

	healthServer.SetReady(false)
	group.Stop()
	return group.Err()
}
