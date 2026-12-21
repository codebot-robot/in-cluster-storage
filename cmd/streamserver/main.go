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
	"flag"
	"fmt"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	pb "github.com/gke-labs/in-cluster-storage/pkg/api/wal/v1alpha1"
	"github.com/gke-labs/in-cluster-storage/pkg/grpcutil"
	"github.com/gke-labs/in-cluster-storage/pkg/healthz"
	"github.com/gke-labs/in-cluster-storage/pkg/lifecycle"
	"github.com/gke-labs/in-cluster-storage/pkg/lifecycle/grpcrunnable"
	"github.com/gke-labs/in-cluster-storage/pkg/objectstore"
	"github.com/gke-labs/in-cluster-storage/pkg/scoped"
	"github.com/gke-labs/in-cluster-storage/pkg/scoped/otlp"
	"github.com/gke-labs/in-cluster-storage/pkg/spiffe"
	"github.com/gke-labs/in-cluster-storage/pkg/wal/streamserver"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"
	"k8s.io/klog/v2"
)

const defaultNamespace = "kube-objectfs-system"

var (
	port                      = flag.Int("port", 50051, "gRPC server port")
	healthAddress             = flag.String("health-address", "", "HTTP address for /healthz and /readyz probes (e.g. :8081; empty disables)")
	dataDir                   = flag.String("data-dir", "/data", "Local directory for caching WAL segments")
	dataDirLockTimeout        = flag.Duration("data-dir-lock-timeout", 30*time.Second, "How long to wait for data directory lock before failing (0 fails immediately)")
	backendType               = flag.String("backend", "", "Object storage backend URL (e.g. gs://bucket/prefix, s3://bucket/prefix, memory://)")
	flushInterval             = flag.Duration("flush-interval", 60*time.Second, "Periodic flush interval to backend object storage")
	flushBytes                = flag.Int64("flush-bytes", 64*1024*1024, "Unflushed bytes threshold to trigger S3 flush")
	batchMaxDelay             = flag.Duration("batch-max-delay", 5*time.Millisecond, "Maximum delay for group commit batching")
	batchMaxSize              = flag.Int64("batch-max-size", 1024*1024, "Maximum byte size for group commit batching")
	acceptUnversionedSegments = flag.Bool("accept-unversioned-segments", false, "Accept unversioned WAL segments and streams for one-time upgrade")
	writerLockGrace           = flag.Duration("writer-lock-grace", streamserver.DefaultWriterLockGrace, "Grace period for stream writer lock reservation after holder disconnects")
	serverCertDir             = flag.String("server-cert-dir", "/etc/objectfs/certs/server", "Directory containing tls.key, tls.crt, and trust/*.crt for mTLS")
	insecureMode              = flag.Bool("insecure", false, "Disable TLS and client certificate authentication (dev only)")
	namespaceFlag             = flag.String("namespace", "", "Kubernetes namespace for caller authorization (default from POD_NAMESPACE)")
	trustDomain               = flag.String("trust-domain", spiffe.DefaultTrustDomain, "SPIFFE trust domain for caller authorization")
)

const spanStartup = "wal.streamserver.startup"

type serverAuthConfig struct {
	serverCertDir string
	insecure      bool
	namespace     string
	trustDomain   string
}

func resolveNamespace(flagValue string) string {
	if flagValue != "" {
		return flagValue
	}
	if envValue := os.Getenv("POD_NAMESPACE"); envValue != "" {
		return envValue
	}
	return defaultNamespace
}

func newAuthorizer(expectedTrustDomain, expectedNamespace string) spiffe.Authorizer {
	return func(ctx context.Context, identity spiffe.ID, fullMethod string) (context.Context, error) {
		if identity.TrustDomain == expectedTrustDomain &&
			identity.Namespace == expectedNamespace &&
			(identity.ServiceAccount == "objectfs-controller" || identity.ServiceAccount == "objectfs-admin") {
			return ctx, nil
		}
		scoped.Log(ctx).Info("authorization denied",
			"spiffeID", identity.String(),
			"method", fullMethod,
		)
		return nil, status.Errorf(codes.PermissionDenied, "caller %s is not authorized to call %s", identity.String(), fullMethod)
	}
}

func buildGRPCServerOptions(ctx context.Context, config serverAuthConfig) ([]grpc.ServerOption, credentials.TransportCredentials, error) {
	serverOptions := grpcutil.ServerKeepaliveOptions()
	if config.insecure {
		scoped.Log(ctx).Info("Serving plaintext gRPC without TLS or authentication (--insecure is set)")
		return serverOptions, nil, nil
	}

	if err := spiffe.ValidateTrustDomain(config.trustDomain); err != nil {
		return nil, nil, fmt.Errorf("invalid configuration: --trust-domain: %w", err)
	}
	if !grpcutil.DirExists(config.serverCertDir) {
		return nil, nil, fmt.Errorf("server certificate directory %s does not exist; pass --insecure for plaintext local dev", config.serverCertDir)
	}

	tlsCredentials, err := grpcutil.NewServerTLSFromDir(ctx, config.serverCertDir)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to load server TLS credentials from %s: %w", config.serverCertDir, err)
	}
	scoped.Log(ctx).Info("startup step complete", "step", "grpcutil.tls.load", "elapsed", time.Since(scoped.ProcessStartTime()))

	resolvedNamespace := resolveNamespace(config.namespace)
	authInterceptor := spiffe.NewServerAuthInterceptor(false, newAuthorizer(config.trustDomain, resolvedNamespace))
	serverOptions = append(serverOptions,
		grpc.Creds(tlsCredentials),
		grpc.UnaryInterceptor(authInterceptor.UnaryServerInterceptor()),
		grpc.StreamInterceptor(authInterceptor.StreamServerInterceptor()),
	)
	return serverOptions, tlsCredentials, nil
}

func main() {
	ctx := scoped.WithLog(context.Background(), klog.Background())
	scoped.Log(ctx).Info("process starting", "binary", "streamserver", "startTime", scoped.ProcessStartTime().UTC().Format(time.RFC3339Nano))

	klog.InitFlags(nil)
	flag.Parse()

	if *backendType == "" {
		klog.Fatalf("missing required flag: --backend (e.g. gs://bucket/prefix, s3://bucket/prefix, memory://)")
	}
	if !*insecureMode {
		if err := spiffe.ValidateTrustDomain(*trustDomain); err != nil {
			klog.Fatalf("invalid configuration: --trust-domain: %v", err)
		}
	}

	if err := run(ctx); err != nil {
		klog.Fatalf("%v", err)
	}
}

func startup(ctx context.Context) (_ net.Listener, _ *grpc.Server, _ *streamserver.Server, _ credentials.TransportCredentials, err error) {
	startupCtx, span := scoped.StartStartupSpan(ctx, spanStartup)
	defer scoped.EndSpan(span, &err)

	serverOptions, tlsCredentials, err := buildGRPCServerOptions(startupCtx, serverAuthConfig{
		serverCertDir: *serverCertDir,
		insecure:      *insecureMode,
		namespace:     *namespaceFlag,
		trustDomain:   *trustDomain,
	})
	if err != nil {
		return nil, nil, nil, nil, err
	}
	defer func() {
		if err != nil && tlsCredentials != nil {
			if closeErr := grpcutil.CloseReloader(tlsCredentials); closeErr != nil {
				scoped.Log(startupCtx).Error(closeErr, "failed to close TLS cert reloader")
			}
		}
	}()

	backend, err := objectstore.Open(startupCtx, *backendType)
	if err != nil {
		return nil, nil, nil, nil, fmt.Errorf("failed to initialize backend %q: %w", *backendType, err)
	}
	scoped.Log(startupCtx).Info("startup step complete", "step", "objectstore.open", "elapsed", time.Since(scoped.ProcessStartTime()))

	cfg := streamserver.ServerConfig{
		Backend:            backend,
		DataDir:            *dataDir,
		DataDirLockTimeout: *dataDirLockTimeout,
		FlushInterval:      *flushInterval,
		FlushBytes:         *flushBytes,
		BatchMaxDelay:      *batchMaxDelay,
		BatchMaxSize:       *batchMaxSize,
		AcceptUnversioned:  *acceptUnversionedSegments,
		WriterLockGrace:    *writerLockGrace,
	}

	srv, err := streamserver.NewServerWithRetry(startupCtx, cfg)
	if err != nil {
		return nil, nil, nil, nil, fmt.Errorf("failed to initialize streamserver: %w", err)
	}
	scoped.Log(startupCtx).Info("startup step complete", "step", "wal.recover", "elapsed", time.Since(scoped.ProcessStartTime()))

	listener, err := net.Listen("tcp", fmt.Sprintf(":%d", *port))
	if err != nil {
		return nil, nil, nil, nil, fmt.Errorf("failed to listen on port %d: %w", *port, err)
	}

	grpcServer := grpc.NewServer(serverOptions...)
	pb.RegisterStreamServerServer(grpcServer, srv)

	return listener, grpcServer, srv, tlsCredentials, nil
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

	shutdownTelemetry, err := otlp.Setup(ctx, "streamserver")
	if err != nil {
		return fmt.Errorf("failed to initialize telemetry: %w", err)
	}
	defer func() {
		if shutdownErr := shutdownTelemetry(context.Background()); shutdownErr != nil {
			scoped.Log(ctx).Error(shutdownErr, "failed to shut down telemetry")
		}
	}()

	listener, grpcServer, srv, tlsCredentials, err := startup(ctx)
	if err != nil {
		return err
	}
	if tlsCredentials != nil {
		defer func() {
			if closeErr := grpcutil.CloseReloader(tlsCredentials); closeErr != nil {
				scoped.Log(ctx).Error(closeErr, "failed to close TLS cert reloader")
			}
		}()
	}

	signalCtx, stopSignals := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stopSignals()

	var group lifecycle.Group
	group.Add("streamserver", srv)
	// Zero timeout means GracefulStop waits without a bound.
	group.Add("grpc", grpcrunnable.New(grpcServer, listener, 0))
	group.Add("readiness", lifecycle.RunnableFunc(func(runCtx context.Context) error {
		healthServer.SetReady(true)
		<-runCtx.Done()
		if signalCtx.Err() != nil {
			scoped.Log(runCtx).Info("Shutting down streamserver...")
		}
		healthServer.SetReady(false)
		return nil
	}))

	scoped.Log(ctx).Info("StreamServer listening", "port", *port, "lastPosition", srv.LastPosition(), "backend", *backendType, "dataDir", *dataDir, "elapsed", time.Since(scoped.ProcessStartTime()))
	return group.Run(signalCtx)
}
