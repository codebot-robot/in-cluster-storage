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

package fuse

import (
	"context"
	"errors"
	"net"
	"strings"
	"testing"

	pb "github.com/gke-labs/in-cluster-storage/pkg/api/objectfs/v1alpha1"
	"github.com/gke-labs/in-cluster-storage/pkg/objectfs/controller/controllertest"
	"github.com/hanwen/go-fuse/v2/fuse"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"go.opentelemetry.io/otel"
	otelcodes "go.opentelemetry.io/otel/codes"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	"go.opentelemetry.io/otel/propagation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
)

func TestFUSEFsyncGRPCTracing(t *testing.T) {
	exporter := tracetest.NewInMemoryExporter()
	tracerProvider := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exporter))
	metricReader := sdkmetric.NewManualReader()
	meterProvider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(metricReader))

	previousTracer := otel.GetTracerProvider()
	previousMeter := otel.GetMeterProvider()
	previousPropagator := otel.GetTextMapPropagator()
	otel.SetTracerProvider(tracerProvider)
	otel.SetMeterProvider(meterProvider)
	otel.SetTextMapPropagator(propagation.TraceContext{})
	t.Cleanup(func() {
		otel.SetTracerProvider(previousTracer)
		otel.SetMeterProvider(previousMeter)
		otel.SetTextMapPropagator(previousPropagator)
		if err := tracerProvider.Shutdown(context.WithoutCancel(t.Context())); err != nil {
			t.Errorf("shut down tracer provider: %v", err)
		}
		if err := meterProvider.Shutdown(context.WithoutCancel(t.Context())); err != nil {
			t.Errorf("shut down meter provider: %v", err)
		}
	})

	listener := bufconn.Listen(1024 * 1024)
	t.Cleanup(func() {
		if err := listener.Close(); err != nil {
			t.Errorf("close listener: %v", err)
		}
	})

	grpcServer := grpc.NewServer(
		grpc.StatsHandler(otelgrpc.NewServerHandler(otelgrpc.WithMeterProvider(metricnoop.NewMeterProvider()))),
	)
	wrapper := newRetryFaultControllerServer(controllertest.NewTestServer(nil))
	pb.RegisterObjectFSControllerServer(grpcServer, wrapper)

	serveDone := make(chan error, 1)
	go func() { serveDone <- grpcServer.Serve(listener) }()
	t.Cleanup(func() {
		grpcServer.Stop()
		if err := <-serveDone; err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			t.Errorf("grpcServer.Serve: %v", err)
		}
	})

	conn, err := grpc.NewClient(
		"passthrough:///bufnet",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return listener.Dial() }),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithStatsHandler(otelgrpc.NewClientHandler(otelgrpc.WithMeterProvider(metricnoop.NewMeterProvider()))),
	)
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}
	t.Cleanup(func() {
		if err := conn.Close(); err != nil {
			t.Errorf("close client conn: %v", err)
		}
	})

	const volumeID = "vol-grpc-trace-fsync"
	objectFS := NewObjectFS(pb.NewObjectFSControllerClient(conn), volumeID, pb.WriteMode_FSYNC, NewNodeCache(1024*1024))

	var createOut fuse.CreateOut
	if st := objectFS.Create(nil, &fuse.CreateIn{
		InHeader: fuse.InHeader{NodeId: fuse.FUSE_ROOT_ID},
		Mode:     0644,
	}, "trace.txt", &createOut); st != fuse.OK {
		t.Fatalf("Create failed: %v", st)
	}
	fileInode := createOut.EntryOut.NodeId
	if _, st := objectFS.Write(nil, &fuse.WriteIn{
		InHeader: fuse.InHeader{NodeId: fileInode},
	}, []byte("payload")); st != fuse.OK {
		t.Fatalf("Write failed: %v", st)
	}

	exporter.Reset()
	wrapper.setFailFirst("Fsync", 1)
	if st := objectFS.Fsync(nil, &fuse.FsyncIn{InHeader: fuse.InHeader{NodeId: fileInode}}); st != fuse.OK {
		t.Fatalf("Fsync failed: %v", st)
	}

	const fsyncMethod = "objectfs.v1alpha1.ObjectFSController/Fsync"
	var failedClient, okClient, okServer *tracetest.SpanStub
	var syncSpan *tracetest.SpanStub
	spans := exporter.GetSpans()
	for i := range spans {
		span := &spans[i]
		switch {
		case span.Name == fsyncMethod && span.SpanKind == trace.SpanKindClient && span.Status.Code == otelcodes.Error:
			failedClient = span
		case span.Name == fsyncMethod && span.SpanKind == trace.SpanKindClient && span.Status.Code == otelcodes.Unset:
			okClient = span
		case span.Name == fsyncMethod && span.SpanKind == trace.SpanKindServer && span.Status.Code == otelcodes.Unset:
			okServer = span
		case span.Name == "objectfs.volume.sync":
			syncSpan = span
		}
	}

	if failedClient == nil || !strings.Contains(failedClient.Status.Description, "transient fsync unavailable") {
		t.Fatalf("missing failed client span with error status; got %+v", failedClient)
	}
	if okClient == nil || okServer == nil || syncSpan == nil {
		t.Fatalf("missing expected spans: okClient=%v okServer=%v syncSpan=%v", okClient != nil, okServer != nil, syncSpan != nil)
	}
	if okServer.SpanContext.TraceID() != okClient.SpanContext.TraceID() || okServer.Parent.SpanID() != okClient.SpanContext.SpanID() {
		t.Fatalf("server span (%s, parent=%s) not a child of client span (%s, id=%s)",
			okServer.SpanContext.TraceID(), okServer.Parent.SpanID(),
			okClient.SpanContext.TraceID(), okClient.SpanContext.SpanID())
	}
	if syncSpan.SpanContext.TraceID() != okClient.SpanContext.TraceID() || syncSpan.Parent.SpanID() != okServer.SpanContext.SpanID() {
		t.Fatalf("objectfs.volume.sync (%s, parent=%s) not a child of server span (%s, id=%s)",
			syncSpan.SpanContext.TraceID(), syncSpan.Parent.SpanID(),
			okServer.SpanContext.TraceID(), okServer.SpanContext.SpanID())
	}

	var rm metricdata.ResourceMetrics
	if err := metricReader.Collect(t.Context(), &rm); err != nil {
		t.Fatalf("collect metrics: %v", err)
	}
	if len(rm.ScopeMetrics) != 0 {
		t.Fatalf("expected no otelgrpc metrics with no-op meter provider, got %d scope(s)", len(rm.ScopeMetrics))
	}
}
