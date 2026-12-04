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

package buffer

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	pb "github.com/gke-labs/in-cluster-storage/pkg/api/wal/v1alpha1"
	"github.com/gke-labs/in-cluster-storage/pkg/objectfs/blob"
	"github.com/gke-labs/in-cluster-storage/pkg/objectstore"
	"github.com/gke-labs/in-cluster-storage/pkg/objectstore/inmemorystorage"
	"github.com/gke-labs/in-cluster-storage/pkg/scoped"
	"github.com/gke-labs/in-cluster-storage/pkg/wal"
	"github.com/google/uuid"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	otelcodes "go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

type putErrorBackend struct {
	objectstore.Backend
	putError atomic.Pointer[error]
}

func (b *putErrorBackend) PutObject(ctx context.Context, volumeID, key string, stream blob.ByteStream) (string, error) {
	if err := b.putError.Load(); err != nil {
		return "", *err
	}
	return b.Backend.PutObject(ctx, volumeID, key, stream)
}

func TestFlushTelemetry(t *testing.T) {
	spanExporter := tracetest.NewInMemoryExporter()
	tracerProvider := sdktrace.NewTracerProvider(sdktrace.WithSyncer(spanExporter))
	previousTracerProvider := otel.GetTracerProvider()
	otel.SetTracerProvider(tracerProvider)
	t.Cleanup(func() {
		otel.SetTracerProvider(previousTracerProvider)
		if err := tracerProvider.Shutdown(context.WithoutCancel(t.Context())); err != nil {
			t.Errorf("failed to shut down tracer provider: %v", err)
		}
	})

	backend := &putErrorBackend{Backend: inmemorystorage.New()}
	server, err := NewServer(t.Context(), ServerConfig{
		Backend:       backend,
		DataDir:       t.TempDir(),
		FlushInterval: time.Hour,
		BatchMaxDelay: time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewServer failed: %v", err)
	}
	t.Cleanup(func() {
		if err := server.Close(); err != nil {
			t.Errorf("server.Close failed: %v", err)
		}
	})

	runFlush := func(name string) (trace.TraceID, error) {
		ctx, rootSpan := scoped.StartSpan(t.Context(), name)
		_, err := server.Flush(ctx, &pb.FlushRequest{})
		rootSpan.End()
		return rootSpan.SpanContext().TraceID(), err
	}
	spansForTrace := func(traceID trace.TraceID) []tracetest.SpanStub {
		var matched []tracetest.SpanStub
		for _, span := range spanExporter.GetSpans() {
			if span.SpanContext.TraceID() == traceID && span.Name == spanFlush {
				matched = append(matched, span)
			}
		}
		return matched
	}

	emptyTraceID, err := runFlush("test.empty_flush")
	if err != nil {
		t.Fatalf("empty Flush failed: %v", err)
	}
	if spans := spansForTrace(emptyTraceID); len(spans) != 0 {
		t.Fatalf("expected 0 spans for empty flush, got %d", len(spans))
	}

	payload := []byte("flush-telemetry-payload")
	expectedBytes := int64(wal.SegmentHeaderSize + wal.LogHeaderSize + len(payload))
	appendDirectRecord(t, server, uuid.New(), 1, payload)

	outageError := fmt.Errorf("simulated outage: %w", objectstore.ErrUnavailable)
	backend.putError.Store(&outageError)
	failedTraceID, failedError := runFlush("test.failed_flush")
	if !errors.Is(failedError, objectstore.ErrUnavailable) {
		t.Fatalf("expected ErrUnavailable from failed Flush, got %v", failedError)
	}

	backend.putError.Store(nil)
	successTraceID, err := runFlush("test.success_flush")
	if err != nil {
		t.Fatalf("successful Flush failed: %v", err)
	}

	for _, testCase := range []struct {
		traceID         trace.TraceID
		wantCode        otelcodes.Code
		wantDescription string
	}{
		{failedTraceID, otelcodes.Error, failedError.Error()},
		{successTraceID, otelcodes.Unset, ""},
	} {
		spans := spansForTrace(testCase.traceID)
		if len(spans) != 1 {
			t.Fatalf("expected 1 %s span in trace %s, got %d", spanFlush, testCase.traceID, len(spans))
		}
		span := spans[0]
		attributes := attribute.NewSet(span.Attributes...)
		gotRecords, okRecords := attributes.Value(attributeFlushRecords)
		gotBytes, okBytes := attributes.Value(attributeFlushBytes)
		gotTrigger, okTrigger := attributes.Value(attributeFlushTrigger)
		if attributes.Len() != 3 ||
			!okRecords || gotRecords.AsInt64() != 1 ||
			!okBytes || gotBytes.AsInt64() != expectedBytes ||
			!okTrigger || gotTrigger.AsString() != string(flushTriggerExplicit) ||
			span.Status.Code != testCase.wantCode ||
			span.Status.Description != testCase.wantDescription ||
			len(span.Events) != 0 {
			t.Errorf("span = attributes:%v status:%v(%q) events:%d",
				span.Attributes, span.Status.Code, span.Status.Description, len(span.Events))
		}
	}
}
