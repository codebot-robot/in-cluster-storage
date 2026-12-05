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

package scoped

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/go-logr/logr/funcr"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

type testSink struct {
	mu     sync.Mutex
	values map[string]any
}

func newTestSink() *testSink {
	return &testSink{values: make(map[string]any)}
}

func (s *testSink) Init(info logr.RuntimeInfo) {}

func (s *testSink) Enabled(level int) bool {
	return true
}

func (s *testSink) Info(level int, message string, keysAndValues ...any) {}

func (s *testSink) Error(err error, message string, keysAndValues ...any) {}

func (s *testSink) WithName(name string) logr.LogSink {
	return s
}

func (s *testSink) WithValues(keysAndValues ...any) logr.LogSink {
	s.mu.Lock()
	defer s.mu.Unlock()
	newValues := make(map[string]any, len(s.values)+len(keysAndValues)/2)
	for key, value := range s.values {
		newValues[key] = value
	}
	for index := 0; index < len(keysAndValues)-1; index += 2 {
		if key, ok := keysAndValues[index].(string); ok {
			newValues[key] = keysAndValues[index+1]
		}
	}
	return &testSink{values: newValues}
}

func (s *testSink) Value(key string) any {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.values[key]
}

func TestLogDefault(t *testing.T) {
	ctx := t.Context()
	logger := Log(ctx)
	if logger.GetSink() == nil {
		t.Fatal("expected non-nil sink for default logger")
	}
}

func TestWithLog(t *testing.T) {
	sink := newTestSink()
	expectedLogger := logr.New(sink).WithValues("key", "value")

	ctx := WithLog(t.Context(), expectedLogger)
	retrievedLogger := Log(ctx)

	retrievedSink, ok := retrievedLogger.GetSink().(*testSink)
	if !ok {
		t.Fatalf("expected *testSink, got %T", retrievedLogger.GetSink())
	}
	if got := retrievedSink.Value("key"); got != "value" {
		t.Fatalf("expected key=value, got %v", got)
	}
}

func TestStartSpanWithProvider(t *testing.T) {
	exporter := tracetest.NewInMemoryExporter()
	tracerProvider := trace.NewTracerProvider(trace.WithSyncer(exporter))
	previousProvider := otel.GetTracerProvider()
	otel.SetTracerProvider(tracerProvider)
	t.Cleanup(func() {
		otel.SetTracerProvider(previousProvider)
		if err := tracerProvider.Shutdown(context.WithoutCancel(t.Context())); err != nil {
			t.Errorf("failed to shut down tracer provider: %v", err)
		}
	})

	sink := newTestSink()
	ctx := WithLog(t.Context(), logr.New(sink))

	ctx, span := StartSpan(ctx, "test_operation", attribute.String("test.key", "test.value"))

	logger := Log(ctx)
	retrievedSink, ok := logger.GetSink().(*testSink)
	if !ok {
		t.Fatalf("expected *testSink, got %T", logger.GetSink())
	}
	expectedTraceID := span.SpanContext().TraceID().String()
	if got := retrievedSink.Value("trace_id"); got != expectedTraceID {
		t.Fatalf("expected trace_id=%s, got %v", expectedTraceID, got)
	}
	expectedSpanID := span.SpanContext().SpanID().String()
	if got := retrievedSink.Value("span_id"); got != expectedSpanID {
		t.Fatalf("expected span_id=%s, got %v", expectedSpanID, got)
	}

	span.End()

	exportedSpans := exporter.GetSpans()
	if len(exportedSpans) != 1 {
		t.Fatalf("expected 1 exported span, got %d", len(exportedSpans))
	}
	exportedSpan := exportedSpans[0]
	if exportedSpan.Name != "test_operation" {
		t.Fatalf("expected span name test_operation, got %s", exportedSpan.Name)
	}
	if len(exportedSpan.Attributes) != 1 {
		t.Fatalf("expected 1 attribute, got %d", len(exportedSpan.Attributes))
	}
	if key := exportedSpan.Attributes[0].Key; key != "test.key" {
		t.Fatalf("expected attribute key test.key, got %s", key)
	}
	if value := exportedSpan.Attributes[0].Value.AsString(); value != "test.value" {
		t.Fatalf("expected attribute value test.value, got %s", value)
	}
}

func TestStartSpanWithoutProvider(t *testing.T) {
	sink := newTestSink()
	ctx := WithLog(t.Context(), logr.New(sink))

	ctx, span := StartSpan(ctx, "test_operation")
	if span.IsRecording() {
		t.Fatal("expected span to be non-recording without provider")
	}

	logger := Log(ctx)
	retrievedSink, ok := logger.GetSink().(*testSink)
	if !ok {
		t.Fatalf("expected *testSink, got %T", logger.GetSink())
	}
	if got := retrievedSink.Value("trace_id"); got != nil {
		t.Fatalf("expected trace_id to be unset, got %v", got)
	}
	if got := retrievedSink.Value("span_id"); got != nil {
		t.Fatalf("expected span_id to be unset, got %v", got)
	}

	span.End()
}

func TestError(t *testing.T) {
	exporter := tracetest.NewInMemoryExporter()
	tracerProvider := trace.NewTracerProvider(trace.WithSyncer(exporter))
	previousProvider := otel.GetTracerProvider()
	otel.SetTracerProvider(tracerProvider)
	t.Cleanup(func() {
		otel.SetTracerProvider(previousProvider)
		if err := tracerProvider.Shutdown(context.WithoutCancel(t.Context())); err != nil {
			t.Errorf("failed to shut down tracer provider: %v", err)
		}
	})

	var logged []string
	logger := funcr.New(func(_, args string) {
		logged = append(logged, args)
	}, funcr.Options{})
	ctx := WithLog(t.Context(), logger)
	sampleError := errors.New("disk underflow")

	Error(ctx, sampleError, "something broke", "total", int64(32))
	if len(logged) != 1 || !strings.Contains(logged[0], "something broke") ||
		!strings.Contains(logged[0], sampleError.Error()) || !strings.Contains(logged[0], `"total"=32`) {
		t.Fatalf("unexpected log without span: %v", logged)
	}
	if spans := exporter.GetSpans(); len(spans) != 0 {
		t.Fatalf("expected 0 spans without active span, got %d", len(spans))
	}

	spanCtx, span := StartSpan(ctx, "test_error")
	Error(spanCtx, sampleError, "something broke", "total", int64(16), "retry", true, "delay", 5*time.Second)
	span.End()

	if len(logged) != 2 || !strings.Contains(logged[1], "something broke") ||
		!strings.Contains(logged[1], sampleError.Error()) || !strings.Contains(logged[1], `"total"=16`) {
		t.Fatalf("unexpected log with span: %v", logged)
	}
	spans := exporter.GetSpans()
	if len(spans) != 1 || len(spans[0].Events) != 1 {
		t.Fatalf("expected 1 span with 1 event, got %+v", spans)
	}
	event := spans[0].Events[0]
	if event.Name != "something broke" {
		t.Fatalf("expected event name %q, got %q", "something broke", event.Name)
	}
	eventAttributes := attribute.NewSet(event.Attributes...)
	gotError, okError := eventAttributes.Value("error")
	gotTotal, okTotal := eventAttributes.Value("total")
	gotRetry, okRetry := eventAttributes.Value("retry")
	gotDelay, okDelay := eventAttributes.Value("delay")
	if !okError || gotError.AsString() != sampleError.Error() ||
		!okTotal || gotTotal.AsInt64() != 16 ||
		!okRetry || !gotRetry.AsBool() ||
		!okDelay || gotDelay.AsString() != "5s" {
		t.Fatalf("unexpected event attributes: %v", event.Attributes)
	}
}

func TestStartStartupSpanAndEndSpan(t *testing.T) {
	exporter := tracetest.NewInMemoryExporter()
	tracerProvider := trace.NewTracerProvider(trace.WithSyncer(exporter))
	previousProvider := otel.GetTracerProvider()
	otel.SetTracerProvider(tracerProvider)
	t.Cleanup(func() {
		otel.SetTracerProvider(previousProvider)
		if err := tracerProvider.Shutdown(context.WithoutCancel(t.Context())); err != nil {
			t.Errorf("failed to shut down tracer provider: %v", err)
		}
	})

	startupCtx, startupSpan := StartStartupSpan(t.Context(), "test.startup")
	_, childSpan := StartSpan(startupCtx, "test.startup.phase")
	var childError error
	EndSpan(childSpan, &childError)
	var startupOK error
	EndSpan(startupSpan, &startupOK)

	_, failedStartupSpan := StartStartupSpan(t.Context(), "test.startup.failed")
	startupError := errors.New("backend unreachable")
	EndSpan(failedStartupSpan, &startupError)

	_, failedPhase := StartSpan(t.Context(), "test.phase.failed")
	phaseError := errors.New("certificate missing")
	EndSpan(failedPhase, &phaseError)

	spans := exporter.GetSpans()
	if len(spans) != 4 {
		t.Fatalf("expected 4 spans, got %d", len(spans))
	}
	byName := make(map[string]tracetest.SpanStub, len(spans))
	for _, span := range spans {
		byName[span.Name] = span
	}

	okStartup := byName["test.startup"]
	if !okStartup.StartTime.Equal(ProcessStartTime()) || okStartup.Status.Code != codes.Unset || len(okStartup.Events) != 0 {
		t.Fatalf("unexpected ok startup span: start=%v want=%v status=%+v events=%d",
			okStartup.StartTime, ProcessStartTime(), okStartup.Status, len(okStartup.Events))
	}
	if byName["test.startup.phase"].Parent.SpanID() != okStartup.SpanContext.SpanID() {
		t.Fatalf("expected child span parent %s, got %s", okStartup.SpanContext.SpanID(), byName["test.startup.phase"].Parent.SpanID())
	}
	failedStartup := byName["test.startup.failed"]
	if failedStartup.Status.Code != codes.Error || failedStartup.Status.Description != startupError.Error() || len(failedStartup.Events) != 0 {
		t.Fatalf("unexpected failed startup span: status=%+v events=%d", failedStartup.Status, len(failedStartup.Events))
	}
	failedPhaseSpan := byName["test.phase.failed"]
	if failedPhaseSpan.Status.Code != codes.Error || failedPhaseSpan.Status.Description != phaseError.Error() || len(failedPhaseSpan.Events) != 0 {
		t.Fatalf("unexpected failed phase span: status=%+v events=%d", failedPhaseSpan.Status, len(failedPhaseSpan.Events))
	}
}
