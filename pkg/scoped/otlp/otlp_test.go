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

package otlp_test

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/gke-labs/in-cluster-storage/pkg/scoped"
	"github.com/gke-labs/in-cluster-storage/pkg/scoped/otlp"
	"go.opentelemetry.io/otel"
	colmetricpb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	coltracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	"google.golang.org/protobuf/proto"
)

func prepareTestEnv(t *testing.T) {
	t.Helper()
	for _, key := range []string{
		"OTEL_SDK_DISABLED", "OTEL_EXPORTER_OTLP_ENDPOINT",
		"OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", "OTEL_EXPORTER_OTLP_METRICS_ENDPOINT",
		"OTEL_EXPORTER_OTLP_COMPRESSION", "OTEL_EXPORTER_OTLP_TRACES_COMPRESSION",
		"OTEL_EXPORTER_OTLP_METRICS_COMPRESSION", "OTEL_SERVICE_NAME",
	} {
		t.Setenv(key, "")
	}
	previousTracer, previousMeter := otel.GetTracerProvider(), otel.GetMeterProvider()
	previousPropagator := otel.GetTextMapPropagator()
	t.Cleanup(func() {
		if otel.GetTracerProvider() != previousTracer {
			otel.SetTracerProvider(previousTracer)
		}
		if otel.GetMeterProvider() != previousMeter {
			otel.SetMeterProvider(previousMeter)
		}
		if len(otel.GetTextMapPropagator().Fields()) != len(previousPropagator.Fields()) {
			otel.SetTextMapPropagator(previousPropagator)
		}
	})
}

func setupWithReceiver(t *testing.T, serviceName string, handler http.HandlerFunc) func(context.Context) error {
	t.Helper()
	prepareTestEnv(t)
	receiver := httptest.NewServer(handler)
	t.Cleanup(receiver.Close)
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", receiver.URL)
	shutdown, err := otlp.Setup(t.Context(), serviceName)
	if err != nil {
		t.Fatalf("Setup failed: %v", err)
	}
	return shutdown
}

func hasField(fields []string, want string) bool {
	for _, field := range fields {
		if field == want {
			return true
		}
	}
	return false
}

func hasServiceName(attributes []*commonpb.KeyValue, want string) bool {
	for _, item := range attributes {
		if item.GetKey() == "service.name" && item.GetValue().GetStringValue() == want {
			return true
		}
	}
	return false
}

func TestSetupUnconfigured(t *testing.T) {
	prepareTestEnv(t)
	previousTracer, previousMeter, previousPropagator := otel.GetTracerProvider(), otel.GetMeterProvider(), otel.GetTextMapPropagator()

	shutdown, err := otlp.Setup(t.Context(), "test-service")
	if err != nil {
		t.Fatalf("Setup failed: %v", err)
	}
	if otel.GetTracerProvider() != previousTracer || otel.GetMeterProvider() != previousMeter || len(otel.GetTextMapPropagator().Fields()) != len(previousPropagator.Fields()) {
		t.Fatal("expected global providers and propagator to remain untouched when unconfigured")
	}
	if err := shutdown(t.Context()); err != nil {
		t.Fatalf("shutdown failed: %v", err)
	}
}

func TestSetupExportsSpansAndMetrics(t *testing.T) {
	const serviceName = "objectfs-test-service"
	var mu sync.Mutex
	var traces coltracepb.ExportTraceServiceRequest
	var metrics colmetricpb.ExportMetricsServiceRequest
	unmarshal := proto.UnmarshalOptions{Merge: true}

	shutdown := setupWithReceiver(t, serviceName, func(writer http.ResponseWriter, request *http.Request) {
		body, err := io.ReadAll(request.Body)
		if err != nil {
			http.Error(writer, err.Error(), http.StatusBadRequest)
			return
		}
		mu.Lock()
		defer mu.Unlock()
		switch request.URL.Path {
		case "/v1/traces":
			err = unmarshal.Unmarshal(body, &traces)
		case "/v1/metrics":
			err = unmarshal.Unmarshal(body, &metrics)
		default:
			http.NotFound(writer, request)
			return
		}
		if err != nil {
			http.Error(writer, err.Error(), http.StatusBadRequest)
			return
		}
		writer.WriteHeader(http.StatusOK)
	})

	ctx, span := scoped.StartSpan(t.Context(), "test.span")
	if !hasField(otel.GetTextMapPropagator().Fields(), "traceparent") {
		t.Fatalf("expected global propagator to include traceparent, got %v", otel.GetTextMapPropagator().Fields())
	}
	span.End()
	counter, err := otel.Meter("otlp_test").Int64Counter("test.counter")
	if err != nil {
		t.Fatalf("create counter: %v", err)
	}
	counter.Add(ctx, 3)

	if err := shutdown(t.Context()); err != nil {
		t.Fatalf("shutdown failed: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	var gotSpan, gotCounter bool
	for _, resourceSpans := range traces.GetResourceSpans() {
		if hasServiceName(resourceSpans.GetResource().GetAttributes(), serviceName) {
			for _, scopeSpans := range resourceSpans.GetScopeSpans() {
				for _, span := range scopeSpans.GetSpans() {
					gotSpan = gotSpan || span.GetName() == "test.span"
				}
			}
		}
	}
	for _, resourceMetrics := range metrics.GetResourceMetrics() {
		if hasServiceName(resourceMetrics.GetResource().GetAttributes(), serviceName) {
			for _, scopeMetrics := range resourceMetrics.GetScopeMetrics() {
				for _, metric := range scopeMetrics.GetMetrics() {
					for _, dataPoint := range metric.GetSum().GetDataPoints() {
						gotCounter = gotCounter || (metric.GetName() == "test.counter" && dataPoint.GetAsInt() == 3)
					}
				}
			}
		}
	}
	if !gotSpan || !gotCounter {
		t.Fatalf("missing exported telemetry: gotSpan=%v gotCounter=%v", gotSpan, gotCounter)
	}
}

func TestSetupUnreachableEndpoint(t *testing.T) {
	done := make(chan struct{})
	shutdown := setupWithReceiver(t, "unreachable-test", func(http.ResponseWriter, *http.Request) {
		<-done
	})
	t.Cleanup(func() { close(done) })

	ctx, span := scoped.StartSpan(t.Context(), "test.unreachable")
	span.End()
	counter, err := otel.Meter("otlp_test").Int64Counter("test.unreachable.count")
	if err != nil {
		t.Fatalf("create counter: %v", err)
	}
	counter.Add(ctx, 1)

	const bound = 300 * time.Millisecond
	shutdownCtx, cancel := context.WithTimeout(t.Context(), bound)
	defer cancel()
	start := time.Now()
	if err := shutdown(shutdownCtx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected context.DeadlineExceeded from stalled receiver shutdown, got %v", err)
	}
	if elapsed := time.Since(start); elapsed > bound+500*time.Millisecond {
		t.Fatalf("shutdown exceeded bound: took %v (bound %v)", elapsed, bound)
	}
}
