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

package client

import (
	"context"
	"errors"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	otelcodes "go.opentelemetry.io/otel/codes"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

func TestHelloTelemetry_RefusalSuccessAndReconnect(t *testing.T) {
	recorder := startRecordingBuffer(t)
	newDialer := func(rejectAfterCut bool) ([]grpc.DialOption, func()) {
		var (
			mu          sync.Mutex
			cut         bool
			connections []net.Conn
		)
		dialOptions := []grpc.DialOption{
			grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) {
				mu.Lock()
				defer mu.Unlock()
				if cut && rejectAfterCut {
					return nil, errors.New("connection cut")
				}
				connection, err := recorder.listener.Dial()
				if err == nil {
					connections = append(connections, connection)
				}
				return connection, err
			}),
			grpc.WithTransportCredentials(insecure.NewCredentials()),
		}
		return dialOptions, func() {
			mu.Lock()
			cut = true
			active := connections
			connections = nil
			mu.Unlock()
			for _, connection := range active {
				if err := connection.Close(); err != nil {
					t.Logf("connection.Close: %v", err)
				}
			}
		}
	}

	streamID := uuid.New()
	dialOptionsA, cutA := newDialer(true)
	streamA := openTestStream(t, streamID, dialOptionsA, WithClientID("client-A"))
	appendAndWaitWitness(t, streamA, "before-cut")
	cutA()
	<-recorder.sessionEnded
	if err := streamA.Close(); err != nil {
		t.Fatalf("streamA.Close: %v", err)
	}

	spanExporter := tracetest.NewInMemoryExporter()
	tracerProvider := sdktrace.NewTracerProvider(sdktrace.WithSyncer(spanExporter))
	previousTracerProvider := otel.GetTracerProvider()
	otel.SetTracerProvider(tracerProvider)

	metricReader := sdkmetric.NewManualReader()
	meterProvider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(metricReader))
	previousMeterProvider := otel.GetMeterProvider()
	otel.SetMeterProvider(meterProvider)

	t.Cleanup(func() {
		otel.SetTracerProvider(previousTracerProvider)
		otel.SetMeterProvider(previousMeterProvider)
		if err := errors.Join(
			tracerProvider.Shutdown(context.WithoutCancel(t.Context())),
			meterProvider.Shutdown(context.WithoutCancel(t.Context())),
		); err != nil {
			t.Errorf("failed to shut down telemetry providers: %v", err)
		}
	})

	for attempt := 0; attempt < 2; attempt++ {
		_, err := Open(t.Context(), t.TempDir(), streamID, "passthrough://bufnet",
			WithDialOptions(recorder.dialOptions...), WithClientID("client-B"), WithoutFsync())
		if status.Code(err) != codes.Unavailable {
			t.Fatalf("attempt %d: expected Unavailable during grace period, got code=%v err=%v", attempt+1, status.Code(err), err)
		}
		<-recorder.sessionEnded
		recorder.clock.Advance(5 * time.Second)
	}
	recorder.clock.Advance(5 * time.Second)

	dialOptionsB, cutB := newDialer(false)
	streamB := openTestStream(t, streamID, dialOptionsB, WithClientID("client-B"))
	cutB()
	<-recorder.sessionEnded
	appendAndWaitWitness(t, streamB, "after-reconnect")

	exportedSpans := spanExporter.GetSpans()
	expectedOutcomes := []string{codes.Unavailable.String(), codes.Unavailable.String(), outcomeOK, outcomeOK}
	if len(exportedSpans) != len(expectedOutcomes) {
		t.Fatalf("expected %d spans, got %d", len(expectedOutcomes), len(exportedSpans))
	}
	for index, span := range exportedSpans {
		attributes := attribute.NewSet(span.Attributes...)
		gotStream, okStream := attributes.Value(attributeStream)
		gotOutcome, okOutcome := attributes.Value(attributeOutcome)
		if span.Name != spanHelloAttempt || !okStream || gotStream.AsString() != streamID.String() || !okOutcome || gotOutcome.AsString() != expectedOutcomes[index] || (span.Status.Code == otelcodes.Error) != (expectedOutcomes[index] != outcomeOK) {
			t.Errorf("span[%d] = name:%q stream:%v outcome:%v status:%v", index, span.Name, gotStream, gotOutcome, span.Status.Code)
		}
	}

	var resourceMetrics metricdata.ResourceMetrics
	if err := metricReader.Collect(t.Context(), &resourceMetrics); err != nil {
		t.Fatalf("failed to collect metrics: %v", err)
	}
	counts := make(map[string]int64)
	for _, scopeMetrics := range resourceMetrics.ScopeMetrics {
		for _, item := range scopeMetrics.Metrics {
			if item.Name != metricHelloAttempts {
				continue
			}
			for _, dataPoint := range item.Data.(metricdata.Sum[int64]).DataPoints {
				outcome, found := dataPoint.Attributes.Value(attributeOutcome)
				if !found || dataPoint.Attributes.Len() != 1 {
					t.Fatalf("unexpected attributes on %s: %v", metricHelloAttempts, dataPoint.Attributes)
				}
				counts[outcome.AsString()] = dataPoint.Value
			}
		}
	}
	if counts[codes.Unavailable.String()] != 2 || counts[outcomeOK] != 2 || len(counts) != 2 {
		t.Fatalf("unexpected Hello attempt counts: %v", counts)
	}
}
