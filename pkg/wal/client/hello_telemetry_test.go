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
	t.Cleanup(func() {
		otel.SetTracerProvider(previousTracerProvider)
		if err := tracerProvider.Shutdown(context.WithoutCancel(t.Context())); err != nil {
			t.Errorf("failed to shut down tracer provider: %v", err)
		}
	})

	refusalErrors := make([]error, 2)
	for attempt := 0; attempt < 2; attempt++ {
		_, err := Open(t.Context(), t.TempDir(), streamID, "passthrough://bufnet",
			WithDialOptions(recorder.dialOptions...), WithClientID("client-B"), WithoutFsync())
		if status.Code(err) != codes.Unavailable {
			t.Fatalf("attempt %d: expected Unavailable during grace period, got code=%v err=%v", attempt+1, status.Code(err), err)
		}
		refusalErrors[attempt] = err
		<-recorder.sessionEnded
		recorder.clock.Advance(5 * time.Second)
	}
	recorder.clock.Advance(5 * time.Second)

	dialOptionsB, cutB := newDialer(false)
	streamB := openTestStream(t, streamID, dialOptionsB, WithClientID("client-B"))
	cutB()
	<-recorder.sessionEnded
	appendAndWaitWitness(t, streamB, "after-reconnect")

	expectedStatuses := []struct {
		code        otelcodes.Code
		description string
	}{
		{otelcodes.Error, refusalErrors[0].Error()},
		{otelcodes.Error, refusalErrors[1].Error()},
		{otelcodes.Unset, ""},
		{otelcodes.Unset, ""},
	}
	exportedSpans := spanExporter.GetSpans()
	if len(exportedSpans) != len(expectedStatuses) {
		t.Fatalf("expected %d spans, got %d", len(expectedStatuses), len(exportedSpans))
	}
	for index, span := range exportedSpans {
		attributes := attribute.NewSet(span.Attributes...)
		gotStream, okStream := attributes.Value(attributeStream)
		if span.Name != spanHelloAttempt ||
			attributes.Len() != 1 ||
			!okStream || gotStream.AsString() != streamID.String() ||
			span.Status.Code != expectedStatuses[index].code ||
			span.Status.Description != expectedStatuses[index].description ||
			len(span.Events) != 0 {
			t.Errorf("span[%d] = name:%q attributes:%v status:%v(%q) events:%d",
				index, span.Name, span.Attributes, span.Status.Code, span.Status.Description, len(span.Events))
		}
	}
}
