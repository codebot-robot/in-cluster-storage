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

// Package scoped provides context-backed logging, tracing, and metric helpers.
package scoped

import (
	"context"
	"time"

	"github.com/go-logr/logr"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
	"k8s.io/klog/v2"
)

const instrumentationScope = "github.com/gke-labs/in-cluster-storage"

// StartSpan starts a span from the package tracer using the global provider.
// Callers must end the returned span.
func StartSpan(ctx context.Context, name string, attributes ...attribute.KeyValue) (context.Context, trace.Span) {
	if len(attributes) == 0 {
		return otel.Tracer(instrumentationScope).Start(ctx, name)
	}
	return otel.Tracer(instrumentationScope).Start(ctx, name, trace.WithAttributes(attributes...))
}

// Count adds delta to the named Int64Counter from the global meter provider.
func Count(ctx context.Context, name string, delta int64, attributes ...attribute.KeyValue) {
	counter, err := otel.Meter(instrumentationScope).Int64Counter(name)
	if err != nil {
		Log(ctx).Error(err, "failed to create metric counter", "metric", name)
		return
	}
	counter.Add(ctx, delta, metric.WithAttributes(attributes...))
}

// RecordDuration records duration in seconds on the named Float64Histogram from the global meter provider.
func RecordDuration(ctx context.Context, name string, duration time.Duration, attributes ...attribute.KeyValue) {
	histogram, err := otel.Meter(instrumentationScope).Float64Histogram(name, metric.WithUnit("s"))
	if err != nil {
		Log(ctx).Error(err, "failed to create metric duration histogram", "metric", name)
		return
	}
	histogram.Record(ctx, duration.Seconds(), metric.WithAttributes(attributes...))
}

// Log returns the logger attached to the context, or the default klog logger if none is set.
// When the context contains a valid span context, the returned logger carries trace_id and span_id.
func Log(ctx context.Context) logr.Logger {
	logger := klog.FromContext(ctx)
	spanContext := trace.SpanContextFromContext(ctx)
	if spanContext.IsValid() {
		return logger.WithValues(
			"trace_id", spanContext.TraceID().String(),
			"span_id", spanContext.SpanID().String(),
		)
	}
	return logger
}

// WithLog returns a new context with the given logger attached.
func WithLog(ctx context.Context, logger logr.Logger) context.Context {
	return klog.NewContext(ctx, logger)
}
