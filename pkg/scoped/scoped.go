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

// Package scoped provides context-backed logging and tracing helpers.
package scoped

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/go-logr/logr"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
	"k8s.io/klog/v2"
)

const instrumentationScope = "github.com/gke-labs/in-cluster-storage"

var processStartTime = time.Now()

// ProcessStartTime returns the timestamp captured during package initialization,
// before main runs.
func ProcessStartTime() time.Time {
	return processStartTime
}

// StartSpan starts a span from the package tracer using the global provider.
// Callers must end the returned span.
func StartSpan(ctx context.Context, name string, attributes ...attribute.KeyValue) (context.Context, trace.Span) {
	return otel.Tracer(instrumentationScope).Start(ctx, name, trace.WithAttributes(attributes...))
}

// StartStartupSpan starts a span anchored at ProcessStartTime to trace process
// start-up until the process is serving. The returned finish function sets error
// status when err is non-nil and ends the span once; later calls are no-ops so
// callers can both defer finish on error returns and call finish(nil) once
// listeners are up.
func StartStartupSpan(ctx context.Context, name string, attributes ...attribute.KeyValue) (context.Context, func(error)) {
	ctx, span := otel.Tracer(instrumentationScope).Start(
		ctx,
		name,
		trace.WithTimestamp(processStartTime),
		trace.WithAttributes(attributes...),
	)
	var endOnce sync.Once
	return ctx, func(err error) {
		endOnce.Do(func() {
			if err != nil {
				span.SetStatus(codes.Error, err.Error())
			}
			span.End()
		})
	}
}

// EndSpan ends span, setting error status with (*err).Error() when err points
// to a non-nil error.
func EndSpan(span trace.Span, err *error) {
	if err != nil && *err != nil {
		span.SetStatus(codes.Error, (*err).Error())
	}
	span.End()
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

// Error logs err with message and keysAndValues via Log(ctx), and when ctx carries a
// recording span attaches an event named message with the error and key/value pairs as
// attributes. When ctx has no recording span it only logs. Primitive attribute types
// (string, bool, int, int64, float64) keep their native OpenTelemetry attribute type;
// all other values are formatted as strings with fmt.Sprint.
func Error(ctx context.Context, err error, message string, keysAndValues ...any) {
	Log(ctx).WithCallDepth(1).Error(err, message, keysAndValues...)
	span := trace.SpanFromContext(ctx)
	if !span.IsRecording() {
		return
	}
	attributes := make([]attribute.KeyValue, 0, len(keysAndValues)/2+1)
	if err != nil {
		attributes = append(attributes, attribute.String("error", err.Error()))
	}
	for index := 0; index+1 < len(keysAndValues); index += 2 {
		key, ok := keysAndValues[index].(string)
		if !ok {
			key = fmt.Sprint(keysAndValues[index])
		}
		attributes = append(attributes, toAttribute(key, keysAndValues[index+1]))
	}
	span.AddEvent(message, trace.WithAttributes(attributes...))
}

func toAttribute(key string, value any) attribute.KeyValue {
	switch typed := value.(type) {
	case string:
		return attribute.String(key, typed)
	case bool:
		return attribute.Bool(key, typed)
	case int:
		return attribute.Int(key, typed)
	case int64:
		return attribute.Int64(key, typed)
	case float64:
		return attribute.Float64(key, typed)
	default:
		return attribute.String(key, fmt.Sprint(value))
	}
}

// WithLog returns a new context with the given logger attached.
func WithLog(ctx context.Context, logger logr.Logger) context.Context {
	return klog.NewContext(ctx, logger)
}
