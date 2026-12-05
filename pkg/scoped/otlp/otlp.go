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

// Package otlp configures OpenTelemetry OTLP/HTTP trace and metric exporters
// from standard OpenTelemetry environment variables.
package otlp

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/gke-labs/in-cluster-storage/pkg/scoped"
	"github.com/google/uuid"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetrichttp"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/propagation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.43.0"
)

// DefaultShutdownTimeout bounds flushing and stopping providers when the
// context passed to the shutdown function has no deadline.
const DefaultShutdownTimeout = 5 * time.Second

var processInstanceID = uuid.NewString()

func noopShutdown(context.Context) error { return nil }

func endpointConfigured(signalEnvVar string) bool {
	return strings.TrimSpace(os.Getenv(signalEnvVar)) != "" ||
		strings.TrimSpace(os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT")) != ""
}

// NewResource constructs the OpenTelemetry resource for this process execution,
// setting service.instance.id, process.creation.time, process.pid, and
// service.name before applying environment and telemetry SDK detectors.
func NewResource(ctx context.Context, serviceName string) (*resource.Resource, error) {
	attributes := []attribute.KeyValue{
		semconv.ServiceInstanceID(processInstanceID),
		semconv.ProcessCreationTime(scoped.ProcessStartTime().UTC().Format(time.RFC3339Nano)),
		semconv.ProcessPID(os.Getpid()),
	}
	if serviceName != "" {
		attributes = append(attributes, semconv.ServiceName(serviceName))
	}
	return resource.New(
		ctx,
		resource.WithAttributes(attributes...),
		resource.WithFromEnv(),
		resource.WithTelemetrySDK(),
	)
}

// Setup installs global OpenTelemetry tracer and meter providers exporting over
// OTLP/HTTP when an OTLP endpoint environment variable is configured. When no
// endpoint is set (or OTEL_SDK_DISABLED=true), global providers are untouched
// and a no-op shutdown function is returned.
func Setup(ctx context.Context, serviceName string) (func(context.Context) error, error) {
	if strings.EqualFold(strings.TrimSpace(os.Getenv("OTEL_SDK_DISABLED")), "true") {
		return noopShutdown, nil
	}
	tracesConfigured := endpointConfigured("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT")
	metricsConfigured := endpointConfigured("OTEL_EXPORTER_OTLP_METRICS_ENDPOINT")
	if !tracesConfigured && !metricsConfigured {
		return noopShutdown, nil
	}

	telemetryResource, err := NewResource(ctx, serviceName)
	if err != nil {
		return nil, fmt.Errorf("build telemetry resource: %w", err)
	}

	var tracerProvider *sdktrace.TracerProvider
	var meterProvider *sdkmetric.MeterProvider
	var shutdowns []func(context.Context) error

	if tracesConfigured {
		traceExporter, err := otlptracehttp.New(ctx)
		if err != nil {
			return nil, fmt.Errorf("create OTLP trace exporter: %w", err)
		}
		tracerProvider = sdktrace.NewTracerProvider(sdktrace.WithBatcher(traceExporter), sdktrace.WithResource(telemetryResource))
		shutdowns = append(shutdowns, tracerProvider.Shutdown)
	}
	if metricsConfigured {
		metricExporter, err := otlpmetrichttp.New(ctx)
		if err != nil {
			if tracerProvider != nil {
				err = errors.Join(err, tracerProvider.Shutdown(ctx))
			}
			return nil, fmt.Errorf("create OTLP metric exporter: %w", err)
		}
		meterProvider = sdkmetric.NewMeterProvider(sdkmetric.WithReader(sdkmetric.NewPeriodicReader(metricExporter)), sdkmetric.WithResource(telemetryResource))
		shutdowns = append(shutdowns, meterProvider.Shutdown)
	}

	if tracerProvider != nil {
		otel.SetTracerProvider(tracerProvider)
		otel.SetTextMapPropagator(propagation.TraceContext{})
	}
	if meterProvider != nil {
		otel.SetMeterProvider(meterProvider)
	}

	return func(shutdownCtx context.Context) error {
		if _, hasDeadline := shutdownCtx.Deadline(); !hasDeadline {
			var cancel context.CancelFunc
			shutdownCtx, cancel = context.WithTimeout(shutdownCtx, DefaultShutdownTimeout)
			defer cancel()
		}
		errs := make([]error, len(shutdowns))
		var waitGroup sync.WaitGroup
		for index, stop := range shutdowns {
			waitGroup.Add(1)
			go func() {
				defer waitGroup.Done()
				errs[index] = stop(shutdownCtx)
			}()
		}
		waitGroup.Wait()
		return errors.Join(errs...)
	}, nil
}
