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
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/gke-labs/in-cluster-storage/pkg/objectfs/blob"
	"github.com/gke-labs/in-cluster-storage/pkg/objectstore"
	"github.com/gke-labs/in-cluster-storage/pkg/objectstore/inmemorystorage"
	"github.com/gke-labs/in-cluster-storage/pkg/scoped"
	"github.com/gke-labs/in-cluster-storage/pkg/wal"
	"github.com/google/uuid"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

func installStartupSpanRecorder(t *testing.T) *tracetest.InMemoryExporter {
	t.Helper()
	exporter := tracetest.NewInMemoryExporter()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exporter))
	previous := otel.GetTracerProvider()
	otel.SetTracerProvider(provider)
	t.Cleanup(func() {
		otel.SetTracerProvider(previous)
		if err := provider.Shutdown(context.WithoutCancel(t.Context())); err != nil {
			t.Errorf("failed to shut down tracer provider: %v", err)
		}
	})
	return exporter
}

func encodeSegmentBytes(records ...*wal.LogRecord) []byte {
	var buffer bytes.Buffer
	buffer.Write(wal.DefaultSegmentHeader().Encode())
	for _, record := range records {
		buffer.Write(record.Encode())
	}
	return buffer.Bytes()
}

func putTestObject(t *testing.T, backend objectstore.Backend, key string, data []byte) {
	t.Helper()
	stream := blob.NewByteStreamFromBytes(data)
	defer func() {
		if err := stream.Close(); err != nil {
			t.Errorf("close byte stream: %v", err)
		}
	}()
	if _, err := backend.PutObject(t.Context(), "", key, stream); err != nil {
		t.Fatalf("PutObject(%s) failed: %v", key, err)
	}
}

func TestStartupRecoveryTelemetry(t *testing.T) {
	exporter := installStartupSpanRecorder(t)
	backend := inmemorystorage.New()
	dataDirectory := t.TempDir()
	streamID := uuid.New()

	record1 := &wal.LogRecord{Position: 1, StreamID: streamID, StreamSeq: 1, Payload: []byte("one")}
	record2 := &wal.LogRecord{Position: 2, StreamID: streamID, StreamSeq: 2, Payload: []byte("two")}
	record3 := &wal.LogRecord{Position: 3, StreamID: streamID, StreamSeq: 3, Payload: []byte("three")}

	// Segment 1 is skipped by coverage.json; segments 2 and 3 are read from backend.
	// Segment 2 is deleted by startup GC once local sealed file 2..2 is uploaded;
	// segment 3 remains tracked and is replayed into the open per-stream file.
	putTestObject(t, backend, SegmentsPrefix+"000000000001-000000000001.wal", encodeSegmentBytes(record1))
	segment2Bytes := encodeSegmentBytes(record2)
	segment3Bytes := encodeSegmentBytes(record3)
	putTestObject(t, backend, SegmentsPrefix+"000000000002-000000000002.wal", segment2Bytes)
	putTestObject(t, backend, SegmentsPrefix+"000000000003-000000000003.wal", segment3Bytes)
	putTestObject(t, backend, SegmentsPrefix+"ignore.txt", []byte("non-segment"))

	// Remote sealed object for seq 1..1.
	putTestObject(t, backend, wal.FormatStreamObjectKey(streamID, 1, 1), encodeSegmentBytes(record1))

	// Local coverage.json skips segment 1.
	coverageBytes, err := json.Marshal(StreamCoverage{CoveredPos: 1})
	if err != nil {
		t.Fatalf("marshal coverage: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dataDirectory, "coverage.json"), coverageBytes, 0o644); err != nil {
		t.Fatalf("write coverage.json: %v", err)
	}

	// Local aggregated WAL file containing record 2 (already flushed).
	localSegmentBytes := encodeSegmentBytes(record2)
	if err := os.WriteFile(filepath.Join(dataDirectory, "log-0000000000000000002.wal"), localSegmentBytes, 0o644); err != nil {
		t.Fatalf("write local segment: %v", err)
	}

	// Local stream directory with one pending sealed file (2..2) and one open file (3).
	streamDirectory := filepath.Join(dataDirectory, "streams", streamID.String())
	if err := os.MkdirAll(streamDirectory, 0o755); err != nil {
		t.Fatalf("mkdir stream dir: %v", err)
	}
	if err := os.WriteFile(filepath.Join(streamDirectory, wal.FormatStreamFileName(2, 2, true)), segment2Bytes, 0o644); err != nil {
		t.Fatalf("write sealed stream file: %v", err)
	}
	openFileBytes := encodeSegmentBytes()
	if err := os.WriteFile(filepath.Join(streamDirectory, wal.FormatStreamFileName(3, 0, false)), openFileBytes, 0o644); err != nil {
		t.Fatalf("write open stream file: %v", err)
	}

	ctx, rootSpan := scoped.StartSpan(t.Context(), "test.startup")
	server, err := NewServer(ctx, ServerConfig{
		Backend:       backend,
		DataDir:       dataDirectory,
		FlushInterval: time.Hour,
		BatchMaxDelay: time.Millisecond,
	})
	rootSpan.End()
	if err != nil {
		t.Fatalf("NewServer failed: %v", err)
	}
	t.Cleanup(func() {
		if err := server.Close(); err != nil {
			t.Errorf("server.Close failed: %v", err)
		}
	})

	byName := make(map[string]tracetest.SpanStub)
	traceID := rootSpan.SpanContext().TraceID()
	for _, span := range exporter.GetSpans() {
		if span.SpanContext.TraceID() == traceID {
			byName[span.Name] = span
		}
	}

	recoverSpan, ok := byName[spanStartupRecover]
	if !ok {
		t.Fatalf("missing %s span", spanStartupRecover)
	}
	recoverSpanID := recoverSpan.SpanContext.SpanID()

	assertChildSpan := func(name string, want map[attribute.Key]attribute.Value) {
		t.Helper()
		span, found := byName[name]
		if !found {
			t.Fatalf("missing span %s", name)
		}
		if span.Parent.SpanID() != recoverSpanID {
			t.Errorf("span %s parent = %s, want %s", name, span.Parent.SpanID(), recoverSpanID)
		}
		got := attribute.NewSet(span.Attributes...)
		for key, wantValue := range want {
			gotValue, present := got.Value(key)
			if !present || gotValue != wantValue {
				t.Errorf("span %s attr %s = %v (present=%v), want %v", name, key, gotValue, present, wantValue)
			}
		}
	}

	assertChildSpan(spanStartupLock, map[attribute.Key]attribute.Value{
		attributeStartupLockPath:      attribute.StringValue(filepath.Join(dataDirectory, lockFileName)),
		attributeStartupLockWaitedFor: attribute.StringValue(lockWaitNone),
		attributeStartupLockAttempts:  attribute.Int64Value(1),
	})
	assertChildSpan(spanStartupListSegments, map[attribute.Key]attribute.Value{
		attributeStartupListObjectsListed: attribute.Int64Value(4),
		attributeStartupListSegments:      attribute.Int64Value(3),
	})
	assertChildSpan(spanStartupReadSegments, map[attribute.Key]attribute.Value{
		attributeReadSegmentsRead:      attribute.Int64Value(2),
		attributeReadSegmentsSkipped:   attribute.Int64Value(1),
		attributeReadSegmentsBytesRead: attribute.Int64Value(int64(len(segment2Bytes) + len(segment3Bytes))),
		attributeReadSegmentsRecords:   attribute.Int64Value(2),
	})
	assertChildSpan(spanStartupScanLocalSegments, map[attribute.Key]attribute.Value{
		attributeScanLocalFiles:     attribute.Int64Value(1),
		attributeScanLocalBytesRead: attribute.Int64Value(int64(len(localSegmentBytes))),
		attributeScanLocalRecords:   attribute.Int64Value(1),
	})
	assertChildSpan(spanStartupStreamRecover, map[attribute.Key]attribute.Value{
		attributeStreamRecoverStreams:             attribute.Int64Value(1),
		attributeStreamRecoverAggregatedRecords:   attribute.Int64Value(3),
		attributeStreamRecoverOpenFilesScanned:    attribute.Int64Value(1),
		attributeStreamRecoverBytesRead:           attribute.Int64Value(int64(len(openFileBytes))),
		attributeStreamRecoverRemoteObjectsListed: attribute.Int64Value(1),
		attributeStreamRecoverSealedFilesUploaded: attribute.Int64Value(1),
		attributeStreamRecoverRecordsReplayed:     attribute.Int64Value(1),
	})
	assertChildSpan(spanStartupGCSegments, map[attribute.Key]attribute.Value{
		attributeGCSegmentsChecked: attribute.Int64Value(2),
		attributeGCSegmentsDeleted: attribute.Int64Value(1),
	})
}

func TestStartupLockTelemetry_Contended(t *testing.T) {
	exporter := installStartupSpanRecorder(t)
	dataDirectory := t.TempDir()

	firstLock, err := acquireDirectoryLock(t.Context(), dataDirectory, 0)
	if err != nil {
		t.Fatalf("first acquireDirectoryLock failed: %v", err)
	}

	releaseDone := make(chan struct{})
	go func() {
		time.Sleep(120 * time.Millisecond)
		if closeErr := firstLock.Close(); closeErr != nil {
			t.Errorf("firstLock.Close failed: %v", closeErr)
		}
		close(releaseDone)
	}()

	ctx, rootSpan := scoped.StartSpan(t.Context(), "test.contended_lock")
	secondLock, err := acquireDirectoryLock(ctx, dataDirectory, 5*time.Second)
	rootSpan.End()
	<-releaseDone
	if err != nil {
		t.Fatalf("second acquireDirectoryLock failed: %v", err)
	}
	if err := secondLock.Close(); err != nil {
		t.Fatalf("secondLock.Close failed: %v", err)
	}

	var lockSpan *tracetest.SpanStub
	traceID := rootSpan.SpanContext().TraceID()
	for _, span := range exporter.GetSpans() {
		if span.SpanContext.TraceID() == traceID && span.Name == spanStartupLock {
			copied := span
			lockSpan = &copied
			break
		}
	}
	if lockSpan == nil {
		t.Fatalf("missing %s span", spanStartupLock)
	}

	attributes := attribute.NewSet(lockSpan.Attributes...)
	waitedFor, ok := attributes.Value(attributeStartupLockWaitedFor)
	if !ok || waitedFor.AsString() != lockWaitFlock {
		t.Errorf("%s = %v (ok=%v), want %q", attributeStartupLockWaitedFor, waitedFor, ok, lockWaitFlock)
	}
	attempts, ok := attributes.Value(attributeStartupLockAttempts)
	if !ok || attempts.AsInt64() < 2 {
		t.Errorf("%s = %v (ok=%v), want >= 2", attributeStartupLockAttempts, attempts, ok)
	}
	if lockSpan.Parent.SpanID() != rootSpan.SpanContext().SpanID() {
		t.Errorf("lock span parent = %s, want %s", lockSpan.Parent.SpanID(), rootSpan.SpanContext().SpanID())
	}
	if lockSpan.SpanContext.TraceID() == (trace.TraceID{}) {
		t.Errorf("expected non-zero trace ID")
	}
}
