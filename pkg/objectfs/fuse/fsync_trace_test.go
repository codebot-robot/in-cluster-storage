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
	"strings"
	"testing"
	"time"

	pb "github.com/gke-labs/in-cluster-storage/pkg/api/objectfs/v1alpha1"
	"github.com/hanwen/go-fuse/v2/fuse"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	otelcodes "go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

func findAttr(attributes []attribute.KeyValue, key string) (attribute.Value, bool) {
	for _, item := range attributes {
		if string(item.Key) == key {
			return item.Value, true
		}
	}
	return attribute.Value{}, false
}

func TestFUSEFsyncTracing(t *testing.T) {
	exporter := tracetest.NewInMemoryExporter()
	tracerProvider := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exporter))
	previousProvider := otel.GetTracerProvider()
	otel.SetTracerProvider(tracerProvider)
	t.Cleanup(func() {
		otel.SetTracerProvider(previousProvider)
		if err := tracerProvider.Shutdown(context.WithoutCancel(t.Context())); err != nil {
			t.Errorf("failed to shut down tracer provider: %v", err)
		}
	})

	client, wrapper := startRetryFaultController(t)
	const volumeID = "vol-trace-fsync"
	objectFS := NewObjectFS(client, volumeID, pb.WriteMode_FSYNC, NewNodeCache(1024*1024))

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

	var fsyncSpans []tracetest.SpanStub
	var attemptSpans []tracetest.SpanStub
	var syncSpans []tracetest.SpanStub
	for _, span := range exporter.GetSpans() {
		switch span.Name {
		case spanFsync:
			if vol, ok := findAttr(span.Attributes, attributeVolume); ok && vol.AsString() == volumeID {
				fsyncSpans = append(fsyncSpans, span)
			}
		case spanFsyncAttempt:
			attemptSpans = append(attemptSpans, span)
		case "objectfs.volume.sync":
			if vol, ok := findAttr(span.Attributes, attributeVolume); ok && vol.AsString() == volumeID {
				syncSpans = append(syncSpans, span)
			}
		}
	}

	if len(fsyncSpans) != 1 {
		t.Fatalf("got %d %s spans, want 1", len(fsyncSpans), spanFsync)
	}
	parent := fsyncSpans[0]
	if parent.Status.Code != otelcodes.Unset {
		t.Fatalf("fsync span status = %v (%q), want Unset", parent.Status.Code, parent.Status.Description)
	}
	if trigger, ok := findAttr(parent.Attributes, attributeSyncTrigger); !ok || trigger.AsString() != pb.FsyncRequest_SYNC_TRIGGER_CLIENT_REQUEST.String() {
		t.Fatalf("fsync %s = (%v, %v), want %q", attributeSyncTrigger, trigger, ok, pb.FsyncRequest_SYNC_TRIGGER_CLIENT_REQUEST.String())
	}
	if len(attemptSpans) != 2 {
		t.Fatalf("got %d %s spans, want 2", len(attemptSpans), spanFsyncAttempt)
	}
	for index, attempt := range attemptSpans {
		if attempt.Parent.SpanID() != parent.SpanContext.SpanID() || attempt.SpanContext.TraceID() != parent.SpanContext.TraceID() {
			t.Fatalf("attempt[%d] not a child of fsync span", index)
		}
		if num, ok := findAttr(attempt.Attributes, attributeAttempt); !ok || num.AsInt64() != int64(index+1) {
			t.Fatalf("attempt[%d] %s = (%v, %v), want %d", index, attributeAttempt, num, ok, index+1)
		}
	}
	if attemptSpans[0].Status.Code != otelcodes.Error || !strings.Contains(attemptSpans[0].Status.Description, "transient fsync unavailable") {
		t.Fatalf("attempt[0] status = %v (%q), want Error with message", attemptSpans[0].Status.Code, attemptSpans[0].Status.Description)
	}
	if attemptSpans[1].Status.Code != otelcodes.Unset {
		t.Fatalf("attempt[1] status = %v (%q), want Unset", attemptSpans[1].Status.Code, attemptSpans[1].Status.Description)
	}
	if len(syncSpans) != 1 {
		t.Fatalf("got %d objectfs.volume.sync spans, want 1", len(syncSpans))
	}
	if syncSpans[0].Parent.SpanID() != attemptSpans[1].SpanContext.SpanID() || syncSpans[0].SpanContext.TraceID() != parent.SpanContext.TraceID() {
		t.Fatalf("objectfs.volume.sync parent = (%s, %s), want attempt[1] (%s, %s)",
			syncSpans[0].SpanContext.TraceID(), syncSpans[0].Parent.SpanID(),
			parent.SpanContext.TraceID(), attemptSpans[1].SpanContext.SpanID())
	}

	// Failure path: persistent Unavailable marks fsync span with Error status.
	exporter.Reset()
	failingFS := NewObjectFSWithTimeout(client, volumeID, pb.WriteMode_FSYNC, NewNodeCache(1024*1024), 100*time.Millisecond)
	failingFS.syncTimeout = 100 * time.Millisecond
	wrapper.setAlwaysFail("Fsync", true)
	if st := failingFS.FsyncDir(nil, &fuse.FsyncIn{InHeader: fuse.InHeader{NodeId: fuse.FUSE_ROOT_ID}}); st == fuse.OK {
		t.Fatal("expected FsyncDir to fail when controller is persistently unavailable")
	}
	var failedFsync []tracetest.SpanStub
	for _, span := range exporter.GetSpans() {
		if span.Name == spanFsync {
			failedFsync = append(failedFsync, span)
		}
	}
	if len(failedFsync) != 1 || failedFsync[0].Status.Code != otelcodes.Error || failedFsync[0].Status.Description == "" {
		t.Fatalf("unexpected failed fsync spans: %+v", failedFsync)
	}
}
