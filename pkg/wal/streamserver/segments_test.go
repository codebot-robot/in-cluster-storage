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

package streamserver

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	pb "github.com/gke-labs/in-cluster-storage/pkg/api/wal/v1alpha1"
	"github.com/gke-labs/in-cluster-storage/pkg/objectfs/blob"
	"github.com/gke-labs/in-cluster-storage/pkg/objectstore"
	"github.com/gke-labs/in-cluster-storage/pkg/objectstore/filesystemstorage"
	"github.com/gke-labs/in-cluster-storage/pkg/objectstore/inmemorystorage"
	"github.com/gke-labs/in-cluster-storage/pkg/wal"
	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func TestListSegmentsFromBackend(t *testing.T) {
	ctx := t.Context()
	backend := inmemorystorage.New()

	// 1. Initial list on empty backend
	segs, lastPos, err := ListSegmentsFromBackend(ctx, backend)
	if err != nil {
		t.Fatalf("ListSegmentsFromBackend on empty backend failed: %v", err)
	}
	if len(segs) != 0 {
		t.Errorf("expected 0 segments, got %d", len(segs))
	}
	if lastPos != 0 {
		t.Errorf("expected lastPos 0, got %d", lastPos)
	}

	// 2. Put segments out of order along with non-segment / invalid files
	seg2 := "streams/wal/segments/000000000501-000000001000.wal"
	seg1 := "streams/wal/segments/000000000001-000000000500.wal"
	seg3 := "streams/wal/segments/000000001001-000000001500.wal"
	invalid1 := "streams/wal/segments/not-a-segment.txt"
	invalid2 := "streams/wal/other/000000000001-000000000500.wal"

	dummyData := []byte("dummy")
	for _, k := range []string{seg2, invalid1, seg1, invalid2, seg3} {
		if _, err := backend.PutObject(ctx, "", k, blob.NewByteStreamFromBytes(dummyData)); err != nil {
			t.Fatalf("PutObject %s failed: %v", k, err)
		}
	}

	segs, lastPos, err = ListSegmentsFromBackend(ctx, backend)
	if err != nil {
		t.Fatalf("ListSegmentsFromBackend failed: %v", err)
	}
	if len(segs) != 3 {
		t.Fatalf("expected 3 segments, got %d: %+v", len(segs), segs)
	}
	if segs[0] != seg1 || segs[1] != seg2 || segs[2] != seg3 {
		t.Errorf("unexpected segment ordering: %+v", segs)
	}
	if lastPos != 1500 {
		t.Errorf("expected lastPos 1500, got %d", lastPos)
	}
}

func TestReadSegmentFromBackend(t *testing.T) {
	ctx := t.Context()
	backend := inmemorystorage.New()

	streamID := uuid.New()
	recs := []*wal.LogRecord{
		{
			Position:  1,
			StreamID:  streamID,
			StreamSeq: 1,
			Payload:   []byte("payload-1"),
		},
		{
			Position:  2,
			StreamID:  streamID,
			StreamSeq: 2,
			Payload:   []byte("payload-2"),
		},
	}
	for _, r := range recs {
		r.CRC32C = r.ComputeCRC32C()
	}

	var segBuf bytes.Buffer
	segBuf.Write(wal.DefaultSegmentHeader().Encode())
	for _, r := range recs {
		segBuf.Write(r.Encode())
	}

	segPath := "streams/wal/segments/000000000001-000000000002.wal"
	if _, err := backend.PutObject(ctx, "", segPath, blob.NewByteStreamFromBytes(segBuf.Bytes())); err != nil {
		t.Fatalf("PutObject failed: %v", err)
	}

	loadedRecs, err := ReadSegmentFromBackend(ctx, backend, segPath)
	if err != nil {
		t.Fatalf("ReadSegmentFromBackend failed: %v", err)
	}
	if len(loadedRecs) != 2 {
		t.Fatalf("expected 2 records, got %d", len(loadedRecs))
	}
	for i, r := range loadedRecs {
		if r.Position != recs[i].Position {
			t.Errorf("record %d position mismatch: got %d, want %d", i, r.Position, recs[i].Position)
		}
		if r.StreamID != recs[i].StreamID {
			t.Errorf("record %d streamID mismatch", i)
		}
		if r.StreamSeq != recs[i].StreamSeq {
			t.Errorf("record %d streamSeq mismatch: got %d, want %d", i, r.StreamSeq, recs[i].StreamSeq)
		}
		if !bytes.Equal(r.Payload, recs[i].Payload) {
			t.Errorf("record %d payload mismatch: got %q, want %q", i, string(r.Payload), string(recs[i].Payload))
		}
	}
}

func TestArchivingToFilesystemStorage(t *testing.T) {
	ctx := t.Context()
	storeDir := t.TempDir()
	dataDir := t.TempDir()

	backend, err := filesystemstorage.New(storeDir)
	if err != nil {
		t.Fatalf("failed to create filesystem backend: %v", err)
	}

	srv, stopServer := startServer(t, ctx, ServerConfig{
		Backend:       backend,
		DataDir:       dataDir,
		FlushInterval: 10 * time.Second,
		BatchMaxDelay: 1 * time.Millisecond,
	})

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to listen: %v", err)
	}

	grpcServer := grpc.NewServer()
	pb.RegisterStreamServerServer(grpcServer, srv)
	go func() {
		_ = grpcServer.Serve(listener)
	}()
	defer func() {
		grpcServer.Stop()
		_ = stopServer()
		_ = listener.Close()
	}()

	conn, err := grpc.NewClient(listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("dial failed: %v", err)
	}
	defer conn.Close()

	client := pb.NewStreamServerClient(conn)
	appendStream, err := client.Append(ctx)
	if err != nil {
		t.Fatalf("append failed: %v", err)
	}

	streamID := uuid.New()
	_ = appendStream.Send(&pb.AppendRequest{Msg: &pb.AppendRequest_Hello{Hello: &pb.Hello{StreamId: streamID[:], ClientId: []byte("test-client")}}})
	_, _ = appendStream.Recv()

	for i := uint64(1); i <= 5; i++ {
		_ = appendStream.Send(&pb.AppendRequest{
			Msg: &pb.AppendRequest_Record{
				Record: &pb.AppendRecord{
					StreamSeq: i,
					Payload:   []byte(fmt.Sprintf("data-%d", i)),
				},
			},
		})
		_, err := appendStream.Recv()
		if err != nil {
			t.Fatalf("recv ack failed: %v", err)
		}
	}

	// Flush to filesystem object storage
	flushResp, err := client.Flush(ctx, &pb.FlushRequest{})
	if err != nil {
		t.Fatalf("flush failed: %v", err)
	}
	if flushResp.LastPosition != 5 {
		t.Errorf("expected LastPosition 5, got %d", flushResp.LastPosition)
	}

	// Verify no manifest file is created
	manifestPath := filepath.Join(storeDir, "streams", "wal", "manifest.json")
	if _, err := os.Stat(manifestPath); !os.IsNotExist(err) {
		t.Fatalf("expected manifest file to NOT exist at %s, but stat returned: %v", manifestPath, err)
	}

	// Verify segment file exists in storeDir
	segPath := filepath.Join(storeDir, "streams", "wal", "segments", "000000000001-000000000005.wal")
	if _, err := os.Stat(segPath); err != nil {
		t.Fatalf("segment file does not exist at %s: %v", segPath, err)
	}

	// Tail from position 1 to verify reading archived segment from backend
	tailStream, err := client.Tail(ctx, &pb.TailRequest{FromPosition: 1})
	if err != nil {
		t.Fatalf("tail failed: %v", err)
	}

	for i := uint64(1); i <= 5; i++ {
		resp, err := tailStream.Recv()
		if err != nil {
			t.Fatalf("tail recv %d failed: %v", i, err)
		}
		if resp.GetRecord().Position != i {
			t.Errorf("expected record position %d, got %d", i, resp.GetRecord().Position)
		}
		if string(resp.GetRecord().Payload) != fmt.Sprintf("data-%d", i) {
			t.Errorf("expected payload data-%d, got %s", i, string(resp.GetRecord().Payload))
		}
	}
}

// TestTail_ShortRemoteSealedObjectFails verifies that Tail from the start of a
// stream fails with the expected error when a remote sealed object is zero
// bytes, header-only, or truncated before its named end sequence, while a
// legitimate sparse sealed object whose endpoints match its name (1, 2, 5 in
// from1-to5) still delivers all its records.
func TestTail_ShortRemoteSealedObjectFails(t *testing.T) {
	cases := []struct {
		name           string
		corrupt        func(records []*wal.LogRecord) []byte
		wantErrorParts []string
	}{
		{
			name: "zero bytes",
			corrupt: func([]*wal.LogRecord) []byte {
				return nil
			},
			wantErrorParts: []string{"failed to read segment header", "EOF"},
		},
		{
			name: "header only",
			corrupt: func([]*wal.LogRecord) []byte {
				return wal.DefaultSegmentHeader().Encode()
			},
			wantErrorParts: []string{"yielded no records for range 1..3"},
		},
		{
			name: "fewer records than named",
			corrupt: func(records []*wal.LogRecord) []byte {
				var encoded bytes.Buffer
				encoded.Write(wal.DefaultSegmentHeader().Encode())
				for _, record := range records[:len(records)-1] {
					encoded.Write(record.Encode())
				}
				return encoded.Bytes()
			},
			wantErrorParts: []string{"yielded sequence range 1..2, expected 1..3"},
		},
	}

	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			ctx := t.Context()
			backend := inmemorystorage.New()
			streamID := uuid.New()
			seedRemoteSealedStream(t, ctx, backend, streamID, 3)

			objectKey := wal.FormatStreamObjectKey(streamID, 1, 3)
			records, err := ReadSegmentFromBackend(ctx, backend, objectKey)
			if err != nil {
				t.Fatalf("ReadSegmentFromBackend(%s) failed: %v", objectKey, err)
			}

			replacement := blob.NewByteStreamFromBytes(testCase.corrupt(records))
			t.Cleanup(func() {
				if closeError := replacement.Close(); closeError != nil {
					t.Errorf("replacement.Close failed: %v", closeError)
				}
			})
			if _, err := backend.PutObject(ctx, "", objectKey, replacement); err != nil {
				t.Fatalf("PutObject(%s) failed: %v", objectKey, err)
			}

			_, address, client := dialTestServer(t, backend, t.TempDir())
			appendSequences(t, ctx, address, streamID, 3, 3, 4)

			tailStream, err := client.Tail(ctx, &pb.TailRequest{StreamId: streamID[:]})
			if err != nil {
				t.Fatalf("Tail setup failed: %v", err)
			}
			tailMessage, err := tailStream.Recv()
			if err == nil {
				t.Fatalf("expected Tail to fail on short remote sealed object, got record seq %d",
					tailMessage.GetRecord().GetStreamSeq())
			}
			for _, wantPart := range testCase.wantErrorParts {
				if !strings.Contains(err.Error(), wantPart) {
					t.Fatalf("Tail error = %q, want substring %q", err.Error(), wantPart)
				}
			}
		})
	}

	t.Run("sparse sealed object succeeds", func(t *testing.T) {
		ctx := t.Context()
		backend := inmemorystorage.New()
		streamID := uuid.New()

		var encoded bytes.Buffer
		encoded.Write(wal.DefaultSegmentHeader().Encode())
		for index, sequence := range []uint64{1, 2, 5} {
			record := &wal.LogRecord{
				Position:  uint64(index + 1),
				StreamID:  streamID,
				StreamSeq: sequence,
				Payload:   fmt.Appendf(nil, "record-%d", sequence),
			}
			record.CRC32C = record.ComputeCRC32C()
			encoded.Write(record.Encode())
		}

		sparseKey := wal.FormatStreamObjectKey(streamID, 1, 5)
		sparseStream := blob.NewByteStreamFromBytes(encoded.Bytes())
		t.Cleanup(func() {
			if closeError := sparseStream.Close(); closeError != nil {
				t.Errorf("sparseStream.Close failed: %v", closeError)
			}
		})
		if _, err := backend.PutObject(ctx, "", sparseKey, sparseStream); err != nil {
			t.Fatalf("PutObject(%s) failed: %v", sparseKey, err)
		}

		_, _, client := dialTestServer(t, backend, t.TempDir())
		tailCtx, cancelTail := context.WithCancel(ctx)
		t.Cleanup(cancelTail)
		tailStream, err := client.Tail(tailCtx, &pb.TailRequest{StreamId: streamID[:]})
		if err != nil {
			t.Fatalf("Tail setup failed: %v", err)
		}
		assertTailSequences(t, tailStream, 1, 2, 5)
	})
}

type recordingSegmentBackend struct {
	objectstore.Backend
	failSegmentPuts    atomic.Bool
	failSegmentDeletes atomic.Bool

	mu          sync.Mutex
	putKeys     []string
	putPayloads map[string][][]byte
}

func newRecordingSegmentBackend() *recordingSegmentBackend {
	return &recordingSegmentBackend{
		Backend:     inmemorystorage.New(),
		putPayloads: make(map[string][][]byte),
	}
}

func (b *recordingSegmentBackend) PutObject(ctx context.Context, bucket, key string, data blob.ByteStream) (objectstore.ObjectVersion, error) {
	if strings.HasPrefix(key, SegmentsPrefix) {
		raw, err := io.ReadAll(data)
		if err != nil {
			return objectstore.ObjectVersion{}, err
		}
		b.mu.Lock()
		b.putKeys = append(b.putKeys, key)
		b.putPayloads[key] = append(b.putPayloads[key], raw)
		b.mu.Unlock()
		if b.failSegmentPuts.Load() {
			return objectstore.ObjectVersion{}, fmt.Errorf("injected put failure: %w", objectstore.ErrUnavailable)
		}
		stream := blob.NewByteStreamFromBytes(raw)
		defer stream.Close()
		return b.Backend.PutObject(ctx, bucket, key, stream)
	}
	return b.Backend.PutObject(ctx, bucket, key, data)
}

func (b *recordingSegmentBackend) DeleteObject(ctx context.Context, bucket, key string) error {
	if strings.HasPrefix(key, SegmentsPrefix) && b.failSegmentDeletes.Load() {
		return errors.New("injected delete failure")
	}
	return b.Backend.DeleteObject(ctx, bucket, key)
}

func TestLocalSegmentMatchesUploadedObjectAndGCDeletesBoth(t *testing.T) {
	ctx := t.Context()
	backend := newRecordingSegmentBackend()
	dataDir := t.TempDir()

	srv := runServer(t, ctx, ServerConfig{
		Backend:       backend,
		DataDir:       dataDir,
		FlushInterval: time.Hour,
		BatchMaxDelay: 1 * time.Millisecond,
	})

	streamID := uuid.New()
	for i := uint64(1); i <= 4; i++ {
		appendDirectRecord(t, srv, streamID, i, fmt.Appendf(nil, "batch1-%d", i))
	}
	if _, err := srv.Flush(ctx, &pb.FlushRequest{}); err != nil {
		t.Fatalf("first flush failed: %v", err)
	}

	for i := uint64(5); i <= 7; i++ {
		appendDirectRecord(t, srv, streamID, i, fmt.Appendf(nil, "batch2-%d", i))
	}
	if _, err := srv.Flush(ctx, &pb.FlushRequest{}); err != nil {
		t.Fatalf("second flush failed: %v", err)
	}

	// Both closed local files must exist under <data-dir>/segments/ and be byte-identical to their objects.
	for _, r := range [][2]uint64{{1, 4}, {5, 7}} {
		name := wal.FormatSegmentFileName(r[0], r[1])
		localPath := filepath.Join(dataDir, "segments", name)
		localBytes, err := os.ReadFile(localPath)
		if err != nil {
			t.Fatalf("failed reading local segment %s: %v", localPath, err)
		}

		objKey := SegmentsPrefix + name
		var objBuf bytes.Buffer
		if _, err := backend.GetObject(ctx, "", objKey, 0, 0, &objBuf); err != nil {
			t.Fatalf("failed fetching object %s: %v", objKey, err)
		}
		if !bytes.Equal(localBytes, objBuf.Bytes()) {
			t.Fatalf("segment %s local bytes (%d) != object bytes (%d)", name, len(localBytes), objBuf.Len())
		}
	}

	// Inject DeleteObject failure: checkSegmentGC deletes local files first, then fails object delete
	// and retains segmentReqs so a subsequent retry deletes the objects cleanly.
	backend.failSegmentDeletes.Store(true)
	if err := srv.SealStream(ctx, streamID); err != nil {
		t.Fatalf("SealStream failed: %v", err)
	}
	// Local files were deleted on the GC attempt triggered by SealStream, while objects still exist.
	for _, r := range [][2]uint64{{1, 4}, {5, 7}} {
		name := wal.FormatSegmentFileName(r[0], r[1])
		localPath := filepath.Join(dataDir, "segments", name)
		if _, err := os.Stat(localPath); !os.IsNotExist(err) {
			t.Fatalf("expected local segment %s to be deleted during GC attempt, stat err = %v", localPath, err)
		}
		objKey := SegmentsPrefix + name
		if _, err := backend.GetObject(ctx, "", objKey, 0, 0, io.Discard); err != nil {
			t.Fatalf("expected object %s to remain while DeleteObject fails: %v", objKey, err)
		}
	}

	// Clear DeleteObject failure and retry GC: objects must now be deleted too.
	backend.failSegmentDeletes.Store(false)
	deleted, err := srv.streamStore.CheckSegmentGC(ctx)
	if err != nil {
		t.Fatalf("retry CheckSegmentGC failed: %v", err)
	}
	if len(deleted) != 2 {
		t.Fatalf("expected 2 segments deleted on retry GC, got %v", deleted)
	}
	for _, r := range [][2]uint64{{1, 4}, {5, 7}} {
		objKey := SegmentsPrefix + wal.FormatSegmentFileName(r[0], r[1])
		if _, err := backend.GetObject(ctx, "", objKey, 0, 0, io.Discard); err == nil {
			t.Fatalf("expected object %s to be deleted after retry GC", objKey)
		}
	}
}

func TestFlushRetry_IdempotentClosedSegmentAndNextActive(t *testing.T) {
	ctx := t.Context()
	backend := newRecordingSegmentBackend()
	dataDir := t.TempDir()

	srv := runServer(t, ctx, ServerConfig{
		Backend:       backend,
		DataDir:       dataDir,
		FlushInterval: time.Hour,
		BatchMaxDelay: 1 * time.Millisecond,
	})

	streamID := uuid.New()
	appendDirectRecord(t, srv, streamID, 1, []byte("rec-1"))
	appendDirectRecord(t, srv, streamID, 2, []byte("rec-2"))

	// Outage: first flush rolls 1..2 and fails PutObject.
	backend.failSegmentPuts.Store(true)
	if _, err := srv.Flush(ctx, &pb.FlushRequest{}); err == nil {
		t.Fatalf("expected first flush to fail during outage")
	}

	seg1Name := wal.FormatSegmentFileName(1, 2)
	seg1Key := SegmentsPrefix + seg1Name
	seg1LocalPath := filepath.Join(dataDir, "segments", seg1Name)
	seg1Bytes, err := os.ReadFile(seg1LocalPath)
	if err != nil {
		t.Fatalf("expected rolled closed segment %s on disk after failed flush: %v", seg1LocalPath, err)
	}

	// While outage continues, append records 3..4 (must go to a new active file).
	appendDirectRecord(t, srv, streamID, 3, []byte("rec-3"))
	appendDirectRecord(t, srv, streamID, 4, []byte("rec-4"))

	// Second flush while still failing must retry the EXACT same seg1 name and bytes
	// without prematurely rolling records 3..4.
	if _, err := srv.Flush(ctx, &pb.FlushRequest{}); err == nil {
		t.Fatalf("expected second flush to fail during outage")
	}
	seg2Name := wal.FormatSegmentFileName(3, 4)
	seg2LocalPath := filepath.Join(dataDir, "segments", seg2Name)
	if _, err := os.Stat(seg2LocalPath); !os.IsNotExist(err) {
		t.Fatalf("expected records 3..4 to stay in active file while %s upload is failing, stat err = %v", seg1Name, err)
	}

	// Recover backend and flush: must upload 1..2 (identical bytes) and then roll & upload 3..4.
	backend.failSegmentPuts.Store(false)
	resp, err := srv.Flush(ctx, &pb.FlushRequest{})
	if err != nil {
		t.Fatalf("recovery flush failed: %v", err)
	}
	if resp.LastPosition != 4 || srv.LastFlushedPosition() != 4 {
		t.Fatalf("expected LastPosition=4 LastFlushedPosition=4, got %d / %d", resp.LastPosition, srv.LastFlushedPosition())
	}

	seg2Key := SegmentsPrefix + seg2Name
	backend.mu.Lock()
	putKeys := append([]string(nil), backend.putKeys...)
	seg1Attempts := backend.putPayloads[seg1Key]
	seg2Attempts := backend.putPayloads[seg2Key]
	backend.mu.Unlock()

	wantKeys := []string{seg1Key, seg1Key, seg1Key, seg2Key}
	if len(putKeys) != len(wantKeys) {
		t.Fatalf("PutObject keys = %v, want %v", putKeys, wantKeys)
	}
	for i := range wantKeys {
		if putKeys[i] != wantKeys[i] {
			t.Fatalf("PutObject key[%d] = %s, want %s (all=%v)", i, putKeys[i], wantKeys[i], putKeys)
		}
	}
	for i, attempt := range seg1Attempts {
		if !bytes.Equal(attempt, seg1Bytes) {
			t.Fatalf("seg1 upload attempt %d bytes differed from closed local file", i)
		}
	}
	seg2Bytes, err := os.ReadFile(seg2LocalPath)
	if err != nil {
		t.Fatalf("failed reading closed segment %s: %v", seg2LocalPath, err)
	}
	if len(seg2Attempts) != 1 || !bytes.Equal(seg2Attempts[0], seg2Bytes) {
		t.Fatalf("seg2 uploaded bytes did not match closed local file")
	}
}

func TestStartupRecovery_UploadsClosedAndUnrolledLocalSegmentsWithoutReuploading(t *testing.T) {
	ctx := t.Context()
	backend := newRecordingSegmentBackend()
	dataDir := t.TempDir()
	segmentsDir := filepath.Join(dataDir, "segments")
	if err := os.MkdirAll(segmentsDir, 0755); err != nil {
		t.Fatalf("MkdirAll failed: %v", err)
	}

	streamID := uuid.New()
	encodeSegment := func(positions ...uint64) []byte {
		var buf bytes.Buffer
		buf.Write(wal.DefaultSegmentHeader().Encode())
		for _, pos := range positions {
			rec := &wal.LogRecord{
				Position:  pos,
				StreamID:  streamID,
				StreamSeq: pos,
				Payload:   fmt.Appendf(nil, "payload-%d", pos),
			}
			buf.Write(rec.Encode())
		}
		return buf.Bytes()
	}

	// 1. Closed segment 1..2 already uploaded in backend and present locally.
	seg1Bytes := encodeSegment(1, 2)
	seg1Name := wal.FormatSegmentFileName(1, 2)
	seg1Key := SegmentsPrefix + seg1Name
	if err := os.WriteFile(filepath.Join(segmentsDir, seg1Name), seg1Bytes, 0644); err != nil {
		t.Fatalf("write seg1: %v", err)
	}
	if _, err := backend.Backend.PutObject(ctx, "", seg1Key, blob.NewByteStreamFromBytes(seg1Bytes)); err != nil {
		t.Fatalf("seed seg1 in backend: %v", err)
	}

	// 2. Closed segment 3..4 on disk, not yet uploaded.
	seg2Bytes := encodeSegment(3, 4)
	seg2Name := wal.FormatSegmentFileName(3, 4)
	seg2Key := SegmentsPrefix + seg2Name
	if err := os.WriteFile(filepath.Join(segmentsDir, seg2Name), seg2Bytes, 0644); err != nil {
		t.Fatalf("write seg2: %v", err)
	}

	// 3. Un-rolled active segment 5..6 on disk, not yet uploaded.
	seg3Bytes := encodeSegment(5, 6)
	openName := "log-0000000000000000005.wal"
	seg3Name := wal.FormatSegmentFileName(5, 6)
	seg3Key := SegmentsPrefix + seg3Name
	if err := os.WriteFile(filepath.Join(segmentsDir, openName), seg3Bytes, 0644); err != nil {
		t.Fatalf("write open seg3: %v", err)
	}

	srv := runServer(t, ctx, ServerConfig{
		Backend:       backend,
		DataDir:       dataDir,
		FlushInterval: time.Hour,
		BatchMaxDelay: 1 * time.Millisecond,
	})

	if srv.LastPosition() != 6 || srv.LastFlushedPosition() != 6 {
		t.Fatalf("expected LastPosition=6 LastFlushedPosition=6, got %d / %d", srv.LastPosition(), srv.LastFlushedPosition())
	}

	// Un-rolled file must have been renamed to closed seg3Name.
	if _, err := os.Stat(filepath.Join(segmentsDir, openName)); !os.IsNotExist(err) {
		t.Fatalf("expected un-rolled %s to be renamed on startup, stat err = %v", openName, err)
	}
	if _, err := os.Stat(filepath.Join(segmentsDir, seg3Name)); err != nil {
		t.Fatalf("expected closed %s on disk after startup: %v", seg3Name, err)
	}

	// Only seg2 and seg3 should have been uploaded (never re-uploading seg1).
	backend.mu.Lock()
	putKeys := append([]string(nil), backend.putKeys...)
	backend.mu.Unlock()
	if len(putKeys) != 2 || putKeys[0] != seg2Key || putKeys[1] != seg3Key {
		t.Fatalf("startup PutObject keys = %v, want [%s %s]", putKeys, seg2Key, seg3Key)
	}

	for key, want := range map[string][]byte{seg1Key: seg1Bytes, seg2Key: seg2Bytes, seg3Key: seg3Bytes} {
		var got bytes.Buffer
		if _, err := backend.GetObject(ctx, "", key, 0, 0, &got); err != nil {
			t.Fatalf("GetObject(%s) failed: %v", key, err)
		}
		if !bytes.Equal(got.Bytes(), want) {
			t.Fatalf("object %s bytes mismatch", key)
		}
	}
}

func encodeTestSegment(streamID uuid.UUID, positions ...uint64) []byte {
	var buffer bytes.Buffer
	buffer.Write(wal.DefaultSegmentHeader().Encode())
	for _, position := range positions {
		record := &wal.LogRecord{
			Position:  position,
			StreamID:  streamID,
			StreamSeq: position,
			Payload:   fmt.Appendf(nil, "payload-%d", position),
		}
		buffer.Write(record.Encode())
	}
	return buffer.Bytes()
}

func TestStartupRecovery_WarmAndColdRestart(t *testing.T) {
	ctx := t.Context()
	backend := inmemorystorage.New()
	warmDirectory := t.TempDir()
	streamID := uuid.New()

	firstServer, stopFirst := startServer(t, ctx, ServerConfig{
		Backend:       backend,
		DataDir:       warmDirectory,
		FlushInterval: time.Hour,
		BatchMaxDelay: 1 * time.Millisecond,
	})
	for sequence := uint64(1); sequence <= 3; sequence++ {
		appendDirectRecord(t, firstServer, streamID, sequence, fmt.Appendf(nil, "record-%d", sequence))
	}
	if _, err := firstServer.Flush(ctx, &pb.FlushRequest{}); err != nil {
		t.Fatalf("first Flush failed: %v", err)
	}
	for sequence := uint64(4); sequence <= 6; sequence++ {
		appendDirectRecord(t, firstServer, streamID, sequence, fmt.Appendf(nil, "record-%d", sequence))
	}
	if _, err := firstServer.Flush(ctx, &pb.FlushRequest{}); err != nil {
		t.Fatalf("second Flush failed: %v", err)
	}
	if err := stopFirst(); err != nil {
		t.Fatalf("stop first server failed: %v", err)
	}

	assertRecovered := func(t *testing.T, server *Server) {
		t.Helper()
		if server.LastPosition() != 6 || server.LastFlushedPosition() != 6 {
			t.Fatalf("positions = (last=%d, flushed=%d), want (6, 6)", server.LastPosition(), server.LastFlushedPosition())
		}
		witnessSeq, flushedSeq := streamWatermarks(t, ctx, server, streamID)
		if witnessSeq != 6 || flushedSeq != 6 {
			t.Fatalf("watermarks = (witness=%d, flushed=%d), want (6, 6)", witnessSeq, flushedSeq)
		}
		var records []*wal.LogRecord
		if err := server.localStore.ReadFrom(1, func(record *wal.LogRecord) error {
			records = append(records, record)
			return nil
		}); err != nil {
			t.Fatalf("localStore.ReadFrom(1) failed: %v", err)
		}
		if len(records) != 6 {
			t.Fatalf("localStore record count = %d, want 6", len(records))
		}
		for i, record := range records {
			want := uint64(i + 1)
			if record.Position != want || record.StreamSeq != want {
				t.Fatalf("record[%d] = (pos=%d, seq=%d), want (%d, %d)", i, record.Position, record.StreamSeq, want, want)
			}
		}
	}

	// Warm restart with local segments intact must perform 0 segment GETs.
	warmBackend := &countingSegmentBackend{Backend: backend}
	warmServer := runServer(t, ctx, ServerConfig{
		Backend:       warmBackend,
		DataDir:       warmDirectory,
		FlushInterval: time.Hour,
		BatchMaxDelay: 1 * time.Millisecond,
	})
	if got := warmBackend.readSegmentCalls.Load(); got != 0 {
		t.Fatalf("warm restart segment GetObject count = %d, want 0", got)
	}
	assertRecovered(t, warmServer)

	// Cold restart with empty local segments directory downloads both uncovered segments.
	coldBackend := &countingSegmentBackend{Backend: backend}
	coldServer := runServer(t, ctx, ServerConfig{
		Backend:       coldBackend,
		DataDir:       t.TempDir(),
		FlushInterval: time.Hour,
		BatchMaxDelay: 1 * time.Millisecond,
	})
	if got := coldBackend.readSegmentCalls.Load(); got != 2 {
		t.Fatalf("cold restart segment GetObject count = %d, want 2", got)
	}
	assertRecovered(t, coldServer)
}

func TestStartupRecovery_RepairsMissingWrongSizeAndSameSizeCorruptSegments(t *testing.T) {
	streamID := uuid.New()
	firstBytes := encodeTestSegment(streamID, 1, 2)
	secondBytes := encodeTestSegment(streamID, 3, 4)
	firstName := wal.FormatSegmentFileName(1, 2)
	secondName := wal.FormatSegmentFileName(3, 4)
	firstKey := SegmentsPrefix + firstName
	secondKey := SegmentsPrefix + secondName

	seedBackendAndDisk := func(t *testing.T) (*countingSegmentBackend, string, string) {
		t.Helper()
		ctx := t.Context()
		baseBackend := inmemorystorage.New()
		for key, content := range map[string][]byte{firstKey: firstBytes, secondKey: secondBytes} {
			if _, err := baseBackend.PutObject(ctx, "", key, blob.NewByteStreamFromBytes(content)); err != nil {
				t.Fatalf("PutObject(%s) failed: %v", key, err)
			}
		}
		dataDirectory := t.TempDir()
		segmentsDirectory := filepath.Join(dataDirectory, "segments")
		if err := os.MkdirAll(segmentsDirectory, 0755); err != nil {
			t.Fatalf("MkdirAll failed: %v", err)
		}
		for name, content := range map[string][]byte{firstName: firstBytes, secondName: secondBytes} {
			if err := os.WriteFile(filepath.Join(segmentsDirectory, name), content, 0644); err != nil {
				t.Fatalf("WriteFile(%s) failed: %v", name, err)
			}
		}
		return &countingSegmentBackend{Backend: baseBackend}, dataDirectory, segmentsDirectory
	}

	repairCases := []struct {
		name   string
		damage func(t *testing.T, targetPath string)
	}{
		{
			name: "missing local copy",
			damage: func(t *testing.T, targetPath string) {
				if err := os.Remove(targetPath); err != nil {
					t.Fatalf("Remove failed: %v", err)
				}
			},
		},
		{
			name: "truncated wrong-size local copy",
			damage: func(t *testing.T, targetPath string) {
				if err := os.WriteFile(targetPath, secondBytes[:len(secondBytes)/2], 0644); err != nil {
					t.Fatalf("WriteFile truncated failed: %v", err)
				}
			},
		},
		{
			name: "same-size corrupt local copy",
			damage: func(t *testing.T, targetPath string) {
				corrupted := append([]byte(nil), secondBytes...)
				corrupted[len(corrupted)-1] ^= 0xFF
				if err := os.WriteFile(targetPath, corrupted, 0644); err != nil {
					t.Fatalf("WriteFile corrupt failed: %v", err)
				}
			},
		},
	}

	for _, testCase := range repairCases {
		t.Run(testCase.name, func(t *testing.T) {
			ctx := t.Context()
			backend, dataDirectory, segmentsDirectory := seedBackendAndDisk(t)
			targetPath := filepath.Join(segmentsDirectory, secondName)
			testCase.damage(t, targetPath)

			server := runServer(t, ctx, ServerConfig{
				Backend:       backend,
				DataDir:       dataDirectory,
				FlushInterval: time.Hour,
				BatchMaxDelay: 1 * time.Millisecond,
			})
			if got := backend.readSegmentCalls.Load(); got != 1 {
				t.Fatalf("segment GetObject count = %d, want 1", got)
			}
			if server.LastPosition() != 4 || server.LastFlushedPosition() != 4 {
				t.Fatalf("positions = (last=%d, flushed=%d), want (4, 4)", server.LastPosition(), server.LastFlushedPosition())
			}
			witnessSeq, flushedSeq := streamWatermarks(t, ctx, server, streamID)
			if witnessSeq != 4 || flushedSeq != 4 {
				t.Fatalf("watermarks = (witness=%d, flushed=%d), want (4, 4)", witnessSeq, flushedSeq)
			}
			restored, err := os.ReadFile(targetPath)
			if err != nil {
				t.Fatalf("ReadFile restored segment failed: %v", err)
			}
			if !bytes.Equal(restored, secondBytes) {
				t.Fatalf("restored local segment bytes do not match backend")
			}
		})
	}

	t.Run("zero-byte backend object fails startup", func(t *testing.T) {
		ctx := t.Context()
		backend := inmemorystorage.New()
		if _, err := backend.PutObject(ctx, "", firstKey, blob.NewByteStreamFromBytes(nil)); err != nil {
			t.Fatalf("PutObject failed: %v", err)
		}
		if _, err := NewServer(ctx, ServerConfig{Backend: backend, DataDir: t.TempDir()}); err == nil {
			t.Fatalf("expected startup failure for zero-byte backend object")
		}
	})

	t.Run("corrupt backend object fails startup even with matching local size", func(t *testing.T) {
		ctx := t.Context()
		corrupted := append([]byte(nil), firstBytes...)
		corrupted[len(corrupted)-1] ^= 0xFF
		backend := &countingSegmentBackend{Backend: inmemorystorage.New()}
		if _, err := backend.PutObject(ctx, "", firstKey, blob.NewByteStreamFromBytes(corrupted)); err != nil {
			t.Fatalf("PutObject failed: %v", err)
		}
		dataDirectory := t.TempDir()
		segmentsDirectory := filepath.Join(dataDirectory, "segments")
		if err := os.MkdirAll(segmentsDirectory, 0755); err != nil {
			t.Fatalf("MkdirAll failed: %v", err)
		}
		if err := os.WriteFile(filepath.Join(segmentsDirectory, firstName), corrupted, 0644); err != nil {
			t.Fatalf("WriteFile failed: %v", err)
		}
		if _, err := NewServer(ctx, ServerConfig{Backend: backend, DataDir: dataDirectory}); err == nil {
			t.Fatalf("expected startup failure for corrupt backend object")
		}
		if got := backend.readSegmentCalls.Load(); got != 1 {
			t.Fatalf("corrupt backend segment GetObject count = %d, want 1", got)
		}
	})

	t.Run("corrupt local-only closed segment fails startup loudly", func(t *testing.T) {
		ctx := t.Context()
		backend := &countingSegmentBackend{Backend: inmemorystorage.New()}
		dataDirectory := t.TempDir()
		segmentsDirectory := filepath.Join(dataDirectory, "segments")
		if err := os.MkdirAll(segmentsDirectory, 0755); err != nil {
			t.Fatalf("MkdirAll failed: %v", err)
		}
		corrupted := append([]byte(nil), firstBytes...)
		corrupted[len(corrupted)-1] ^= 0xFF
		if err := os.WriteFile(filepath.Join(segmentsDirectory, firstName), corrupted, 0644); err != nil {
			t.Fatalf("WriteFile failed: %v", err)
		}
		if _, err := NewServer(ctx, ServerConfig{Backend: backend, DataDir: dataDirectory}); err == nil {
			t.Fatalf("expected startup failure for corrupt local-only closed segment")
		}
		if got := backend.readSegmentCalls.Load(); got != 0 {
			t.Fatalf("local-only corrupt segment GetObject count = %d, want 0", got)
		}
	})
}

func TestStartupRecovery_DeletesCoveredLocalSegmentsWithoutDownloading(t *testing.T) {
	ctx := t.Context()
	backend := &countingSegmentBackend{Backend: inmemorystorage.New()}
	dataDirectory := t.TempDir()
	segmentsDirectory := filepath.Join(dataDirectory, "segments")
	if err := os.MkdirAll(segmentsDirectory, 0755); err != nil {
		t.Fatalf("MkdirAll failed: %v", err)
	}

	streamID := uuid.New()
	segments := []struct {
		name  string
		bytes []byte
	}{
		{wal.FormatSegmentFileName(1, 2), encodeTestSegment(streamID, 1, 2)},
		{wal.FormatSegmentFileName(3, 4), encodeTestSegment(streamID, 3, 4)},
		{wal.FormatSegmentFileName(5, 6), encodeTestSegment(streamID, 5, 6)},
	}
	for _, segment := range segments {
		if _, err := backend.PutObject(ctx, "", SegmentsPrefix+segment.name, blob.NewByteStreamFromBytes(segment.bytes)); err != nil {
			t.Fatalf("PutObject(%s) failed: %v", segment.name, err)
		}
		if err := os.WriteFile(filepath.Join(segmentsDirectory, segment.name), segment.bytes, 0644); err != nil {
			t.Fatalf("WriteFile(%s) failed: %v", segment.name, err)
		}
	}

	coverageData, err := json.Marshal(StreamCoverage{CoveredPos: 4})
	if err != nil {
		t.Fatalf("Marshal coverage failed: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dataDirectory, "coverage.json"), coverageData, 0644); err != nil {
		t.Fatalf("WriteFile coverage.json failed: %v", err)
	}

	server := runServer(t, ctx, ServerConfig{
		Backend:       backend,
		DataDir:       dataDirectory,
		FlushInterval: time.Hour,
		BatchMaxDelay: 1 * time.Millisecond,
	})

	if got := backend.readSegmentCalls.Load(); got != 0 {
		t.Fatalf("segment GetObject count = %d, want 0", got)
	}
	for _, coveredName := range []string{segments[0].name, segments[1].name} {
		if _, statErr := os.Stat(filepath.Join(segmentsDirectory, coveredName)); !os.IsNotExist(statErr) {
			t.Fatalf("expected covered local segment %s to be deleted, stat err = %v", coveredName, statErr)
		}
	}
	if _, statErr := os.Stat(filepath.Join(segmentsDirectory, segments[2].name)); statErr != nil {
		t.Fatalf("expected uncovered local segment %s to remain: %v", segments[2].name, statErr)
	}
	if server.LastPosition() != 6 || server.LastFlushedPosition() != 6 {
		t.Fatalf("positions = (last=%d, flushed=%d), want (6, 6)", server.LastPosition(), server.LastFlushedPosition())
	}
	witnessSeq, flushedSeq := streamWatermarks(t, ctx, server, streamID)
	if witnessSeq != 6 || flushedSeq != 6 {
		t.Fatalf("watermarks = (witness=%d, flushed=%d), want (6, 6)", witnessSeq, flushedSeq)
	}
}

func TestStartupRecovery_GCsCoveredBackendSegments(t *testing.T) {
	streamID := uuid.New()
	firstName := wal.FormatSegmentFileName(1, 2)
	secondName := wal.FormatSegmentFileName(3, 4)
	thirdName := wal.FormatSegmentFileName(5, 6)
	firstBytes := encodeTestSegment(streamID, 1, 2)
	secondBytes := encodeTestSegment(streamID, 3, 4)
	thirdBytes := encodeTestSegment(streamID, 5, 6)

	type seededSegment struct {
		name         string
		bytes        []byte
		writeLocally bool
	}

	setupRestart := func(t *testing.T, coveredPosition uint64, segments []seededSegment) (*recordingSegmentBackend, *countingSegmentBackend, string, string) {
		t.Helper()
		ctx := t.Context()
		recordingBackend := newRecordingSegmentBackend()
		backend := &countingSegmentBackend{Backend: recordingBackend}
		dataDirectory := t.TempDir()
		segmentsDirectory := filepath.Join(dataDirectory, "segments")
		if err := os.MkdirAll(segmentsDirectory, 0755); err != nil {
			t.Fatalf("MkdirAll failed: %v", err)
		}
		for _, segment := range segments {
			if _, err := recordingBackend.Backend.PutObject(ctx, "", SegmentsPrefix+segment.name, blob.NewByteStreamFromBytes(segment.bytes)); err != nil {
				t.Fatalf("PutObject(%s) failed: %v", segment.name, err)
			}
			if segment.writeLocally {
				if err := os.WriteFile(filepath.Join(segmentsDirectory, segment.name), segment.bytes, 0644); err != nil {
					t.Fatalf("WriteFile(%s) failed: %v", segment.name, err)
				}
			}
		}
		coverageData, err := json.Marshal(StreamCoverage{CoveredPos: coveredPosition})
		if err != nil {
			t.Fatalf("Marshal coverage failed: %v", err)
		}
		if err := os.WriteFile(filepath.Join(dataDirectory, "coverage.json"), coverageData, 0644); err != nil {
			t.Fatalf("WriteFile coverage.json failed: %v", err)
		}
		return recordingBackend, backend, dataDirectory, segmentsDirectory
	}

	t.Run("deletes covered local and backend segments at startup", func(t *testing.T) {
		ctx := t.Context()
		// Seed covered 1..2 locally and in backend, covered 3..4 in backend only, and uncovered 5..6 in both.
		recordingBackend, backend, dataDirectory, segmentsDirectory := setupRestart(t, 4, []seededSegment{
			{firstName, firstBytes, true},
			{secondName, secondBytes, false},
			{thirdName, thirdBytes, true},
		})

		server := runServer(t, ctx, ServerConfig{
			Backend:       backend,
			DataDir:       dataDirectory,
			FlushInterval: time.Hour,
			BatchMaxDelay: 1 * time.Millisecond,
		})

		if got := backend.readSegmentCalls.Load(); got != 0 {
			t.Fatalf("segment GetObject count = %d, want 0", got)
		}
		if _, err := os.Stat(filepath.Join(segmentsDirectory, firstName)); !os.IsNotExist(err) {
			t.Fatalf("expected covered local segment %s to be deleted, stat err = %v", firstName, err)
		}
		for _, coveredName := range []string{firstName, secondName} {
			objectKey := SegmentsPrefix + coveredName
			if _, err := recordingBackend.Backend.GetObject(ctx, "", objectKey, 0, 0, io.Discard); err == nil {
				t.Fatalf("expected covered backend segment %s to be deleted at startup", objectKey)
			}
		}
		if _, err := os.Stat(filepath.Join(segmentsDirectory, thirdName)); err != nil {
			t.Fatalf("expected uncovered local segment %s to remain: %v", thirdName, err)
		}
		if _, err := recordingBackend.Backend.GetObject(ctx, "", SegmentsPrefix+thirdName, 0, 0, io.Discard); err != nil {
			t.Fatalf("expected uncovered backend segment %s to remain: %v", thirdName, err)
		}
		if deleted, err := server.streamStore.CheckSegmentGC(ctx); err != nil || len(deleted) != 0 {
			t.Fatalf("subsequent CheckSegmentGC = (%v, %v), want (empty, nil)", deleted, err)
		}
	})

	t.Run("retries covered backend segment after transient delete failure", func(t *testing.T) {
		ctx := t.Context()
		recordingBackend, backend, dataDirectory, segmentsDirectory := setupRestart(t, 2, []seededSegment{
			{firstName, firstBytes, true},
			{secondName, secondBytes, true},
		})

		recordingBackend.failSegmentDeletes.Store(true)
		server := runServer(t, ctx, ServerConfig{
			Backend:       backend,
			DataDir:       dataDirectory,
			FlushInterval: time.Hour,
			BatchMaxDelay: 1 * time.Millisecond,
		})

		if got := backend.readSegmentCalls.Load(); got != 0 {
			t.Fatalf("segment GetObject count = %d, want 0", got)
		}
		if _, err := os.Stat(filepath.Join(segmentsDirectory, firstName)); !os.IsNotExist(err) {
			t.Fatalf("expected covered local segment %s to be deleted, stat err = %v", firstName, err)
		}
		coveredKey := SegmentsPrefix + firstName
		if _, err := recordingBackend.Backend.GetObject(ctx, "", coveredKey, 0, 0, io.Discard); err != nil {
			t.Fatalf("expected covered backend segment %s to remain while DeleteObject fails: %v", coveredKey, err)
		}

		recordingBackend.failSegmentDeletes.Store(false)
		deleted, err := server.streamStore.CheckSegmentGC(ctx)
		if err != nil {
			t.Fatalf("retry CheckSegmentGC failed: %v", err)
		}
		if len(deleted) != 1 || deleted[0] != coveredKey {
			t.Fatalf("retry CheckSegmentGC deleted = %v, want [%s]", deleted, coveredKey)
		}
		if _, err := recordingBackend.Backend.GetObject(ctx, "", coveredKey, 0, 0, io.Discard); err == nil {
			t.Fatalf("expected covered backend segment %s to be deleted on retry", coveredKey)
		}
		if _, err := recordingBackend.Backend.GetObject(ctx, "", SegmentsPrefix+secondName, 0, 0, io.Discard); err != nil {
			t.Fatalf("expected uncovered backend segment %s to remain: %v", secondName, err)
		}
		if deleted, err := server.streamStore.CheckSegmentGC(ctx); err != nil || len(deleted) != 0 {
			t.Fatalf("post-retry CheckSegmentGC = (%v, %v), want (empty, nil)", deleted, err)
		}
	})
}

type countingGetBackend struct {
	objectstore.Backend
	getCalls atomic.Int64
}

func (b *countingGetBackend) GetObject(ctx context.Context, volumeID, key string, offset, length int64, writer io.Writer) (objectstore.ObjectVersion, error) {
	b.getCalls.Add(1)
	return b.Backend.GetObject(ctx, volumeID, key, offset, length, writer)
}

func TestUnfilteredTail_ReadsLocalSegmentsOnly(t *testing.T) {
	ctx := t.Context()
	backend := &countingGetBackend{Backend: inmemorystorage.New()}
	server, address, cleanup := startTestServer(t, backend, t.TempDir())
	defer cleanup()

	connection, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("dial failed: %v", err)
	}
	defer func() {
		if err := connection.Close(); err != nil {
			t.Errorf("close connection failed: %v", err)
		}
	}()
	client := pb.NewStreamServerClient(connection)

	streamID := uuid.New()
	for sequence := uint64(1); sequence <= 3; sequence++ {
		appendDirectRecord(t, server, streamID, sequence, fmt.Appendf(nil, "record-%d", sequence))
	}
	if _, err := server.Flush(ctx, &pb.FlushRequest{}); err != nil {
		t.Fatalf("first Flush failed: %v", err)
	}
	for sequence := uint64(4); sequence <= 6; sequence++ {
		appendDirectRecord(t, server, streamID, sequence, fmt.Appendf(nil, "record-%d", sequence))
	}
	if _, err := server.Flush(ctx, &pb.FlushRequest{}); err != nil {
		t.Fatalf("second Flush failed: %v", err)
	}
	for sequence := uint64(7); sequence <= 8; sequence++ {
		appendDirectRecord(t, server, streamID, sequence, fmt.Appendf(nil, "record-%d", sequence))
	}

	tailCtx, cancelTail := context.WithCancel(ctx)
	defer cancelTail()

	tailStream, err := client.Tail(tailCtx, &pb.TailRequest{FromPosition: 1})
	if err != nil {
		t.Fatalf("Tail failed: %v", err)
	}

	for wantPosition := uint64(1); wantPosition <= 8; wantPosition++ {
		response, err := tailStream.Recv()
		if err != nil {
			t.Fatalf("Tail Recv at position %d failed: %v", wantPosition, err)
		}
		if wantPosition == 1 && response.GetResumedFrom() != 1 {
			t.Fatalf("ResumedFrom = %d, want 1", response.GetResumedFrom())
		}
		record := response.GetRecord()
		if record.GetPosition() != wantPosition || string(record.GetPayload()) != fmt.Sprintf("record-%d", wantPosition) {
			t.Fatalf("got record (position=%d, payload=%q), want (%d, %q)",
				record.GetPosition(), string(record.GetPayload()), wantPosition, fmt.Sprintf("record-%d", wantPosition))
		}
	}

	for sequence := uint64(9); sequence <= 10; sequence++ {
		appendDirectRecord(t, server, streamID, sequence, fmt.Appendf(nil, "record-%d", sequence))
	}
	for wantPosition := uint64(9); wantPosition <= 10; wantPosition++ {
		response, err := tailStream.Recv()
		if err != nil {
			t.Fatalf("live Tail Recv at position %d failed: %v", wantPosition, err)
		}
		record := response.GetRecord()
		if record.GetPosition() != wantPosition || string(record.GetPayload()) != fmt.Sprintf("record-%d", wantPosition) {
			t.Fatalf("got live record (position=%d, payload=%q), want (%d, %q)",
				record.GetPosition(), string(record.GetPayload()), wantPosition, fmt.Sprintf("record-%d", wantPosition))
		}
	}

	if got := backend.getCalls.Load(); got != 0 {
		t.Fatalf("backend GetObject count = %d, want 0", got)
	}
}
