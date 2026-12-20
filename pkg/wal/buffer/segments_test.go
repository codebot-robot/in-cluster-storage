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
	pb.RegisterWalBufferServer(grpcServer, srv)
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

	client := pb.NewWalBufferClient(conn)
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
