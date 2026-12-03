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
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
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
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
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

	srv, err := NewServer(ctx, ServerConfig{
		Backend:       backend,
		DataDir:       dataDir,
		FlushInterval: 10 * time.Second,
		BatchMaxDelay: 1 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("failed to create server: %v", err)
	}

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
		_ = srv.Close()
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
	_ = appendStream.Send(&pb.AppendRequest{Msg: &pb.AppendRequest_Hello{Hello: &pb.Hello{StreamId: streamID[:]}}})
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

func assertSegmentPositions(t *testing.T, ctx context.Context, backend objectstore.Backend, segmentPath string, wantFirst, wantLast uint64) {
	t.Helper()
	firstPosition, lastPosition, err := wal.ParseSegmentPath(segmentPath)
	if err != nil {
		t.Fatalf("ParseSegmentPath(%s) failed: %v", segmentPath, err)
	}
	records, err := ReadSegmentFromBackend(ctx, backend, segmentPath)
	if err != nil {
		t.Fatalf("ReadSegmentFromBackend(%s) failed: %v", segmentPath, err)
	}
	expectedCount := lastPosition - firstPosition + 1
	if uint64(len(records)) != expectedCount {
		t.Fatalf("segment %s covers %d positions (%d..%d) but holds %d records",
			segmentPath, expectedCount, firstPosition, lastPosition, len(records))
	}
	if firstPosition != wantFirst || lastPosition != wantLast {
		t.Fatalf("segment %s range = %d..%d, want %d..%d", segmentPath, firstPosition, lastPosition, wantFirst, wantLast)
	}
	for i, record := range records {
		wantPosition := wantFirst + uint64(i)
		if record.Position != wantPosition {
			t.Fatalf("segment %s record[%d].Position = %d, want %d", segmentPath, i, record.Position, wantPosition)
		}
	}
}

func blockLocalSegmentRotation(t *testing.T, server *Server, dataDir string, position uint64) string {
	t.Helper()
	if err := server.localStore.Close(); err != nil {
		t.Fatalf("localStore.Close failed: %v", err)
	}
	blockingPath := filepath.Join(dataDir, fmt.Sprintf("log-%019d.wal", position))
	if err := os.Mkdir(blockingPath, 0o755); err != nil {
		t.Fatalf("os.Mkdir(%s) failed: %v", blockingPath, err)
	}
	return blockingPath
}

func TestLocalAppendFailure_DoesNotConsumePosition(t *testing.T) {
	t.Run("failure between two commits leaves no hole", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()

		backend := inmemorystorage.New()
		dataDir := t.TempDir()
		serverOne, addressOne, cleanupOne := startTestServer(t, backend, dataDir)
		stopOne := sync.OnceFunc(cleanupOne)
		defer stopOne()

		streamA := uuid.New()
		sessionA, _ := openClientSession(ctx, t, addressOne, streamA, "")
		if ack, err := sessionA.appendRecord(1, []byte("record-a1")); err != nil || ack == nil || ack.WitnessAckedStreamSeq != 1 {
			t.Fatalf("append streamA seq 1 failed: ack=%v, err=%v", ack, err)
		}

		// Force a transient local log rotation failure on position 2.
		blockingPath := blockLocalSegmentRotation(t, serverOne, dataDir, 2)

		streamB := uuid.New()
		sessionB, _ := openClientSession(ctx, t, addressOne, streamB, "")
		_, writeError := sessionB.appendRecord(1, []byte("record-b1"))
		sessionB.close(t)
		if status.Code(writeError) != codes.Internal {
			t.Fatalf("expected codes.Internal on failed local append, got %v: %v", status.Code(writeError), writeError)
		}
		if serverOne.LastPosition() != 1 {
			t.Errorf("expected LastPosition 1 after failed local append, got %d", serverOne.LastPosition())
		}

		// Clear the transient failure and commit a second good record.
		if err := os.Remove(blockingPath); err != nil {
			t.Fatalf("os.Remove(%s) failed: %v", blockingPath, err)
		}
		ack, err := sessionA.appendRecord(2, []byte("record-a2"))
		sessionA.close(t)
		if err != nil || ack == nil || ack.WitnessAckedStreamSeq != 2 {
			t.Fatalf("append streamA seq 2 failed: ack=%v, err=%v", ack, err)
		}

		flushResponse, err := serverOne.Flush(ctx, &pb.FlushRequest{})
		if err != nil {
			t.Fatalf("Flush failed: %v", err)
		}
		if flushResponse.LastPosition != 2 {
			t.Errorf("expected Flush LastPosition 2, got %d", flushResponse.LastPosition)
		}
		segments, _, err := ListSegmentsFromBackend(ctx, backend)
		if err != nil || len(segments) != 1 {
			t.Fatalf("ListSegmentsFromBackend = %v, %v; want 1 segment", segments, err)
		}
		assertSegmentPositions(t, ctx, backend, segments[0], 1, 2)

		// Restart on the same backend and dataDir and verify subsequent numbering continues at 3.
		stopOne()
		serverTwo, addressTwo, cleanupTwo := startTestServer(t, backend, dataDir)
		defer cleanupTwo()

		if serverTwo.LastPosition() != 2 {
			t.Fatalf("expected restarted LastPosition 2, got %d", serverTwo.LastPosition())
		}
		recoveredB, helloAck := openClientSession(ctx, t, addressTwo, streamB, "")
		defer recoveredB.close(t)
		if helloAck.WitnessAckedStreamSeq != 0 {
			t.Fatalf("expected streamB witnessSeq 0 after restart, got %d", helloAck.WitnessAckedStreamSeq)
		}
		if ack, err := recoveredB.appendRecord(1, []byte("record-b1-retry")); err != nil || ack == nil || ack.WitnessAckedStreamSeq != 1 {
			t.Fatalf("append streamB seq 1 after restart failed: ack=%v, err=%v", ack, err)
		}
		if _, err := serverTwo.Flush(ctx, &pb.FlushRequest{}); err != nil {
			t.Fatalf("Flush after restart failed: %v", err)
		}
		segmentsAfterRestart, _, err := ListSegmentsFromBackend(ctx, backend)
		if err != nil || len(segmentsAfterRestart) != 2 {
			t.Fatalf("ListSegmentsFromBackend after restart = %v, %v; want 2 segments", segmentsAfterRestart, err)
		}
		assertSegmentPositions(t, ctx, backend, segmentsAfterRestart[1], 3, 3)
	})

	t.Run("restart immediately after failure numbers from last committed position", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()

		backend := inmemorystorage.New()
		dataDir := t.TempDir()
		serverOne, addressOne, cleanupOne := startTestServer(t, backend, dataDir)
		stopOne := sync.OnceFunc(cleanupOne)
		defer stopOne()

		streamA := uuid.New()
		sessionA, _ := openClientSession(ctx, t, addressOne, streamA, "")
		ack, err := sessionA.appendRecord(1, []byte("record-a1"))
		sessionA.close(t)
		if err != nil || ack == nil || ack.WitnessAckedStreamSeq != 1 {
			t.Fatalf("append streamA seq 1 failed: ack=%v, err=%v", ack, err)
		}

		blockingPath := blockLocalSegmentRotation(t, serverOne, dataDir, 2)

		streamB := uuid.New()
		sessionB, _ := openClientSession(ctx, t, addressOne, streamB, "")
		_, writeError := sessionB.appendRecord(1, []byte("record-b1"))
		sessionB.close(t)
		if status.Code(writeError) != codes.Internal {
			t.Fatalf("expected codes.Internal on failed local append, got %v: %v", status.Code(writeError), writeError)
		}

		stopOne()
		if err := os.Remove(blockingPath); err != nil {
			t.Fatalf("os.Remove(%s) failed: %v", blockingPath, err)
		}

		serverTwo, addressTwo, cleanupTwo := startTestServer(t, backend, dataDir)
		defer cleanupTwo()

		if serverTwo.LastPosition() != 1 {
			t.Fatalf("expected restarted LastPosition 1, got %d", serverTwo.LastPosition())
		}
		recoveredB, helloAck := openClientSession(ctx, t, addressTwo, streamB, "")
		defer recoveredB.close(t)
		if helloAck.WitnessAckedStreamSeq != 0 {
			t.Fatalf("expected streamB witnessSeq 0 after restart, got %d", helloAck.WitnessAckedStreamSeq)
		}
		if ack, err := recoveredB.appendRecord(1, []byte("record-b1-retry")); err != nil || ack == nil || ack.WitnessAckedStreamSeq != 1 {
			t.Fatalf("append streamB seq 1 after restart failed: ack=%v, err=%v", ack, err)
		}
		if _, err := serverTwo.Flush(ctx, &pb.FlushRequest{}); err != nil {
			t.Fatalf("Flush after restart failed: %v", err)
		}
		segments, _, err := ListSegmentsFromBackend(ctx, backend)
		if err != nil || len(segments) != 2 {
			t.Fatalf("ListSegmentsFromBackend = %v, %v; want 2 segments", segments, err)
		}
		assertSegmentPositions(t, ctx, backend, segments[0], 1, 1)
		assertSegmentPositions(t, ctx, backend, segments[1], 2, 2)
	})
}
