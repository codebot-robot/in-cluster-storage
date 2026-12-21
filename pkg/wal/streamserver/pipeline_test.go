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
	"context"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	pb "github.com/gke-labs/in-cluster-storage/pkg/api/wal/v1alpha1"
	"github.com/gke-labs/in-cluster-storage/pkg/objectstore/inmemorystorage"
	"github.com/gke-labs/in-cluster-storage/pkg/wal/internal/segmentio"
	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func openPipelinedStream(t *testing.T, address string) pb.StreamServer_AppendClient {
	conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("dial failed: %v", err)
	}
	t.Cleanup(func() {
		if closeErr := conn.Close(); closeErr != nil {
			t.Errorf("connection close failed: %v", closeErr)
		}
	})

	client := pb.NewStreamServerClient(conn)
	stream, err := client.Append(t.Context())
	if err != nil {
		t.Fatalf("failed to start stream: %v", err)
	}

	streamID := uuid.New()
	if err := stream.Send(&pb.AppendRequest{
		Msg: &pb.AppendRequest_Hello{
			Hello: &pb.Hello{
				StreamId: streamID[:],
				ClientId: []byte("test-client"),
			},
		},
	}); err != nil {
		t.Fatalf("failed to send hello: %v", err)
	}

	response, err := stream.Recv()
	if err != nil {
		t.Fatalf("failed to recv hello ack: %v", err)
	}
	if response.GetHelloAck() == nil {
		t.Fatalf("expected HelloAck, got: %+v", response)
	}

	return stream
}

func TestAppend_PipelinedGroupCommit(t *testing.T) {
	backend := inmemorystorage.New()
	_, address, cleanup := startTestServerWithBatchDelay(t, backend, t.TempDir(), 20*time.Millisecond)
	defer cleanup()

	stream := openPipelinedStream(t, address)

	const recordCount = 100
	for i := uint64(1); i <= recordCount; i++ {
		if err := stream.Send(&pb.AppendRequest{
			Msg: &pb.AppendRequest_Record{
				Record: &pb.AppendRecord{
					StreamSeq: i,
					Payload:   []byte(fmt.Sprintf("pipeline-record-%d", i)),
				},
			},
		}); err != nil {
			t.Fatalf("failed to send record %d: %v", i, err)
		}
	}

	var lastWitnessAck uint64
	var ackCount int
	for lastWitnessAck < recordCount {
		ackResponse, err := stream.Recv()
		if err != nil {
			t.Fatalf("recv failed: %v", err)
		}
		ack := ackResponse.GetAck()
		if ack == nil {
			t.Fatalf("expected Ack message, got: %+v", ackResponse)
		}
		if ack.WitnessAckedStreamSeq < lastWitnessAck {
			t.Fatalf("watermark decreased: previous=%d, got=%d", lastWitnessAck, ack.WitnessAckedStreamSeq)
		}
		lastWitnessAck = ack.WitnessAckedStreamSeq
		ackCount++
	}

	if ackCount >= recordCount {
		t.Errorf("expected pipelined records to coalesce into fewer than %d acks, got %d", recordCount, ackCount)
	}
}

func TestAppend_LocalBatchWriteRetry(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	originalWriteAt, originalSync := segmentio.FileWriteAt, segmentio.FileSync
	t.Cleanup(func() {
		segmentio.FileWriteAt, segmentio.FileSync = originalWriteAt, originalSync
	})

	var writeAttempts, syncAttempts int
	segmentio.FileWriteAt = func(file *os.File, data []byte, offset int64) (int, error) {
		writeAttempts++
		if writeAttempts == 1 {
			return 0, errors.New("transient write failure")
		}
		return originalWriteAt(file, data, offset)
	}
	segmentio.FileSync = func(file *os.File) error {
		syncAttempts++
		if syncAttempts == 1 {
			return errors.New("transient fsync failure")
		}
		return originalSync(file)
	}

	backend, dataDir, streamID := inmemorystorage.New(), t.TempDir(), uuid.New()
	handle := startTestServerHandle(t, backend, dataDir)

	session, _ := openClientSession(ctx, t, handle.addr, streamID, "test-client")
	for sequence := uint64(1); sequence <= 2; sequence++ {
		ack, err := session.appendRecord(sequence, []byte(fmt.Sprintf("record-%d", sequence)))
		if err != nil || ack.GetWitnessAckedStreamSeq() != sequence {
			t.Fatalf("append %d failed: ack=%v err=%v", sequence, ack, err)
		}
	}
	session.close(t)
	handle.StopWithoutFlush()

	_, addressTwo, cleanupTwo := startTestServer(t, backend, dataDir)
	defer cleanupTwo()
	if got := collectTailSequences(ctx, t, addressTwo, streamID, 2); len(got) != 2 || got[0] != 1 || got[1] != 2 {
		t.Fatalf("tail sequences after restart = %v, want [1 2]", got)
	}
}
