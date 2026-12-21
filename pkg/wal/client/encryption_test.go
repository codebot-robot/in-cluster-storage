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
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gke-labs/in-cluster-storage/pkg/crypto/aead"
	"github.com/gke-labs/in-cluster-storage/pkg/objectfs/blob"
	"github.com/gke-labs/in-cluster-storage/pkg/objectstore"
	"github.com/gke-labs/in-cluster-storage/pkg/objectstore/inmemorystorage"
	"github.com/gke-labs/in-cluster-storage/pkg/wal"
	"github.com/gke-labs/in-cluster-storage/pkg/wal/streamserver/streamservertest"
	"github.com/google/uuid"
)

func makeTestEncryptionKey(seed byte) [aead.KeySize]byte {
	var key [aead.KeySize]byte
	for i := range key {
		key[i] = seed + byte(i)
	}
	return key
}

func makeKeyResolver(keys map[uint16][aead.KeySize]byte) func(uint16) ([aead.KeySize]byte, bool) {
	return func(keyVersion uint16) ([aead.KeySize]byte, bool) {
		key, ok := keys[keyVersion]
		return key, ok
	}
}

func collectDirectoryBytes(t *testing.T, root string) []byte {
	t.Helper()
	var combined []byte
	err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".wal") {
			return nil
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		combined = append(combined, data...)
		return nil
	})
	if err != nil {
		t.Fatalf("walk directory %s: %v", root, err)
	}
	return combined
}

func collectBackendBytes(t *testing.T, ctx context.Context, backend objectstore.Backend) []byte {
	t.Helper()
	var combined bytes.Buffer
	for entry, err := range backend.ListObjects(ctx, "", "") {
		if err != nil {
			t.Fatalf("list backend objects: %v", err)
		}
		if _, err := backend.GetObject(ctx, "", entry.Key, 0, 0, &combined); err != nil {
			t.Fatalf("get backend object %s: %v", entry.Key, err)
		}
	}
	return combined.Bytes()
}

func rewriteBackendLogSegments(t *testing.T, ctx context.Context, backend objectstore.Backend, mutate func([]*wal.LogRecord)) {
	t.Helper()
	var keys []string
	for entry, err := range backend.ListObjects(ctx, "", "streams/wal/segments/") {
		if err != nil {
			t.Fatalf("list backend segments: %v", err)
		}
		keys = append(keys, entry.Key)
	}
	if len(keys) == 0 {
		t.Fatal("expected at least one flushed segment in backend")
	}
	for _, key := range keys {
		var rawBuf bytes.Buffer
		if _, err := backend.GetObject(ctx, "", key, 0, 0, &rawBuf); err != nil {
			t.Fatalf("get segment %s: %v", key, err)
		}
		raw := rawBuf.Bytes()

		byteReader := bytes.NewReader(raw)
		_, headerOffset, err := wal.ReadSegmentHeader(byteReader, false)
		if err != nil {
			t.Fatalf("read segment header %s: %v", key, err)
		}
		var records []*wal.LogRecord
		for {
			record, err := wal.DecodeLogRecord(byteReader)
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				t.Fatalf("decode log record in %s: %v", key, err)
			}
			records = append(records, record)
		}
		mutate(records)

		var rewritten bytes.Buffer
		rewritten.Write(raw[:headerOffset])
		for _, record := range records {
			record.CRC32C = 0
			rewritten.Write(record.Encode())
		}
		if _, err := backend.PutObject(ctx, "", key, blob.NewByteStreamFromBytes(rewritten.Bytes())); err != nil {
			t.Fatalf("put rewritten segment %s: %v", key, err)
		}
	}
}

func tailAllRecords(t *testing.T, ctx context.Context, target string, streamID uuid.UUID, fromSeq uint64, expectedCount int, opts ...Option) ([]TailRecord, error) {
	t.Helper()
	tailCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	records, err := TailStreamRecords(tailCtx, target, streamID, fromSeq, opts...)
	if err != nil {
		return nil, err
	}
	var collected []TailRecord
	for record, recordErr := range records {
		if recordErr != nil {
			return collected, recordErr
		}
		collected = append(collected, record)
		if expectedCount > 0 && len(collected) >= expectedCount {
			break
		}
	}
	return collected, nil
}

func TestEncryptionEndToEndCiphertextAndRecovery(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()

	backend := inmemorystorage.New()
	serverDir := t.TempDir()
	bufferTest, _ := streamservertest.Start(ctx, t,
		streamservertest.WithBackend(backend),
		streamservertest.WithDataDir(serverDir),
	)

	keyV1 := makeTestEncryptionKey(0x11)
	resolver := makeKeyResolver(map[uint16][aead.KeySize]byte{1: keyV1})
	encryptionConfig := EncryptionConfig{
		KeyVersion: 1,
		ActiveKey:  keyV1,
		ResolveKey: resolver,
	}

	streamID := uuid.New()
	clientDir := t.TempDir()
	stream, err := Open(ctx, clientDir, streamID, bufferTest.Target,
		WithGRPCClient(bufferTest.Client),
		WithDialOptions(bufferTest.DialOpts...),
		WithEncryption(encryptionConfig),
		WithoutFsync(),
	)
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}

	plaintexts := [][]byte{
		[]byte("super-secret-wal-payload-1"),
		{},
		[]byte("super-secret-wal-payload-3"),
		[]byte("super-secret-wal-payload-4"),
	}
	for i, plaintext := range plaintexts[:3] {
		seq, err := stream.Append(ctx, plaintext)
		if err != nil {
			t.Fatalf("Append(%d) failed: %v", i+1, err)
		}
		if err := stream.Wait(ctx, seq, Witness, false); err != nil {
			t.Fatalf("Wait(Witness, %d) failed: %v", seq, err)
		}
	}
	if err := stream.Flush(ctx); err != nil {
		t.Fatalf("Flush failed: %v", err)
	}

	// Append one more record that is witnessed locally on streamserver but not flushed yet.
	seq4, err := stream.Append(ctx, plaintexts[3])
	if err != nil {
		t.Fatalf("Append(4) failed: %v", err)
	}
	if err := stream.Wait(ctx, seq4, Witness, false); err != nil {
		t.Fatalf("Wait(Witness, 4) failed: %v", err)
	}

	// Verify plaintext never appears in client local segments, streamserver local disk, or backend object storage.
	secretMarker := []byte("super-secret-wal-payload")
	clientDiskBytes := collectDirectoryBytes(t, clientDir)
	if len(clientDiskBytes) == 0 {
		t.Fatal("expected non-empty client local segment bytes")
	}
	if bytes.Contains(clientDiskBytes, secretMarker) {
		t.Fatal("plaintext leaked into local client segment file")
	}

	serverDiskBytes := collectDirectoryBytes(t, serverDir)
	if len(serverDiskBytes) == 0 {
		t.Fatal("expected non-empty streamserver local disk segment bytes")
	}
	if bytes.Contains(serverDiskBytes, secretMarker) {
		t.Fatal("plaintext leaked into streamserver local disk segment")
	}

	backendBytes := collectBackendBytes(t, ctx, backend)
	if len(backendBytes) == 0 {
		t.Fatal("expected non-empty backend object storage segment bytes")
	}
	if bytes.Contains(backendBytes, secretMarker) {
		t.Fatal("plaintext leaked into backend object storage segment")
	}

	// Verify Stream.Tail and TailStream decrypt all 4 records back to exact plaintext.
	tailCtx, tailCancel := context.WithTimeout(ctx, 5*time.Second)
	defer tailCancel()
	tailIter, err := stream.Tail(tailCtx, 0)
	if err != nil {
		t.Fatalf("stream.Tail failed: %v", err)
	}
	gotCount := 0
	for seq, payload := range tailIter {
		if seq != uint64(gotCount+1) {
			t.Fatalf("stream.Tail seq = %d, want %d", seq, gotCount+1)
		}
		if !bytes.Equal(payload, plaintexts[gotCount]) {
			t.Fatalf("stream.Tail(%d) = %q, want %q", seq, payload, plaintexts[gotCount])
		}
		gotCount++
		if gotCount == len(plaintexts) {
			break
		}
	}
	if gotCount != len(plaintexts) {
		t.Fatalf("stream.Tail yielded %d records, want %d", gotCount, len(plaintexts))
	}

	if err := stream.Close(); err != nil {
		t.Fatalf("stream.Close failed: %v", err)
	}

	// Reconnect to the same streamserver before seq 4 is flushed: RecoveredRecords must decrypt seq 4.
	reconnected, err := Open(ctx, clientDir, streamID, bufferTest.Target,
		WithGRPCClient(bufferTest.Client),
		WithDialOptions(bufferTest.DialOpts...),
		WithEncryption(encryptionConfig),
		WithoutFsync(),
	)
	if err != nil {
		t.Fatalf("Open on reconnect failed: %v", err)
	}
	recoveredOnReconnect := reconnected.RecoveredRecords()
	foundSeq4 := false
	for _, record := range recoveredOnReconnect {
		if record.StreamSeq == 4 {
			foundSeq4 = true
			if !bytes.Equal(record.Payload, plaintexts[3]) {
				t.Fatalf("RecoveredRecords on reconnect seq 4 = %q, want %q", record.Payload, plaintexts[3])
			}
		}
	}
	if !foundSeq4 {
		t.Fatalf("expected RecoveredRecords on reconnect to include decrypted seq 4, got %d records", len(recoveredOnReconnect))
	}
	if err := reconnected.Close(); err != nil {
		t.Fatalf("reconnected.Close failed: %v", err)
	}

	// Restart streamserver with an empty data dir (so it recovers flushed segments from backend)
	// and write an un-replicated encrypted seq 5 to local client segments before reopening.
	if err := bufferTest.Close(); err != nil {
		t.Fatalf("bufferTest.Close failed: %v", err)
	}
	seq5Plaintext := []byte("super-secret-wal-payload-5-replayed")
	plaintexts = append(plaintexts, seq5Plaintext)
	localStore, _, err := wal.NewClientSegmentStore(clientDir, fmt.Sprintf("stream-%s", streamID.String()), wal.DefaultMaxSegmentSize, wal.WithNoFsync(true))
	if err != nil {
		t.Fatalf("NewClientSegmentStore failed: %v", err)
	}
	seq5AAD := buildRecordAAD(streamID, 5)
	seq5Ciphertext, err := aead.SealRecord(keyV1, 1, seq5AAD[:], seq5Plaintext)
	if err != nil {
		t.Fatalf("SealRecord(5) failed: %v", err)
	}
	if err := localStore.Append(&wal.ClientRecord{StreamID: streamID, StreamSeq: 5, Payload: seq5Ciphertext}); err != nil {
		t.Fatalf("localStore.Append(5) failed: %v", err)
	}
	if err := localStore.Close(); err != nil {
		t.Fatalf("localStore.Close failed: %v", err)
	}

	restartedServer, _ := streamservertest.Start(ctx, t,
		streamservertest.WithBackend(backend),
		streamservertest.WithDataDir(t.TempDir()),
	)

	reopened, err := Open(ctx, clientDir, streamID, restartedServer.Target,
		WithGRPCClient(restartedServer.Client),
		WithDialOptions(restartedServer.DialOpts...),
		WithEncryption(encryptionConfig),
		WithoutFsync(),
	)
	if err != nil {
		t.Fatalf("Open after streamserver restart failed: %v", err)
	}
	defer func() {
		if err := reopened.Close(); err != nil {
			t.Errorf("reopened.Close failed: %v", err)
		}
	}()

	recovered := reopened.RecoveredRecords()
	foundSeq5 := false
	for _, record := range recovered {
		if record.StreamSeq == 5 {
			foundSeq5 = true
			if !bytes.Equal(record.Payload, seq5Plaintext) {
				t.Fatalf("RecoveredRecords seq 5 = %q, want %q", record.Payload, seq5Plaintext)
			}
		}
	}
	if !foundSeq5 {
		t.Fatalf("expected RecoveredRecords to include decrypted seq 5, got %d records", len(recovered))
	}

	if err := reopened.Wait(ctx, 5, Witness, false); err != nil {
		t.Fatalf("Wait(Witness, 5) after restart failed: %v", err)
	}

	// Verify TailStream with WithTailEncryption decrypts all 5 records across the restarted server.
	tailAfterRestartCtx, tailAfterRestartCancel := context.WithTimeout(ctx, 5*time.Second)
	defer tailAfterRestartCancel()
	restartIter, err := TailStream(tailAfterRestartCtx, restartedServer.Target, streamID, 0,
		WithGRPCClient(restartedServer.Client),
		WithDialOptions(restartedServer.DialOpts...),
		WithTailEncryption(resolver),
	)
	if err != nil {
		t.Fatalf("TailStream after restart failed: %v", err)
	}
	gotCount = 0
	for seq, payload := range restartIter {
		if seq != uint64(gotCount+1) {
			t.Fatalf("TailStream after restart seq = %d, want %d", seq, gotCount+1)
		}
		if !bytes.Equal(payload, plaintexts[gotCount]) {
			t.Fatalf("TailStream after restart(%d) = %q, want %q", seq, payload, plaintexts[gotCount])
		}
		gotCount++
		if gotCount == len(plaintexts) {
			break
		}
	}
	if gotCount != len(plaintexts) {
		t.Fatalf("TailStream after restart yielded %d records, want %d", gotCount, len(plaintexts))
	}
}

func TestEncryptionDivergenceComparison(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()

	keyV1 := makeTestEncryptionKey(0x22)
	resolver := makeKeyResolver(map[uint16][aead.KeySize]byte{1: keyV1})
	encryptionConfig := EncryptionConfig{
		KeyVersion: 1,
		ActiveKey:  keyV1,
		ResolveKey: resolver,
	}

	t.Run("matching plaintext preserves local tail", func(t *testing.T) {
		bufferTest, _ := streamservertest.Start(ctx, t)
		streamID := uuid.New()

		// Write authoritative records 1..2 on streamserver.
		writer1, err := Open(ctx, t.TempDir(), streamID, bufferTest.Target,
			WithGRPCClient(bufferTest.Client),
			WithDialOptions(bufferTest.DialOpts...),
			WithEncryption(encryptionConfig),
			WithoutFsync(),
		)
		if err != nil {
			t.Fatalf("Open writer1 failed: %v", err)
		}
		for seq := uint64(1); seq <= 2; seq++ {
			gotSeq, err := writer1.Append(ctx, []byte(fmt.Sprintf("same-payload-%d", seq)))
			if err != nil {
				t.Fatalf("writer1 Append(%d) failed: %v", seq, err)
			}
			if err := writer1.Wait(ctx, gotSeq, Witness, false); err != nil {
				t.Fatalf("writer1 Wait(%d) failed: %v", gotSeq, err)
			}
		}
		if err := writer1.Close(); err != nil {
			t.Fatalf("writer1 Close failed: %v", err)
		}

		// Create local segments with identical plaintext for seq 1..2 (different random nonces!) plus local-only seq 3.
		localDir := t.TempDir()
		store, _, err := wal.NewClientSegmentStore(localDir, fmt.Sprintf("stream-%s", streamID.String()), wal.DefaultMaxSegmentSize, wal.WithNoFsync(true))
		if err != nil {
			t.Fatalf("NewClientSegmentStore failed: %v", err)
		}
		for seq, text := range []string{"same-payload-1", "same-payload-2", "local-only-3"} {
			aad := buildRecordAAD(streamID, uint64(seq+1))
			sealed, err := aead.SealRecord(keyV1, 1, aad[:], []byte(text))
			if err != nil {
				t.Fatalf("SealRecord(%d) failed: %v", seq+1, err)
			}
			if err := store.Append(&wal.ClientRecord{StreamID: streamID, StreamSeq: uint64(seq + 1), Payload: sealed}); err != nil {
				t.Fatalf("store.Append(%d) failed: %v", seq+1, err)
			}
		}
		if err := store.Close(); err != nil {
			t.Fatalf("store.Close failed: %v", err)
		}

		writer2, err := Open(ctx, localDir, streamID, bufferTest.Target,
			WithGRPCClient(bufferTest.Client),
			WithDialOptions(bufferTest.DialOpts...),
			WithEncryption(encryptionConfig),
			WithoutFsync(),
		)
		if err != nil {
			t.Fatalf("Open writer2 failed: %v", err)
		}
		defer func() {
			if err := writer2.Close(); err != nil {
				t.Errorf("writer2 Close failed: %v", err)
			}
		}()

		if err := writer2.Wait(ctx, 3, Witness, false); err != nil {
			t.Fatalf("Wait(Witness, 3) failed: %v", err)
		}
		records, err := tailAllRecords(t, ctx, bufferTest.Target, streamID, 0, 3,
			WithGRPCClient(bufferTest.Client),
			WithDialOptions(bufferTest.DialOpts...),
			WithTailEncryption(resolver),
		)
		if err != nil {
			t.Fatalf("tailAllRecords failed: %v", err)
		}
		if len(records) != 3 || string(records[2].Payload) != "local-only-3" {
			t.Fatalf("unexpected records after matching reconciliation: %+v", records)
		}
	})

	t.Run("divergent plaintext truncates local tail", func(t *testing.T) {
		bufferTest, _ := streamservertest.Start(ctx, t)
		streamID := uuid.New()

		writer1, err := Open(ctx, t.TempDir(), streamID, bufferTest.Target,
			WithGRPCClient(bufferTest.Client),
			WithDialOptions(bufferTest.DialOpts...),
			WithEncryption(encryptionConfig),
			WithoutFsync(),
		)
		if err != nil {
			t.Fatalf("Open writer1 failed: %v", err)
		}
		for seq, text := range []string{"common-1", "authoritative-2"} {
			gotSeq, err := writer1.Append(ctx, []byte(text))
			if err != nil {
				t.Fatalf("writer1 Append(%d) failed: %v", seq+1, err)
			}
			if err := writer1.Wait(ctx, gotSeq, Witness, false); err != nil {
				t.Fatalf("writer1 Wait(%d) failed: %v", gotSeq, err)
			}
		}
		if err := writer1.Close(); err != nil {
			t.Fatalf("writer1 Close failed: %v", err)
		}

		// Local segments have divergent plaintext at seq 2 plus stale seq 3.
		localDir := t.TempDir()
		store, _, err := wal.NewClientSegmentStore(localDir, fmt.Sprintf("stream-%s", streamID.String()), wal.DefaultMaxSegmentSize, wal.WithNoFsync(true))
		if err != nil {
			t.Fatalf("NewClientSegmentStore failed: %v", err)
		}
		for seq, text := range []string{"common-1", "stale-local-2", "stale-local-3"} {
			aad := buildRecordAAD(streamID, uint64(seq+1))
			sealed, err := aead.SealRecord(keyV1, 1, aad[:], []byte(text))
			if err != nil {
				t.Fatalf("SealRecord(%d) failed: %v", seq+1, err)
			}
			if err := store.Append(&wal.ClientRecord{StreamID: streamID, StreamSeq: uint64(seq + 1), Payload: sealed}); err != nil {
				t.Fatalf("store.Append(%d) failed: %v", seq+1, err)
			}
		}
		if err := store.Close(); err != nil {
			t.Fatalf("store.Close failed: %v", err)
		}

		writer2, err := Open(ctx, localDir, streamID, bufferTest.Target,
			WithGRPCClient(bufferTest.Client),
			WithDialOptions(bufferTest.DialOpts...),
			WithEncryption(encryptionConfig),
			WithoutFsync(),
		)
		if err != nil {
			t.Fatalf("Open writer2 failed: %v", err)
		}
		defer func() {
			if err := writer2.Close(); err != nil {
				t.Errorf("writer2 Close failed: %v", err)
			}
		}()

		localHead, witnessHead, _ := writer2.Watermarks()
		if localHead != 2 || witnessHead != 2 {
			t.Fatalf("expected truncated watermarks local=2 witness=2, got local=%d witness=%d", localHead, witnessHead)
		}
		if err := writer2.Wait(ctx, 3, Local, false); !errors.Is(err, ErrRecordDiscarded) {
			t.Fatalf("Wait(3) error = %v, want ErrRecordDiscarded", err)
		}
	})
}

func TestEncryptionTamperAndRecordSwap(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()

	keyV1 := makeTestEncryptionKey(0x33)
	keyV2 := makeTestEncryptionKey(0x44)
	resolver := makeKeyResolver(map[uint16][aead.KeySize]byte{1: keyV1})
	encryptionConfig := EncryptionConfig{
		KeyVersion: 1,
		ActiveKey:  keyV1,
		ResolveKey: resolver,
	}

	writeFlushedRecords := func(t *testing.T, backend objectstore.Backend, streamID uuid.UUID, payloads ...string) {
		t.Helper()
		bufferTest, _ := streamservertest.Start(ctx, t, streamservertest.WithBackend(backend))
		stream, err := Open(ctx, t.TempDir(), streamID, bufferTest.Target,
			WithGRPCClient(bufferTest.Client),
			WithDialOptions(bufferTest.DialOpts...),
			WithEncryption(encryptionConfig),
			WithoutFsync(),
		)
		if err != nil {
			t.Fatalf("Open failed: %v", err)
		}
		for i, payload := range payloads {
			if _, err := stream.Append(ctx, []byte(payload)); err != nil {
				t.Fatalf("Append(%d) failed: %v", i+1, err)
			}
		}
		if err := stream.Flush(ctx); err != nil {
			t.Fatalf("Flush failed: %v", err)
		}
		if err := stream.Close(); err != nil {
			t.Fatalf("Close failed: %v", err)
		}
		if err := bufferTest.Close(); err != nil {
			t.Fatalf("bufferTest.Close failed: %v", err)
		}
	}

	t.Run("tampered stored segment payload", func(t *testing.T) {
		backend := inmemorystorage.New()
		streamID := uuid.New()
		writeFlushedRecords(t, backend, streamID, "integrity-checked-record")

		rewriteBackendLogSegments(t, ctx, backend, func(records []*wal.LogRecord) {
			records[0].Payload[len(records[0].Payload)-1] ^= 0x01
		})

		restarted, _ := streamservertest.Start(ctx, t, streamservertest.WithBackend(backend))
		_, err := tailAllRecords(t, ctx, restarted.Target, streamID, 0, 1,
			WithGRPCClient(restarted.Client),
			WithDialOptions(restarted.DialOpts...),
			WithTailEncryption(resolver),
		)
		if err == nil {
			t.Fatal("expected TailStreamRecords to fail authentication on tampered payload, got nil")
		}
		if !strings.Contains(err.Error(), "message authentication failed") {
			t.Fatalf("unexpected authentication error: %v", err)
		}

		// TailStream must also stop cleanly without yielding unauthenticated bytes.
		tailCtx, tailCancel := context.WithTimeout(ctx, 2*time.Second)
		defer tailCancel()
		tailIter, err := TailStream(tailCtx, restarted.Target, streamID, 0,
			WithGRPCClient(restarted.Client),
			WithDialOptions(restarted.DialOpts...),
			WithTailEncryption(resolver),
		)
		if err != nil {
			t.Fatalf("TailStream setup failed: %v", err)
		}
		for seq, payload := range tailIter {
			t.Fatalf("TailStream yielded tampered record seq=%d payload=%x", seq, payload)
		}
	})

	t.Run("swapped record to different stream_seq", func(t *testing.T) {
		backend := inmemorystorage.New()
		streamID := uuid.New()
		writeFlushedRecords(t, backend, streamID, "record-one", "record-two")

		rewriteBackendLogSegments(t, ctx, backend, func(records []*wal.LogRecord) {
			if len(records) != 2 {
				t.Fatalf("expected 2 records, got %d", len(records))
			}
			records[0].Payload, records[1].Payload = records[1].Payload, records[0].Payload
		})

		restarted, _ := streamservertest.Start(ctx, t, streamservertest.WithBackend(backend))
		_, err := tailAllRecords(t, ctx, restarted.Target, streamID, 0, 2,
			WithGRPCClient(restarted.Client),
			WithDialOptions(restarted.DialOpts...),
			WithTailEncryption(resolver),
		)
		if err == nil {
			t.Fatal("expected authentication failure after swapping stream_seq payloads, got nil")
		}
		if !strings.Contains(err.Error(), "message authentication failed") {
			t.Fatalf("unexpected error after stream_seq swap: %v", err)
		}
	})

	t.Run("swapped record to different stream_id", func(t *testing.T) {
		backend := inmemorystorage.New()
		originalStreamID := uuid.New()
		targetStreamID := uuid.New()
		writeFlushedRecords(t, backend, originalStreamID, "bound-to-original-stream")

		rewriteBackendLogSegments(t, ctx, backend, func(records []*wal.LogRecord) {
			records[0].StreamID = targetStreamID
		})

		restarted, _ := streamservertest.Start(ctx, t, streamservertest.WithBackend(backend))
		_, err := tailAllRecords(t, ctx, restarted.Target, targetStreamID, 0, 1,
			WithGRPCClient(restarted.Client),
			WithDialOptions(restarted.DialOpts...),
			WithTailEncryption(resolver),
		)
		if err == nil {
			t.Fatal("expected authentication failure after swapping stream_id, got nil")
		}
		if !strings.Contains(err.Error(), "message authentication failed") {
			t.Fatalf("unexpected error after stream_id swap: %v", err)
		}
	})

	t.Run("tampered local client segment fails Open", func(t *testing.T) {
		bufferTest, _ := streamservertest.Start(ctx, t)
		streamID := uuid.New()
		clientDir := t.TempDir()

		aad := buildRecordAAD(streamID, 1)
		sealed, err := aead.SealRecord(keyV1, 1, aad[:], []byte("local-record"))
		if err != nil {
			t.Fatalf("SealRecord failed: %v", err)
		}
		sealed[len(sealed)-1] ^= 0xFF

		store, _, err := wal.NewClientSegmentStore(clientDir, fmt.Sprintf("stream-%s", streamID.String()), wal.DefaultMaxSegmentSize, wal.WithNoFsync(true))
		if err != nil {
			t.Fatalf("NewClientSegmentStore failed: %v", err)
		}
		if err := store.Append(&wal.ClientRecord{StreamID: streamID, StreamSeq: 1, Payload: sealed}); err != nil {
			t.Fatalf("store.Append failed: %v", err)
		}
		if err := store.Close(); err != nil {
			t.Fatalf("store.Close failed: %v", err)
		}

		_, err = Open(ctx, clientDir, streamID, bufferTest.Target,
			WithGRPCClient(bufferTest.Client),
			WithDialOptions(bufferTest.DialOpts...),
			WithEncryption(encryptionConfig),
			WithoutFsync(),
		)
		if err == nil {
			t.Fatal("expected Open to fail on tampered local segment payload, got nil")
		}
		if !strings.Contains(err.Error(), "message authentication failed") {
			t.Fatalf("unexpected Open error: %v", err)
		}
	})

	t.Run("missing key version fails tail and local recovery", func(t *testing.T) {
		backend := inmemorystorage.New()
		streamID := uuid.New()
		bufferTest, _ := streamservertest.Start(ctx, t, streamservertest.WithBackend(backend))
		clientDir := t.TempDir()

		stream, err := Open(ctx, clientDir, streamID, bufferTest.Target,
			WithGRPCClient(bufferTest.Client),
			WithDialOptions(bufferTest.DialOpts...),
			WithEncryption(encryptionConfig),
			WithoutFsync(),
		)
		if err != nil {
			t.Fatalf("Open failed: %v", err)
		}
		seq, err := stream.Append(ctx, []byte("encrypted-with-v1"))
		if err != nil {
			t.Fatalf("Append failed: %v", err)
		}
		if err := stream.Wait(ctx, seq, Witness, false); err != nil {
			t.Fatalf("Wait failed: %v", err)
		}
		if err := stream.Close(); err != nil {
			t.Fatalf("Close failed: %v", err)
		}

		onlyV2Resolver := makeKeyResolver(map[uint16][aead.KeySize]byte{2: keyV2})
		_, err = tailAllRecords(t, ctx, bufferTest.Target, streamID, 0, 1,
			WithGRPCClient(bufferTest.Client),
			WithDialOptions(bufferTest.DialOpts...),
			WithTailEncryption(onlyV2Resolver),
		)
		if err == nil || !strings.Contains(err.Error(), "unknown record key version 1") {
			t.Fatalf("TailStreamRecords error = %v, want unknown record key version 1", err)
		}

		_, err = Open(ctx, clientDir, streamID, bufferTest.Target,
			WithGRPCClient(bufferTest.Client),
			WithDialOptions(bufferTest.DialOpts...),
			WithEncryption(EncryptionConfig{
				KeyVersion: 2,
				ActiveKey:  keyV2,
				ResolveKey: onlyV2Resolver,
			}),
			WithoutFsync(),
		)
		if err == nil || !strings.Contains(err.Error(), "unknown record key version 1") {
			t.Fatalf("Open with missing key version error = %v, want unknown record key version 1", err)
		}
	})
}

func TestEncryptionKeyVersionRotation(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()

	backend := inmemorystorage.New()
	bufferTest, _ := streamservertest.Start(ctx, t, streamservertest.WithBackend(backend))
	streamID := uuid.New()
	clientDir := t.TempDir()

	keyV1 := makeTestEncryptionKey(0x55)
	keyV2 := makeTestEncryptionKey(0x66)
	resolverV1 := makeKeyResolver(map[uint16][aead.KeySize]byte{1: keyV1})
	resolverV1AndV2 := makeKeyResolver(map[uint16][aead.KeySize]byte{1: keyV1, 2: keyV2})

	// Phase 1: append records 1..3 under keyVersion 1.
	streamV1, err := Open(ctx, clientDir, streamID, bufferTest.Target,
		WithGRPCClient(bufferTest.Client),
		WithDialOptions(bufferTest.DialOpts...),
		WithEncryption(EncryptionConfig{
			KeyVersion: 1,
			ActiveKey:  keyV1,
			ResolveKey: resolverV1,
		}),
		WithoutFsync(),
	)
	if err != nil {
		t.Fatalf("Open(v1) failed: %v", err)
	}
	expected := []string{"v1-rec-1", "v1-rec-2", "v1-rec-3", "v2-rec-4", "v2-rec-5", "v2-rec-6"}
	for i := 0; i < 3; i++ {
		seq, err := streamV1.Append(ctx, []byte(expected[i]))
		if err != nil {
			t.Fatalf("Append(%d) failed: %v", i+1, err)
		}
		if err := streamV1.Wait(ctx, seq, Witness, false); err != nil {
			t.Fatalf("Wait(%d) failed: %v", seq, err)
		}
	}
	if err := streamV1.Close(); err != nil {
		t.Fatalf("Close(v1) failed: %v", err)
	}

	// Phase 2: rotate active key to keyVersion 2 while retaining v1 in resolver, and append records 4..6.
	streamV2, err := Open(ctx, clientDir, streamID, bufferTest.Target,
		WithGRPCClient(bufferTest.Client),
		WithDialOptions(bufferTest.DialOpts...),
		WithEncryption(EncryptionConfig{
			KeyVersion: 2,
			ActiveKey:  keyV2,
			ResolveKey: resolverV1AndV2,
		}),
		WithoutFsync(),
	)
	if err != nil {
		t.Fatalf("Open(v2) failed: %v", err)
	}
	for i := 3; i < 6; i++ {
		seq, err := streamV2.Append(ctx, []byte(expected[i]))
		if err != nil {
			t.Fatalf("Append(%d) failed: %v", i+1, err)
		}
		if err := streamV2.Wait(ctx, seq, Witness, false); err != nil {
			t.Fatalf("Wait(%d) failed: %v", seq, err)
		}
	}

	// Local segments still contain both v1 and v2 records (unflushed); verify RecoveredRecords decrypts all 6.
	recovered := streamV2.RecoveredRecords()
	if len(recovered) != len(expected) {
		t.Fatalf("RecoveredRecords returned %d records, want %d", len(recovered), len(expected))
	}
	for i, record := range recovered {
		if record.StreamSeq != uint64(i+1) || string(record.Payload) != expected[i] {
			t.Fatalf("RecoveredRecords[%d] = (seq=%d, %q), want (seq=%d, %q)", i, record.StreamSeq, record.Payload, i+1, expected[i])
		}
	}
	if err := streamV2.Flush(ctx); err != nil {
		t.Fatalf("Flush(v2) failed: %v", err)
	}
	if err := streamV2.Close(); err != nil {
		t.Fatalf("Close(v2) failed: %v", err)
	}

	// Confirm wire envelopes carry keyVersion 1 for seq 1..3 and keyVersion 2 for seq 4..6.
	rawRecords, err := tailAllRecords(t, ctx, bufferTest.Target, streamID, 0, len(expected),
		WithGRPCClient(bufferTest.Client),
		WithDialOptions(bufferTest.DialOpts...),
	)
	if err != nil {
		t.Fatalf("raw tailAllRecords failed: %v", err)
	}
	for i, record := range rawRecords {
		wantVersion := uint16(1)
		if i >= 3 {
			wantVersion = 2
		}
		gotVersion := binary.BigEndian.Uint16(record.Payload[2:4])
		if gotVersion != wantVersion {
			t.Fatalf("wire envelope seq %d keyVersion = %d, want %d", record.StreamSeq, gotVersion, wantVersion)
		}
	}

	// Confirm encrypted tail decrypts both v1 and v2 records cleanly.
	decryptedRecords, err := tailAllRecords(t, ctx, bufferTest.Target, streamID, 0, len(expected),
		WithGRPCClient(bufferTest.Client),
		WithDialOptions(bufferTest.DialOpts...),
		WithTailEncryption(resolverV1AndV2),
	)
	if err != nil {
		t.Fatalf("decrypted tailAllRecords failed: %v", err)
	}
	if len(decryptedRecords) != len(expected) {
		t.Fatalf("decrypted tail returned %d records, want %d", len(decryptedRecords), len(expected))
	}
	for i, record := range decryptedRecords {
		if record.StreamSeq != uint64(i+1) || string(record.Payload) != expected[i] {
			t.Fatalf("decrypted record[%d] = (seq=%d, %q), want (seq=%d, %q)", i, record.StreamSeq, record.Payload, i+1, expected[i])
		}
	}
}

func TestEncryptionOptionValidation(t *testing.T) {
	ctx := t.Context()
	streamID := uuid.New()
	key := makeTestEncryptionKey(0x77)
	resolver := makeKeyResolver(map[uint16][aead.KeySize]byte{1: key})

	if _, err := Open(ctx, t.TempDir(), streamID, "127.0.0.1:1", WithEncryption(EncryptionConfig{KeyVersion: 1, ActiveKey: key})); err == nil {
		t.Error("Open with nil ResolveKey succeeded, want error")
	}
	if _, err := Open(ctx, t.TempDir(), streamID, "127.0.0.1:1", WithTailEncryption(resolver)); err == nil {
		t.Error("Open with WithTailEncryption succeeded, want error")
	}
	if _, err := TailStream(ctx, "127.0.0.1:1", streamID, 0, WithTailEncryption(nil)); err == nil {
		t.Error("TailStream with nil ResolveKey succeeded, want error")
	}
	if _, err := TailStreamRecords(ctx, "127.0.0.1:1", streamID, 0, WithEncryption(EncryptionConfig{KeyVersion: 1, ActiveKey: key})); err == nil {
		t.Error("TailStreamRecords with nil ResolveKey succeeded, want error")
	}
}
