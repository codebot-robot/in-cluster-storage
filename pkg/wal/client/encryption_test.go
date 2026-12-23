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

	pb "github.com/gke-labs/in-cluster-storage/pkg/api/wal/v1alpha1"
	"github.com/gke-labs/in-cluster-storage/pkg/crypto/aead"
	"github.com/gke-labs/in-cluster-storage/pkg/objectfs/blob"
	"github.com/gke-labs/in-cluster-storage/pkg/objectstore"
	"github.com/gke-labs/in-cluster-storage/pkg/objectstore/inmemorystorage"
	"github.com/gke-labs/in-cluster-storage/pkg/wal"
	"github.com/gke-labs/in-cluster-storage/pkg/wal/streamserver/streamservertest"
	"github.com/google/uuid"
)

func requireNoError(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

func testKeyResolver(keys map[uint16][aead.KeySize]byte) func(uint16) ([aead.KeySize]byte, bool) {
	return func(keyVersion uint16) ([aead.KeySize]byte, bool) { key, ok := keys[keyVersion]; return key, ok }
}

func openEncryptedStream(t *testing.T, ctx context.Context, directory string, streamID uuid.UUID, server *streamservertest.BufferTest, config EncryptionConfig) Stream {
	t.Helper()
	stream, err := Open(ctx, directory, streamID, server.Target,
		WithGRPCClient(server.Client), WithDialOptions(server.DialOpts...), WithEncryption(config), WithoutFsync())
	requireNoError(t, err)
	return stream
}

func appendAndWitness(t *testing.T, ctx context.Context, stream Stream, payloads ...[]byte) {
	t.Helper()
	for _, payload := range payloads {
		sequence, err := stream.Append(ctx, payload)
		requireNoError(t, err)
		requireNoError(t, stream.Wait(ctx, sequence, Witness, false))
	}
}

func writeLocalEncryptedRecords(t *testing.T, directory string, streamID uuid.UUID, key [aead.KeySize]byte, keyVersion uint16, startSeq uint64, mutate func([]byte), payloads ...[]byte) {
	t.Helper()
	store, _, err := wal.NewClientSegmentStore(directory, fmt.Sprintf("stream-%s", streamID.String()), wal.DefaultMaxSegmentSize, wal.WithNoFsync(true))
	requireNoError(t, err)
	for offset, payload := range payloads {
		sequence := startSeq + uint64(offset)
		aad := buildRecordAAD(streamID, sequence)
		sealed, err := aead.SealRecord(key, keyVersion, aad[:], payload)
		requireNoError(t, err)
		if mutate != nil {
			mutate(sealed)
		}
		requireNoError(t, store.Append(&wal.ClientRecord{StreamID: streamID, StreamSeq: sequence, Payload: sealed}))
	}
	requireNoError(t, store.Close())
}

func rewriteBackendSegments(t *testing.T, ctx context.Context, backend objectstore.Backend, mutate func([]*wal.LogRecord)) {
	t.Helper()
	for entry, err := range backend.ListObjects(ctx, "", "streams/wal/segments/") {
		requireNoError(t, err)
		var rawBuffer bytes.Buffer
		_, err = backend.GetObject(ctx, "", entry.Key, 0, 0, &rawBuffer)
		requireNoError(t, err)
		rawBytes := rawBuffer.Bytes()
		reader := bytes.NewReader(rawBytes)
		_, headerOffset, err := wal.ReadSegmentHeader(reader, false)
		requireNoError(t, err)
		var records []*wal.LogRecord
		for {
			record, decodeErr := wal.DecodeLogRecord(reader)
			if errors.Is(decodeErr, io.EOF) {
				break
			}
			requireNoError(t, decodeErr)
			records = append(records, record)
		}
		mutate(records)
		var rewritten bytes.Buffer
		rewritten.Write(rawBytes[:headerOffset])
		for _, record := range records {
			record.CRC32C = 0
			rewritten.Write(record.Encode())
		}
		_, err = backend.PutObject(ctx, "", entry.Key, blob.NewByteStreamFromBytes(rewritten.Bytes()))
		requireNoError(t, err)
	}
}

func tailEncryptedRecords(t *testing.T, ctx context.Context, server *streamservertest.BufferTest, streamID uuid.UUID, count int, extra ...Option) ([]TailRecord, error) {
	t.Helper()
	tailCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	iterator, err := TailStreamRecords(tailCtx, server.Target, streamID, 0,
		append([]Option{WithGRPCClient(server.Client), WithDialOptions(server.DialOpts...)}, extra...)...)
	if err != nil {
		return nil, err
	}
	var collected []TailRecord
	for record, recordErr := range iterator {
		if recordErr != nil {
			return collected, recordErr
		}
		collected = append(collected, record)
		if count > 0 && len(collected) >= count {
			break
		}
	}
	return collected, nil
}

func assertTailPlaintexts(t *testing.T, records []TailRecord, want [][]byte) {
	t.Helper()
	if len(records) != len(want) {
		t.Fatalf("tail count = %d, want %d", len(records), len(want))
	}
	for index, record := range records {
		if record.StreamSeq != uint64(index+1) || !bytes.Equal(record.Payload, want[index]) {
			t.Fatalf("record[%d] = (seq=%d, %q), want (seq=%d, %q)", index, record.StreamSeq, record.Payload, index+1, want[index])
		}
	}
}

func TestEncryptionEndToEndCiphertextAndRecovery(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()

	backend := inmemorystorage.New()
	serverDirectory, clientDirectory := t.TempDir(), t.TempDir()
	server, _ := streamservertest.Start(ctx, t,
		streamservertest.WithBackend(backend),
		streamservertest.WithDataDir(serverDirectory),
		streamservertest.WithFlushInterval(time.Hour),
	)

	keyV1 := [aead.KeySize]byte{0x11}
	resolver := testKeyResolver(map[uint16][aead.KeySize]byte{1: keyV1})
	config := EncryptionConfig{KeyVersion: 1, ActiveKey: keyV1, ResolveKey: resolver}
	streamID := uuid.New()

	stream := openEncryptedStream(t, ctx, clientDirectory, streamID, server, config)
	plaintexts := [][]byte{[]byte("super-secret-wal-1"), {}, []byte("super-secret-wal-3"), []byte("super-secret-wal-4")}
	appendAndWitness(t, ctx, stream, plaintexts[:3]...)
	_, err := server.Server.Flush(ctx, &pb.FlushRequest{})
	requireNoError(t, err)
	requireNoError(t, stream.Wait(ctx, 3, Permanent, false))
	appendAndWitness(t, ctx, stream, plaintexts[3])

	// Verify plaintext never appears on client disk, streamserver disk, or backend object storage.
	marker := []byte("super-secret-wal")
	var backendBuffer bytes.Buffer
	for entry, err := range backend.ListObjects(ctx, "", "") {
		requireNoError(t, err)
		_, err = backend.GetObject(ctx, "", entry.Key, 0, 0, &backendBuffer)
		requireNoError(t, err)
	}
	if backendBuffer.Len() == 0 || bytes.Contains(backendBuffer.Bytes(), marker) {
		t.Fatalf("backend plaintext check failed: len=%d", backendBuffer.Len())
	}
	for _, root := range []string{clientDirectory, serverDirectory} {
		var diskBytes []byte
		err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, walkErr error) error {
			if walkErr != nil || entry.IsDir() || !strings.HasSuffix(entry.Name(), ".wal") {
				return walkErr
			}
			data, readErr := os.ReadFile(path)
			diskBytes = append(diskBytes, data...)
			return readErr
		})
		if err != nil || len(diskBytes) == 0 || bytes.Contains(diskBytes, marker) {
			t.Fatalf("disk check %s failed: err=%v len=%d", root, err, len(diskBytes))
		}
	}

	// Verify Stream.Tail, reconnect RecoveredRecords, and TailStream across streamserver restart.
	tailCtx, tailCancel := context.WithTimeout(ctx, 5*time.Second)
	defer tailCancel()
	tailIterator, err := stream.Tail(tailCtx, 0)
	requireNoError(t, err)
	seen := 0
	for sequence, payload := range tailIterator {
		if sequence != uint64(seen+1) || !bytes.Equal(payload, plaintexts[seen]) {
			t.Fatalf("stream.Tail(%d) = %q, want %q", sequence, payload, plaintexts[seen])
		}
		if seen++; seen == len(plaintexts) {
			break
		}
	}
	requireNoError(t, stream.Close())

	reconnected := openEncryptedStream(t, ctx, clientDirectory, streamID, server, config)
	if recovered := reconnected.RecoveredRecords(); len(recovered) == 0 || !bytes.Equal(recovered[len(recovered)-1].Payload, plaintexts[3]) {
		t.Fatalf("RecoveredRecords on reconnect = %+v, want seq 4 %q", recovered, plaintexts[3])
	}
	requireNoError(t, reconnected.Close())
	requireNoError(t, server.Close())

	plaintexts = append(plaintexts, []byte("super-secret-wal-5"))
	writeLocalEncryptedRecords(t, clientDirectory, streamID, keyV1, 1, 5, nil, plaintexts[4])
	restarted, _ := streamservertest.Start(ctx, t, streamservertest.WithBackend(backend), streamservertest.WithDataDir(t.TempDir()))
	reopened := openEncryptedStream(t, ctx, clientDirectory, streamID, restarted, config)
	defer func() { requireNoError(t, reopened.Close()) }()
	requireNoError(t, reopened.Wait(ctx, 5, Witness, false))
	records, err := tailEncryptedRecords(t, ctx, restarted, streamID, len(plaintexts), WithTailEncryption(resolver))
	requireNoError(t, err)
	assertTailPlaintexts(t, records, plaintexts)
}

func TestEncryptionDivergenceAndKeyRotation(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()

	keyV1, keyV2 := [aead.KeySize]byte{0x22}, [aead.KeySize]byte{0x66}
	resolverV1 := testKeyResolver(map[uint16][aead.KeySize]byte{1: keyV1})
	resolverBoth := testKeyResolver(map[uint16][aead.KeySize]byte{1: keyV1, 2: keyV2})
	configV1 := EncryptionConfig{KeyVersion: 1, ActiveKey: keyV1, ResolveKey: resolverV1}

	for _, testCase := range []struct {
		name           string
		localPayloads  [][]byte
		expectTruncate bool
	}{
		{"matching plaintext", [][]byte{[]byte("rec-1"), []byte("rec-2"), []byte("local-3")}, false},
		{"divergent plaintext", [][]byte{[]byte("rec-1"), []byte("stale-2"), []byte("stale-3")}, true},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			server, _ := streamservertest.Start(ctx, t)
			streamID, localDirectory := uuid.New(), t.TempDir()
			writer1 := openEncryptedStream(t, ctx, t.TempDir(), streamID, server, configV1)
			appendAndWitness(t, ctx, writer1, []byte("rec-1"), []byte("rec-2"))
			requireNoError(t, writer1.Close())

			writeLocalEncryptedRecords(t, localDirectory, streamID, keyV1, 1, 1, nil, testCase.localPayloads...)
			writer2 := openEncryptedStream(t, ctx, localDirectory, streamID, server, configV1)
			defer func() { requireNoError(t, writer2.Close()) }()
			if testCase.expectTruncate {
				if err := writer2.Wait(ctx, 3, Local, false); !errors.Is(err, ErrRecordDiscarded) {
					t.Fatalf("Wait(3) = %v, want ErrRecordDiscarded", err)
				}
				return
			}
			requireNoError(t, writer2.Wait(ctx, 3, Witness, false))
			records, err := tailEncryptedRecords(t, ctx, server, streamID, 3, WithTailEncryption(resolverV1))
			requireNoError(t, err)
			assertTailPlaintexts(t, records, testCase.localPayloads)
		})
	}

	t.Run("key version rotation", func(t *testing.T) {
		server, _ := streamservertest.Start(ctx, t)
		streamID, clientDirectory := uuid.New(), t.TempDir()
		expected := [][]byte{[]byte("v1-1"), []byte("v1-2"), []byte("v2-3"), []byte("v2-4")}

		streamV1 := openEncryptedStream(t, ctx, clientDirectory, streamID, server, configV1)
		appendAndWitness(t, ctx, streamV1, expected[:2]...)
		requireNoError(t, streamV1.Close())

		streamV2 := openEncryptedStream(t, ctx, clientDirectory, streamID, server, EncryptionConfig{KeyVersion: 2, ActiveKey: keyV2, ResolveKey: resolverBoth})
		appendAndWitness(t, ctx, streamV2, expected[2:]...)
		if recovered := streamV2.RecoveredRecords(); len(recovered) != len(expected) || !bytes.Equal(recovered[0].Payload, expected[0]) || !bytes.Equal(recovered[3].Payload, expected[3]) {
			t.Fatalf("RecoveredRecords after rotation = %+v", recovered)
		}
		requireNoError(t, streamV2.Close())

		rawRecords, err := tailEncryptedRecords(t, ctx, server, streamID, len(expected))
		requireNoError(t, err)
		for index, record := range rawRecords {
			if gotVersion, wantVersion := binary.BigEndian.Uint16(record.Payload[2:4]), uint16(1+index/2); gotVersion != wantVersion {
				t.Fatalf("wire seq %d keyVersion = %d, want %d", record.StreamSeq, gotVersion, wantVersion)
			}
		}
		decrypted, err := tailEncryptedRecords(t, ctx, server, streamID, len(expected), WithTailEncryption(resolverBoth))
		requireNoError(t, err)
		assertTailPlaintexts(t, decrypted, expected)
	})
}

func TestEncryptionTamperSwapAndValidation(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()

	keyV1, keyV2 := [aead.KeySize]byte{0x33}, [aead.KeySize]byte{0x44}
	resolverV1 := testKeyResolver(map[uint16][aead.KeySize]byte{1: keyV1})
	resolverOnlyV2 := testKeyResolver(map[uint16][aead.KeySize]byte{2: keyV2})
	configV1 := EncryptionConfig{KeyVersion: 1, ActiveKey: keyV1, ResolveKey: resolverV1}
	swappedStreamID := uuid.New()

	for _, testCase := range []struct {
		name          string
		payloads      [][]byte
		mutate        func([]*wal.LogRecord)
		tailStreamID  uuid.UUID
		tailResolver  func(uint16) ([aead.KeySize]byte, bool)
		wantErrSubstr string
	}{
		{"tampered byte", [][]byte{[]byte("rec-1")}, func(records []*wal.LogRecord) { records[0].Payload[len(records[0].Payload)-1] ^= 0x01 }, uuid.Nil, resolverV1, "message authentication failed"},
		{"swapped stream_seq", [][]byte{[]byte("rec-1"), []byte("rec-2")}, func(records []*wal.LogRecord) {
			records[0].Payload, records[1].Payload = records[1].Payload, records[0].Payload
		}, uuid.Nil, resolverV1, "message authentication failed"},
		{"swapped stream_id", [][]byte{[]byte("rec-1")}, func(records []*wal.LogRecord) { records[0].StreamID = swappedStreamID }, swappedStreamID, resolverV1, "message authentication failed"},
		{"missing key version", [][]byte{[]byte("rec-1")}, nil, uuid.Nil, resolverOnlyV2, "unknown record key version 1"},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			backend, streamID := inmemorystorage.New(), uuid.New()
			server, _ := streamservertest.Start(ctx, t, streamservertest.WithBackend(backend))
			stream := openEncryptedStream(t, ctx, t.TempDir(), streamID, server, configV1)
			appendAndWitness(t, ctx, stream, testCase.payloads...)
			requireNoError(t, stream.Flush(ctx))
			requireNoError(t, stream.Close())
			requireNoError(t, server.Close())
			if testCase.mutate != nil {
				rewriteBackendSegments(t, ctx, backend, testCase.mutate)
			}
			restarted, _ := streamservertest.Start(ctx, t, streamservertest.WithBackend(backend))
			targetStreamID := streamID
			if testCase.tailStreamID != uuid.Nil {
				targetStreamID = testCase.tailStreamID
			}
			if _, err := tailEncryptedRecords(t, ctx, restarted, targetStreamID, len(testCase.payloads), WithTailEncryption(testCase.tailResolver)); err == nil || !strings.Contains(err.Error(), testCase.wantErrSubstr) {
				t.Fatalf("TailStreamRecords error = %v, want %q", err, testCase.wantErrSubstr)
			}
		})
	}

	t.Run("local recovery failures and option validation", func(t *testing.T) {
		server, _ := streamservertest.Start(ctx, t)
		streamID := uuid.New()
		for _, localCase := range []struct {
			name   string
			mutate func([]byte)
			config EncryptionConfig
			want   string
		}{
			{"tampered local", func(sealed []byte) { sealed[len(sealed)-1] ^= 0xFF }, configV1, "message authentication failed"},
			{"missing local key", nil, EncryptionConfig{KeyVersion: 2, ActiveKey: keyV2, ResolveKey: resolverOnlyV2}, "unknown record key version 1"},
		} {
			directory := t.TempDir()
			writeLocalEncryptedRecords(t, directory, streamID, keyV1, 1, 1, localCase.mutate, []byte("local"))
			if _, err := Open(ctx, directory, streamID, server.Target, WithGRPCClient(server.Client), WithDialOptions(server.DialOpts...), WithEncryption(localCase.config), WithoutFsync()); err == nil || !strings.Contains(err.Error(), localCase.want) {
				t.Fatalf("%s: Open error = %v, want %q", localCase.name, err, localCase.want)
			}
		}
		for _, option := range []Option{
			WithEncryption(EncryptionConfig{KeyVersion: 1, ActiveKey: keyV1}),
			WithEncryption(EncryptionConfig{KeyVersion: 2, ActiveKey: keyV2, ResolveKey: resolverV1}),
			WithEncryption(EncryptionConfig{KeyVersion: 1, ActiveKey: keyV2, ResolveKey: resolverV1}),
			WithTailEncryption(resolverV1),
		} {
			if _, err := Open(ctx, t.TempDir(), streamID, "127.0.0.1:1", option); err == nil {
				t.Fatal("Open succeeded with invalid encryption option")
			}
		}
		if _, err := TailStream(ctx, "127.0.0.1:1", streamID, 0, WithTailEncryption(nil)); err == nil {
			t.Fatal("TailStream with nil ResolveKey succeeded")
		}
	})
}
