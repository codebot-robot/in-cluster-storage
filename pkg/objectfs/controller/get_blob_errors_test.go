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

package controller

import (
	"crypto/sha256"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	pb "github.com/gke-labs/in-cluster-storage/pkg/api/objectfs/v1alpha1"
	"github.com/gke-labs/in-cluster-storage/pkg/grpcutil"
	"github.com/gke-labs/in-cluster-storage/pkg/objectfs/blob"
	"github.com/gke-labs/in-cluster-storage/pkg/objectstore/inmemorystorage"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestGetBlob_ErrorCodes(t *testing.T) {
	ctx := t.Context()
	missingSHA := fmt.Sprintf("%x", sha256.Sum256([]byte("absent-blob")))

	t.Run("Absent", func(t *testing.T) {
		server := NewTestServer(t, inmemorystorage.New())
		err := server.GetBlob(&pb.GetBlobRequest{Sha256: missingSHA}, &testGetBlobServer{ctx: ctx})
		if status.Code(err) != codes.NotFound {
			t.Fatalf("GetBlob absent code = %v, want %v (err=%v)", status.Code(err), codes.NotFound, err)
		}
	})

	t.Run("Unavailable", func(t *testing.T) {
		backend := &snapshotFaultBackend{Backend: inmemorystorage.New()}
		server := NewTestServer(t, backend)
		backend.failList.Store(true)
		t.Cleanup(func() { backend.failList.Store(false) })

		err := server.GetBlob(&pb.GetBlobRequest{Sha256: missingSHA}, &testGetBlobServer{ctx: ctx})
		if status.Code(err) != codes.Unavailable {
			t.Fatalf("GetBlob unavailable code = %v, want %v (err=%v)", status.Code(err), codes.Unavailable, err)
		}
		if delay, resend := grpcutil.ResendDelay(err); !resend || delay != time.Second {
			t.Fatalf("ResendDelay(%v) = (%v, %v), want (%v, true)", err, delay, resend, time.Second)
		}
	})

	t.Run("Corrupt", func(t *testing.T) {
		backend := inmemorystorage.New()
		corruptPackKey := "blobs/corrupt-pack-1.pack"
		if _, err := backend.PutObject(ctx, "", corruptPackKey, blob.NewByteStreamFromBytes([]byte("corrupt-pack-bytes"))); err != nil {
			t.Fatalf("PutObject corrupt pack failed: %v", err)
		}

		server := NewTestServer(t, backend)
		err := server.GetBlob(&pb.GetBlobRequest{Sha256: missingSHA}, &testGetBlobServer{ctx: ctx})
		if status.Code(err) != codes.Internal {
			t.Fatalf("GetBlob corrupt code = %v, want %v (err=%v)", status.Code(err), codes.Internal, err)
		}
		message := status.Convert(err).Message()
		wantMessage := fmt.Sprintf("failed to get blob %s", missingSHA)
		if message != wantMessage {
			t.Fatalf("GetBlob corrupt status message = %q, want %q", message, wantMessage)
		}
		if strings.Contains(message, "blobs/") || strings.Contains(message, ".pack") {
			t.Fatalf("GetBlob corrupt status message leaked object key: %q", message)
		}
	})

	t.Run("ChecksumMismatch", func(t *testing.T) {
		backend := inmemorystorage.New()
		encoded, err := blob.EncodeBlob(ctx, blob.NewByteStreamFromBytes([]byte("indexed-blob-payload")), false)
		if err != nil {
			t.Fatalf("EncodeBlob failed: %v", err)
		}

		packPath := filepath.Join(t.TempDir(), "bitrot.pack")
		packHandle, err := os.Create(packPath)
		if err != nil {
			t.Fatalf("Create temp pack failed: %v", err)
		}
		packFile, writeErr := blob.WritePackfile(ctx, packHandle, []*blob.EncodedBlob{encoded})
		closeErr := packHandle.Close()
		if writeErr != nil {
			t.Fatalf("WritePackfile failed: %v", writeErr)
		}
		if closeErr != nil {
			t.Fatalf("Close temp pack failed: %v", closeErr)
		}
		packBytes, err := os.ReadFile(packPath)
		if err != nil {
			t.Fatalf("ReadFile temp pack failed: %v", err)
		}

		packBytes[packFile.Entries[0].DataOffset] ^= 0xFF
		packKey := "blobs/bitrot-pack-1.pack"
		if _, err := backend.PutObject(ctx, "", packKey, blob.NewByteStreamFromBytes(packBytes)); err != nil {
			t.Fatalf("PutObject bitrot pack failed: %v", err)
		}

		server := NewTestServer(t, backend)
		sha := encoded.SHA256Hex()
		listResponse, err := server.ListBlobs(ctx, &pb.ListBlobsRequest{})
		if err != nil {
			t.Fatalf("ListBlobs failed: %v", err)
		}
		if !slices.Contains(listResponse.GetSha256(), sha) {
			t.Fatalf("ListBlobs did not index blob %s: got %v", sha, listResponse.GetSha256())
		}

		err = server.GetBlob(&pb.GetBlobRequest{Sha256: sha}, &testGetBlobServer{ctx: ctx})
		if status.Code(err) != codes.Internal {
			t.Fatalf("GetBlob checksum mismatch code = %v, want %v (err=%v)", status.Code(err), codes.Internal, err)
		}
		message := status.Convert(err).Message()
		wantMessage := fmt.Sprintf("failed to get blob %s", sha)
		if message != wantMessage {
			t.Fatalf("GetBlob checksum mismatch status message = %q, want %q", message, wantMessage)
		}
	})
}
