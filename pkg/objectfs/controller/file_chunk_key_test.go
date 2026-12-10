// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package controller

import (
	"bytes"
	"math"
	"testing"

	pb "github.com/gke-labs/in-cluster-storage/pkg/api/objectfs/v1alpha1"
	"github.com/gke-labs/in-cluster-storage/pkg/sds"
	"google.golang.org/protobuf/proto"
)

func TestFileChunkKeyMatchesExtract(t *testing.T) {
	inodeValues := []uint64{
		0,
		1,
		127,
		128,
		16383,
		16384,
		(1 << 21) - 1,
		1 << 21,
		(1 << 28) - 1,
		1 << 28,
		math.MaxUint32,
		uint64(math.MaxUint32) + 1,
		(1 << 56) - 1,
		1 << 56,
		(1 << 63) - 1,
		1 << 63,
		math.MaxUint64,
	}
	chunkIndexValues := []uint32{
		0,
		1,
		127,
		128,
		16383,
		16384,
		(1 << 21) - 1,
		1 << 21,
		(1 << 28) - 1,
		1 << 28,
		math.MaxUint32 - 1,
		math.MaxUint32,
	}

	descriptor := (&pb.FileChunk{}).ProtoReflect().Descriptor()
	keyFields := pkFileChunk.FieldNumbers()

	for _, inodeID := range inodeValues {
		for _, chunkIndex := range chunkIndexValues {
			want, err := pkFileChunk.Extract(&pb.FileChunk{
				Ino:   proto.Uint64(inodeID),
				Index: proto.Uint32(chunkIndex),
			})
			if err != nil {
				t.Fatalf("pkFileChunk.Extract(%d, %d) failed: %v", inodeID, chunkIndex, err)
			}

			got := fileChunkKey(inodeID, chunkIndex)
			if !bytes.Equal(got.Bytes(), want.Bytes()) {
				t.Fatalf("fileChunkKey(%d, %d) bytes = %x, want %x", inodeID, chunkIndex, got.Bytes(), want.Bytes())
			}
			if got != want {
				t.Fatalf("fileChunkKey(%d, %d) = %q, want %q", inodeID, chunkIndex, got.String(), want.String())
			}
			if err := sds.ValidateKeyBytes(descriptor, keyFields, got.Bytes()); err != nil {
				t.Fatalf("ValidateKeyBytes(%d, %d) failed: %v", inodeID, chunkIndex, err)
			}
		}
	}
}

var (
	fileChunkKeyBenchmarkSink  sds.Key
	fileChunkKeyBenchmarkInode uint64 = 1000
	fileChunkKeyBenchmarkIndex uint32 = 42
)

func BenchmarkFileChunkKey(b *testing.B) {
	inodeID := fileChunkKeyBenchmarkInode
	chunkIndex := fileChunkKeyBenchmarkIndex

	b.Run("Extract", func(b *testing.B) {
		b.ReportAllocs()
		var key sds.Key
		var err error
		for b.Loop() {
			key, err = pkFileChunk.Extract(&pb.FileChunk{
				Ino:   proto.Uint64(inodeID),
				Index: proto.Uint32(chunkIndex),
			})
			if err != nil {
				b.Fatalf("pkFileChunk.Extract failed: %v", err)
			}
		}
		fileChunkKeyBenchmarkSink = key
	})

	b.Run("Direct", func(b *testing.B) {
		b.ReportAllocs()
		var key sds.Key
		for b.Loop() {
			key = fileChunkKey(inodeID, chunkIndex)
		}
		fileChunkKeyBenchmarkSink = key
	})
}
