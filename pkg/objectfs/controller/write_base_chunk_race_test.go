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
	"context"
	"testing"

	pb "github.com/gke-labs/in-cluster-storage/pkg/api/objectfs/v1alpha1"
)

func TestWriteFile_BlockedBaseReadOverlappingTruncateAndPunchHole(t *testing.T) {
	const (
		fileSize    = 2 * lockTestChunkSize
		writeOffset = lockTestChunkSize + 500
	)
	patch := []byte("UPDATED")

	truncate := func(size int64) func(context.Context, *Server, string, uint64) error {
		return func(ctx context.Context, server *Server, volumeID string, inode uint64) error {
			response, err := server.TruncateFile(ctx, &pb.TruncateFileRequest{VolumeId: volumeID, Inode: inode, Size: size})
			return checkRPCError("TruncateFile", response.GetError(), err)
		}
	}
	punchHole := func(offset, length int64) func(context.Context, *Server, string, uint64) error {
		return func(ctx context.Context, server *Server, volumeID string, inode uint64) error {
			response, err := server.PunchHole(ctx, &pb.PunchHoleRequest{
				VolumeId: volumeID, Inode: inode, Offset: offset, Length: length, KeepSize: true,
			})
			return checkRPCError("PunchHole", response.GetError(), err)
		}
	}

	makeTruncated := func(truncateSize int64, extendAfter bool) ([]byte, []byte) {
		afterTruncateSize := max(truncateSize, writeOffset+int64(len(patch)))
		afterWriteSize := truncateSize
		if extendAfter {
			afterTruncateSize = fileSize
			afterWriteSize = fileSize
		}
		// Serial order 1: truncate then write (then optional extend).
		truncateThenWrite := make([]byte, afterTruncateSize)
		copy(truncateThenWrite[:truncateSize], bytes.Repeat([]byte("A"), int(truncateSize)))
		copy(truncateThenWrite[writeOffset:], patch)

		// Serial order 2: write then truncate (then optional extend).
		writeThenTruncate := make([]byte, afterWriteSize)
		full := bytes.Repeat([]byte("A"), fileSize)
		copy(full[writeOffset:], patch)
		copy(writeThenTruncate[:truncateSize], full[:truncateSize])
		return truncateThenWrite, writeThenTruncate
	}
	makeHoled := func(holeStart, holeEnd int64) ([]byte, []byte) {
		holeThenWrite := bytes.Repeat([]byte("A"), fileSize)
		clear(holeThenWrite[holeStart:holeEnd])
		copy(holeThenWrite[writeOffset:], patch)

		writeThenHole := bytes.Repeat([]byte("A"), fileSize)
		copy(writeThenHole[writeOffset:], patch)
		clear(writeThenHole[holeStart:holeEnd])
		return holeThenWrite, writeThenHole
	}

	testCases := []struct {
		name           string
		extendAfter    bool
		concurrentCall func(context.Context, *Server, string, uint64) error
		serialOrders   func() ([]byte, []byte)
	}{
		{
			name:           "TruncateInsideChunk",
			extendAfter:    true,
			concurrentCall: truncate(lockTestChunkSize + 1000),
			serialOrders:   func() ([]byte, []byte) { return makeTruncated(lockTestChunkSize+1000, true) },
		},
		{
			name:           "TruncateBeforeWrite",
			extendAfter:    true,
			concurrentCall: truncate(lockTestChunkSize),
			serialOrders:   func() ([]byte, []byte) { return makeTruncated(lockTestChunkSize, true) },
		},
		{
			name:           "TruncateToSmallSize",
			extendAfter:    false,
			concurrentCall: truncate(1000),
			serialOrders:   func() ([]byte, []byte) { return makeTruncated(1000, false) },
		},
		{
			name:           "PunchHolePartialChunk",
			concurrentCall: punchHole(lockTestChunkSize+100, 200),
			serialOrders:   func() ([]byte, []byte) { return makeHoled(lockTestChunkSize+100, lockTestChunkSize+300) },
		},
		{
			name:           "PunchHoleFullChunk",
			concurrentCall: punchHole(lockTestChunkSize, lockTestChunkSize),
			serialOrders:   func() ([]byte, []byte) { return makeHoled(lockTestChunkSize, fileSize) },
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			ctx := t.Context()
			volumeID := "write-overlap-" + testCase.name
			server, volume, backend, targetInode, _ := setupEvictedLockTestFile(t, volumeID, fileSize)

			release, wait := startBlockedOperation(t, backend, func() error {
				return writeTestFile(ctx, server, volumeID, targetInode, writeOffset, patch, false)
			})
			if err := testCase.concurrentCall(ctx, server, volumeID, targetInode); err != nil {
				t.Fatal(err)
			}
			release()
			wait()

			if err := fsyncTestFile(ctx, server, volumeID, targetInode); err != nil {
				t.Fatal(err)
			}
			if testCase.extendAfter {
				if err := truncate(fileSize)(ctx, server, volumeID, targetInode); err != nil {
					t.Fatal(err)
				}
			}

			data, totalSize, _, err := volume.ReadFile(ctx, targetInode, 0, fileSize)
			if err != nil {
				t.Fatalf("ReadFile failed: %v", err)
			}
			firstSerial, secondSerial := testCase.serialOrders()
			if totalSize != int64(len(data)) {
				t.Fatalf("ReadFile totalSize=%d, len(data)=%d", totalSize, len(data))
			}
			if !bytes.Equal(data, firstSerial) && !bytes.Equal(data, secondSerial) {
				t.Fatalf("final content matched neither serial order (got size=%d, want %d or %d)",
					totalSize, len(firstSerial), len(secondSerial))
			}
		})
	}
}
