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

package fuse

import (
	"context"
	"sync/atomic"
	"syscall"
	"testing"

	pb "github.com/gke-labs/in-cluster-storage/pkg/api/objectfs/v1alpha1"
	"github.com/hanwen/go-fuse/v2/fuse"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type countingHandleClient struct {
	pb.ObjectFSControllerClient
	openCalls           atomic.Int64
	releaseCalls        atomic.Int64
	failReleaseAttempts atomic.Int64
}

func (c *countingHandleClient) Open(ctx context.Context, request *pb.OpenRequest, opts ...grpc.CallOption) (*pb.OpenResponse, error) {
	c.openCalls.Add(1)
	return c.ObjectFSControllerClient.Open(ctx, request, opts...)
}

func (c *countingHandleClient) Release(ctx context.Context, request *pb.ReleaseRequest, opts ...grpc.CallOption) (*pb.ReleaseResponse, error) {
	c.releaseCalls.Add(1)
	if c.failReleaseAttempts.Add(-1) >= 0 {
		return nil, status.Error(codes.Unavailable, "transient release failure")
	}
	return c.ObjectFSControllerClient.Release(ctx, request, opts...)
}

func TestLocalOpenHandleTracking(t *testing.T) {
	baseClient, cleanup := createTestClient(t)
	defer cleanup()

	t.Run("StandardOpenAndReleaseSkipControllerRPCs", func(t *testing.T) {
		client := &countingHandleClient{ObjectFSControllerClient: baseClient}
		rawFS := NewObjectFS(client, "vol-local-handles-standard", NewNodeCache(1024*1024))
		rawFS.SetConsistencyMode(pb.ConsistencyMode_STANDARD)

		var created fuse.CreateOut
		if status := rawFS.Create(nil, &fuse.CreateIn{
			InHeader: fuse.InHeader{NodeId: fuse.FUSE_ROOT_ID},
			Mode:     0644,
		}, "plain.txt", &created); status != fuse.OK {
			t.Fatalf("Create failed: %v", status)
		}
		if created.OpenOut.Fh == 0 {
			t.Fatal("expected non-zero local handle from Create")
		}
		rawFS.Release(nil, &fuse.ReleaseIn{InHeader: fuse.InHeader{NodeId: created.NodeId}, Fh: created.OpenOut.Fh})

		var opened fuse.OpenOut
		if status := rawFS.Open(nil, &fuse.OpenIn{InHeader: fuse.InHeader{NodeId: created.NodeId}}, &opened); status != fuse.OK {
			t.Fatalf("Open failed: %v", status)
		}
		if opened.Fh == 0 || opened.OpenFlags&fuse.FOPEN_KEEP_CACHE == 0 {
			t.Fatalf("expected non-zero handle and FOPEN_KEEP_CACHE, got fh=%d flags=%x", opened.Fh, opened.OpenFlags)
		}
		rawFS.Release(nil, &fuse.ReleaseIn{InHeader: fuse.InHeader{NodeId: created.NodeId}, Fh: opened.Fh})

		if client.openCalls.Load() != 0 || client.releaseCalls.Load() != 0 {
			t.Fatalf("expected zero Open/Release RPCs on standard volume, got open=%d release=%d",
				client.openCalls.Load(), client.releaseCalls.Load())
		}
	})

	t.Run("UnlinkedOpenFileSurvivesUntilLastCloseAndRetriesRelease", func(t *testing.T) {
		client := &countingHandleClient{ObjectFSControllerClient: baseClient}
		const volumeID = "vol-local-handles-orphan"
		rawFS := NewObjectFS(client, volumeID, NewNodeCache(1024*1024))
		rawFS.SetConsistencyMode(pb.ConsistencyMode_STANDARD)

		var created fuse.CreateOut
		if status := rawFS.Create(nil, &fuse.CreateIn{
			InHeader: fuse.InHeader{NodeId: fuse.FUSE_ROOT_ID},
			Mode:     0644,
		}, "orphan.txt", &created); status != fuse.OK {
			t.Fatalf("Create failed: %v", status)
		}
		inode := created.NodeId
		firstHandle := created.OpenOut.Fh

		var secondOpen fuse.OpenOut
		if status := rawFS.Open(nil, &fuse.OpenIn{InHeader: fuse.InHeader{NodeId: inode}}, &secondOpen); status != fuse.OK {
			t.Fatalf("Open failed: %v", status)
		}
		secondHandle := secondOpen.Fh

		payload := []byte("still readable while open")
		if _, status := rawFS.Write(nil, &fuse.WriteIn{InHeader: fuse.InHeader{NodeId: inode}, Fh: firstHandle}, payload); status != fuse.OK {
			t.Fatalf("Write failed: %v", status)
		}
		if status := rawFS.Flush(nil, &fuse.FlushIn{InHeader: fuse.InHeader{NodeId: inode}, Fh: firstHandle}); status != fuse.OK {
			t.Fatalf("Flush failed: %v", status)
		}
		if status := rawFS.Unlink(nil, &fuse.InHeader{NodeId: fuse.FUSE_ROOT_ID}, "orphan.txt"); status != fuse.OK {
			t.Fatalf("Unlink failed: %v", status)
		}

		// Closing the first of two handles must not call Release or delete the orphan.
		rawFS.Release(nil, &fuse.ReleaseIn{InHeader: fuse.InHeader{NodeId: inode}, Fh: firstHandle})
		if client.releaseCalls.Load() != 0 {
			t.Fatalf("expected 0 Release RPCs while handle remains open, got %d", client.releaseCalls.Load())
		}

		// Force a controller read to prove the orphan and its data still exist server-side.
		rawFS.cache.Clear()
		buffer := make([]byte, len(payload))
		readResult, status := rawFS.Read(nil, &fuse.ReadIn{
			InHeader: fuse.InHeader{NodeId: inode},
			Fh:       secondHandle,
			Size:     uint32(len(buffer)),
		}, buffer)
		if status != fuse.OK {
			t.Fatalf("Read on open orphan failed: %v", status)
		}
		data, _ := readResult.Bytes(buffer)
		if string(data) != string(payload) {
			t.Fatalf("Read on open orphan = %q, want %q", data, payload)
		}

		// Inject 2 transient Unavailable errors on the final Release; retries must free the orphan.
		client.failReleaseAttempts.Store(2)
		rawFS.Release(nil, &fuse.ReleaseIn{InHeader: fuse.InHeader{NodeId: inode}, Fh: secondHandle})
		if client.openCalls.Load() != 0 || client.releaseCalls.Load() != 3 {
			t.Fatalf("expected open=0 release=3 (2 retries + 1 success), got open=%d release=%d",
				client.openCalls.Load(), client.releaseCalls.Load())
		}

		attrResponse, err := baseClient.GetAttr(t.Context(), &pb.GetAttrRequest{VolumeId: volumeID, Inode: inode})
		if err != nil || attrResponse.GetError() != int32(syscall.ENOENT) {
			t.Fatalf("expected orphan inode %d deleted after Release, got err=%v errno=%d", inode, err, attrResponse.GetError())
		}
	})

	t.Run("CloseToOpenStillCallsControllerOpenAndRelease", func(t *testing.T) {
		client := &countingHandleClient{ObjectFSControllerClient: baseClient}
		rawFS := NewObjectFS(client, "vol-local-handles-cto", NewNodeCache(1024*1024))
		rawFS.SetConsistencyMode(pb.ConsistencyMode_CLOSE_TO_OPEN)

		var created fuse.CreateOut
		if status := rawFS.Create(nil, &fuse.CreateIn{
			InHeader: fuse.InHeader{NodeId: fuse.FUSE_ROOT_ID},
			Mode:     0644,
		}, "cto.txt", &created); status != fuse.OK {
			t.Fatalf("Create failed: %v", status)
		}
		var opened fuse.OpenOut
		if status := rawFS.Open(nil, &fuse.OpenIn{InHeader: fuse.InHeader{NodeId: created.NodeId}}, &opened); status != fuse.OK {
			t.Fatalf("Open failed: %v", status)
		}
		rawFS.Release(nil, &fuse.ReleaseIn{InHeader: fuse.InHeader{NodeId: created.NodeId}, Fh: created.OpenOut.Fh})
		rawFS.Release(nil, &fuse.ReleaseIn{InHeader: fuse.InHeader{NodeId: created.NodeId}, Fh: opened.Fh})

		if client.openCalls.Load() != 1 || client.releaseCalls.Load() != 2 {
			t.Fatalf("expected open=1 release=2 on CLOSE_TO_OPEN volume, got open=%d release=%d",
				client.openCalls.Load(), client.releaseCalls.Load())
		}
	})
}
