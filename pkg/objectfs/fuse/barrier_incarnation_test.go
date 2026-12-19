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

package fuse

import (
	"context"
	"sync"
	"syscall"
	"testing"
	"time"

	pb "github.com/gke-labs/in-cluster-storage/pkg/api/objectfs/v1alpha1"
	walpb "github.com/gke-labs/in-cluster-storage/pkg/api/wal/v1alpha1"
	"github.com/gke-labs/in-cluster-storage/pkg/objectfs/controller"
	"github.com/gke-labs/in-cluster-storage/pkg/wal/buffer/buffertest"
	walclient "github.com/gke-labs/in-cluster-storage/pkg/wal/client"
	"github.com/hanwen/go-fuse/v2/fuse"
	"google.golang.org/grpc"
)

// switchableControllerClient forwards ObjectFSControllerClient RPCs to an
// active target client that can be swapped to simulate controller restart or
// failover while keeping the same ObjectFS mount alive.
type switchableControllerClient struct {
	pb.ObjectFSControllerClient
	mu     sync.RWMutex
	target pb.ObjectFSControllerClient
}

func newSwitchableControllerClient(initial pb.ObjectFSControllerClient) *switchableControllerClient {
	return &switchableControllerClient{target: initial}
}

func (c *switchableControllerClient) setTarget(next pb.ObjectFSControllerClient) {
	c.mu.Lock()
	c.target = next
	c.mu.Unlock()
}

func (c *switchableControllerClient) current() pb.ObjectFSControllerClient {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.target
}

func (c *switchableControllerClient) Lookup(ctx context.Context, request *pb.LookupRequest, options ...grpc.CallOption) (*pb.LookupResponse, error) {
	return c.current().Lookup(ctx, request, options...)
}

func (c *switchableControllerClient) Mkdir(ctx context.Context, request *pb.MkdirRequest, options ...grpc.CallOption) (*pb.MkdirResponse, error) {
	return c.current().Mkdir(ctx, request, options...)
}

func (c *switchableControllerClient) CreateFile(ctx context.Context, request *pb.CreateFileRequest, options ...grpc.CallOption) (*pb.CreateFileResponse, error) {
	return c.current().CreateFile(ctx, request, options...)
}

func (c *switchableControllerClient) Fsync(ctx context.Context, request *pb.FsyncRequest, options ...grpc.CallOption) (*pb.FsyncResponse, error) {
	return c.current().Fsync(ctx, request, options...)
}

func newBarrierControllerWithWALDir(
	t *testing.T,
	backend *controller.MemoryBackend,
	bufferTest *buffertest.BufferTest,
	walDirectory string,
	walClient walpb.WalBufferClient,
) (*controller.Server, func()) {
	t.Helper()
	server, err := controller.NewServer(backend,
		controller.WithServerWAL(walDirectory, bufferTest.Target, walclient.Witness),
		controller.WithServerWALClient(walClient),
		controller.WithServerWALDialOptions(bufferTest.DialOpts...),
		controller.WithServerMetadataDir(t.TempDir()),
		controller.WithServerWithoutFsync(),
		controller.WithServerMetadataDurability(pb.MetadataDurability_BARRIER),
	)
	if err != nil {
		t.Fatalf("controller.NewServer failed: %v", err)
	}
	if err := server.Start(t.Context()); err != nil {
		t.Fatalf("server.Start failed: %v", err)
	}
	var closeOnce sync.Once
	closeServer := func() {
		closeOnce.Do(func() {
			if err := server.Close(); err != nil {
				t.Errorf("server.Close failed: %v", err)
			}
		})
	}
	t.Cleanup(closeServer)
	return server, closeServer
}

// TestBarrierFsync_CleanAndSameNodeRestartSucceeds verifies that when
// barrier-mode metadata operations survive a single controller restart — either
// via a clean shutdown draining to the WAL buffer or via a same-node restart
// recovering un-witnessed records from the local WAL directory — the next
// FsyncDir succeeds with OK and no spurious EIO.
func TestBarrierFsync_CleanAndSameNodeRestartSucceeds(t *testing.T) {
	t.Run("clean restart drained to WAL buffer", func(t *testing.T) {
		ctx := t.Context()
		backend := controller.NewMemoryBackend()
		bufferTest, _ := buffertest.Start(ctx, t, buffertest.WithBackend(backend))

		server1, closeServer1 := newDurabilityController(t, backend, bufferTest, nil, pb.MetadataDurability_BARRIER)
		client1, stopTransport1 := dialController(t, server1)
		switchableClient := newSwitchableControllerClient(client1)
		fs := NewObjectFS(switchableClient, "vol-barrier-clean-restart", pb.WriteMode_FSYNC, NewNodeCache(1024*1024))

		// Acknowledge a barrier metadata mutation without calling Fsync on controller 1.
		var directoryOut fuse.EntryOut
		if fuseStatus := fs.Mkdir(nil, &fuse.MkdirIn{
			InHeader: fuse.InHeader{NodeId: fuse.FUSE_ROOT_ID},
			Mode:     0755,
		}, "clean-dir", &directoryOut); fuseStatus != fuse.OK {
			t.Fatalf("Mkdir clean-dir failed: %v", fuseStatus)
		}

		// Cleanly drain and shut down controller 1 so the record reaches the WAL buffer.
		if err := server1.Shutdown(ctx, 5*time.Second, 20*time.Millisecond); err != nil {
			t.Fatalf("server1.Shutdown failed: %v", err)
		}
		stopTransport1()
		closeServer1()

		// Start controller 2 with fresh local WAL/metadata dirs (epoch + 1).
		server2, _ := newDurabilityController(t, backend, bufferTest, nil, pb.MetadataDurability_BARRIER)
		client2, _ := dialController(t, server2)
		switchableClient.setTarget(client2)

		// Immediate successor recovered the op: FsyncDir must succeed without spurious EIO.
		if fuseStatus := fs.FsyncDir(nil, &fuse.FsyncIn{InHeader: fuse.InHeader{NodeId: fuse.FUSE_ROOT_ID}}); fuseStatus != fuse.OK {
			t.Fatalf("FsyncDir after clean restart returned %v, want OK", fuseStatus)
		}
		var lookupOut fuse.EntryOut
		if fuseStatus := fs.Lookup(nil, &fuse.InHeader{NodeId: fuse.FUSE_ROOT_ID}, "clean-dir", &lookupOut); fuseStatus != fuse.OK {
			t.Fatalf("Lookup(clean-dir) after clean restart returned %v, want OK", fuseStatus)
		}
	})

	t.Run("same-node restart recovers un-witnessed local WAL", func(t *testing.T) {
		ctx := t.Context()
		backend := controller.NewMemoryBackend()
		bufferTest, _ := buffertest.Start(ctx, t, buffertest.WithBackend(backend))
		sharedWALDirectory := t.TempDir()

		gate := newGatedWalBufferClient(bufferTest.Client)
		t.Cleanup(gate.abort)

		server1, closeServer1 := newBarrierControllerWithWALDir(t, backend, bufferTest, sharedWALDirectory, gate)
		client1, stopTransport1 := dialController(t, server1)
		switchableClient := newSwitchableControllerClient(client1)
		fs := NewObjectFS(switchableClient, "vol-barrier-samenode-restart", pb.WriteMode_FSYNC, NewNodeCache(1024*1024))

		// Seed the volume durably before holding WAL replication.
		if fuseStatus := fs.FsyncDir(nil, &fuse.FsyncIn{InHeader: fuse.InHeader{NodeId: fuse.FUSE_ROOT_ID}}); fuseStatus != fuse.OK {
			t.Fatalf("initial FsyncDir failed: %v", fuseStatus)
		}

		// Hold WAL replication so Mkdir stays local-only, then crash controller 1.
		gate.setHold(true)
		var directoryOut fuse.EntryOut
		if fuseStatus := fs.Mkdir(nil, &fuse.MkdirIn{
			InHeader: fuse.InHeader{NodeId: fuse.FUSE_ROOT_ID},
			Mode:     0755,
		}, "local-survived", &directoryOut); fuseStatus != fuse.OK {
			t.Fatalf("Mkdir local-survived failed: %v", fuseStatus)
		}
		gate.abort()
		stopTransport1()
		closeServer1()

		// Restart controller 2 on the same WAL directory so it recovers the local record.
		server2, _ := newBarrierControllerWithWALDir(t, backend, bufferTest, sharedWALDirectory, nil)
		client2, _ := dialController(t, server2)
		switchableClient.setTarget(client2)

		// Immediate successor recovered the local record: FsyncDir succeeds and replicates it.
		if fuseStatus := fs.FsyncDir(nil, &fuse.FsyncIn{InHeader: fuse.InHeader{NodeId: fuse.FUSE_ROOT_ID}}); fuseStatus != fuse.OK {
			t.Fatalf("FsyncDir after same-node restart returned %v, want OK", fuseStatus)
		}
		var lookupOut fuse.EntryOut
		if fuseStatus := fs.Lookup(nil, &fuse.InHeader{NodeId: fuse.FUSE_ROOT_ID}, "local-survived", &lookupOut); fuseStatus != fuse.OK {
			t.Fatalf("Lookup(local-survived) after same-node restart returned %v, want OK", fuseStatus)
		}
	})
}

// TestBarrierFsync_FailoverDroppingMetadataFailsOnceWithEIO verifies that in
// barrier mode, a controller failover that drops un-witnessed metadata ops
// causes the next Fsync or FsyncDir to return EIO exactly once (even if a new
// metadata op runs on the replacement controller before the barrier), and then
// clears pending state so subsequent operations succeed.
func TestBarrierFsync_FailoverDroppingMetadataFailsOnceWithEIO(t *testing.T) {
	testCases := []struct {
		name           string
		interleavedOp  bool
		barrierCall    func(fs *ObjectFS, fileInode, lostDirectoryInode uint64) fuse.Status
		wantSecondCall fuse.Status
	}{
		{
			name: "FsyncDir on root",
			barrierCall: func(fs *ObjectFS, _, _ uint64) fuse.Status {
				return fs.FsyncDir(nil, &fuse.FsyncIn{InHeader: fuse.InHeader{NodeId: fuse.FUSE_ROOT_ID}})
			},
			wantSecondCall: fuse.OK,
		},
		{
			name: "Fsync on existing file",
			barrierCall: func(fs *ObjectFS, fileInode, _ uint64) fuse.Status {
				return fs.Fsync(nil, &fuse.FsyncIn{InHeader: fuse.InHeader{NodeId: fileInode}})
			},
			wantSecondCall: fuse.OK,
		},
		{
			name: "FsyncDir on lost directory",
			barrierCall: func(fs *ObjectFS, _, lostDirectoryInode uint64) fuse.Status {
				return fs.FsyncDir(nil, &fuse.FsyncIn{InHeader: fuse.InHeader{NodeId: lostDirectoryInode}})
			},
			wantSecondCall: fuse.ENOENT,
		},
		{
			name:          "interleaved op on new controller before FsyncDir",
			interleavedOp: true,
			barrierCall: func(fs *ObjectFS, _, _ uint64) fuse.Status {
				return fs.FsyncDir(nil, &fuse.FsyncIn{InHeader: fuse.InHeader{NodeId: fuse.FUSE_ROOT_ID}})
			},
			wantSecondCall: fuse.OK,
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			ctx := t.Context()
			backend := controller.NewMemoryBackend()
			bufferTest, _ := buffertest.Start(ctx, t, buffertest.WithBackend(backend))

			gate := newGatedWalBufferClient(bufferTest.Client)
			t.Cleanup(gate.abort)

			server1, closeServer1 := newDurabilityController(t, backend, bufferTest, gate, pb.MetadataDurability_BARRIER)
			client1, stopTransport1 := dialController(t, server1)
			switchableClient := newSwitchableControllerClient(client1)
			fs := NewObjectFS(switchableClient, "vol-barrier-failover", pb.WriteMode_FSYNC, NewNodeCache(1024*1024))

			// Create a durable seed file and confirm durability before simulating loss.
			var fileOut fuse.CreateOut
			if fuseStatus := fs.Create(nil, &fuse.CreateIn{
				InHeader: fuse.InHeader{NodeId: fuse.FUSE_ROOT_ID},
				Mode:     syscall.S_IFREG | 0644,
			}, "seed.txt", &fileOut); fuseStatus != fuse.OK {
				t.Fatalf("Create seed.txt failed: %v", fuseStatus)
			}
			if fuseStatus := fs.FsyncDir(nil, &fuse.FsyncIn{InHeader: fuse.InHeader{NodeId: fuse.FUSE_ROOT_ID}}); fuseStatus != fuse.OK {
				t.Fatalf("initial FsyncDir failed: %v", fuseStatus)
			}

			// Hold WAL replication, then perform a barrier metadata op that succeeds locally.
			gate.setHold(true)
			var lostDirectoryOut fuse.EntryOut
			if fuseStatus := fs.Mkdir(nil, &fuse.MkdirIn{
				InHeader: fuse.InHeader{NodeId: fuse.FUSE_ROOT_ID},
				Mode:     0755,
			}, "unreplicated-dir", &lostDirectoryOut); fuseStatus != fuse.OK {
				t.Fatalf("Mkdir in barrier mode failed: %v", fuseStatus)
			}

			// Crash controller 1 without letting the held record reach the WAL buffer.
			gate.abort()
			stopTransport1()
			closeServer1()

			// Start controller 2 with fresh local WAL/metadata dirs (epoch + 1, recoveredHead < pendingPos).
			server2, _ := newDurabilityController(t, backend, bufferTest, nil, pb.MetadataDurability_BARRIER)
			client2, _ := dialController(t, server2)
			switchableClient.setTarget(client2)

			if testCase.interleavedOp {
				var interleavedOut fuse.EntryOut
				if fuseStatus := fs.Mkdir(nil, &fuse.MkdirIn{
					InHeader: fuse.InHeader{NodeId: fuse.FUSE_ROOT_ID},
					Mode:     0755,
				}, "new-dir", &interleavedOut); fuseStatus != fuse.OK {
					t.Fatalf("Mkdir new-dir on controller 2 failed: %v", fuseStatus)
				}
			}

			// First barrier call after failover dropping un-witnessed metadata must return EIO.
			if got := testCase.barrierCall(fs, fileOut.NodeId, lostDirectoryOut.NodeId); got != fuse.EIO {
				t.Fatalf("first barrier after lost metadata op returned %v, want EIO", got)
			}

			// Confirm the un-replicated directory was dropped by controller 2.
			var lookupOut fuse.EntryOut
			if fuseStatus := fs.Lookup(nil, &fuse.InHeader{NodeId: fuse.FUSE_ROOT_ID}, "unreplicated-dir", &lookupOut); fuseStatus != fuse.ENOENT {
				t.Fatalf("Lookup(unreplicated-dir) on controller 2 returned %v, want ENOENT", fuseStatus)
			}

			// Second barrier call must not be permanently stuck on EIO.
			if got := testCase.barrierCall(fs, fileOut.NodeId, lostDirectoryOut.NodeId); got != testCase.wantSecondCall {
				t.Fatalf("second barrier returned %v, want %v", got, testCase.wantSecondCall)
			}

			// Subsequent metadata work on the new incarnation proceeds normally.
			var afterOut fuse.EntryOut
			if fuseStatus := fs.Mkdir(nil, &fuse.MkdirIn{
				InHeader: fuse.InHeader{NodeId: fuse.FUSE_ROOT_ID},
				Mode:     0755,
			}, "after-failover", &afterOut); fuseStatus != fuse.OK {
				t.Fatalf("Mkdir after failover failed: %v", fuseStatus)
			}
			if fuseStatus := fs.FsyncDir(nil, &fuse.FsyncIn{InHeader: fuse.InHeader{NodeId: fuse.FUSE_ROOT_ID}}); fuseStatus != fuse.OK {
				t.Fatalf("FsyncDir after new work on controller 2 returned %v, want OK", fuseStatus)
			}
			if testCase.interleavedOp {
				if fuseStatus := fs.Lookup(nil, &fuse.InHeader{NodeId: fuse.FUSE_ROOT_ID}, "new-dir", &lookupOut); fuseStatus != fuse.OK {
					t.Fatalf("Lookup(new-dir) returned %v, want OK", fuseStatus)
				}
			}
		})
	}
}

// TestBarrierFsync_DoubleFailoverFailsOnceWithEIO verifies that if two
// controller failovers elapse before FsyncDir runs (currentEpoch == pendingEpoch + 2),
// the barrier conservatively fails once with EIO because recoveredHead on the
// second successor can include writes from the intermediate epoch, and then
// succeeds on the next FsyncDir.
func TestBarrierFsync_DoubleFailoverFailsOnceWithEIO(t *testing.T) {
	ctx := t.Context()
	backend := controller.NewMemoryBackend()
	bufferTest, _ := buffertest.Start(ctx, t, buffertest.WithBackend(backend))

	server1, closeServer1 := newDurabilityController(t, backend, bufferTest, nil, pb.MetadataDurability_BARRIER)
	client1, stopTransport1 := dialController(t, server1)
	switchableClient := newSwitchableControllerClient(client1)
	fs := NewObjectFS(switchableClient, "vol-barrier-double-failover", pb.WriteMode_FSYNC, NewNodeCache(1024*1024))

	// Acknowledge a barrier op on controller 1 (epoch E), without calling Fsync.
	var directoryOut fuse.EntryOut
	if fuseStatus := fs.Mkdir(nil, &fuse.MkdirIn{
		InHeader: fuse.InHeader{NodeId: fuse.FUSE_ROOT_ID},
		Mode:     0755,
	}, "dir-epoch-1", &directoryOut); fuseStatus != fuse.OK {
		t.Fatalf("Mkdir dir-epoch-1 failed: %v", fuseStatus)
	}
	if err := server1.Shutdown(ctx, 5*time.Second, 20*time.Millisecond); err != nil {
		t.Fatalf("server1.Shutdown failed: %v", err)
	}
	stopTransport1()
	closeServer1()

	// Controller 2 opens the volume and claims epoch E+1, then shuts down.
	server2, closeServer2 := newDurabilityController(t, backend, bufferTest, nil, pb.MetadataDurability_BARRIER)
	client2, stopTransport2 := dialController(t, server2)
	switchableClient.setTarget(client2)
	var lookupOut fuse.EntryOut
	if fuseStatus := fs.Lookup(nil, &fuse.InHeader{NodeId: fuse.FUSE_ROOT_ID}, "dir-epoch-1", &lookupOut); fuseStatus != fuse.OK {
		t.Fatalf("Lookup on controller 2 returned %v, want OK", fuseStatus)
	}
	if err := server2.Shutdown(ctx, 5*time.Second, 20*time.Millisecond); err != nil {
		t.Fatalf("server2.Shutdown failed: %v", err)
	}
	stopTransport2()
	closeServer2()

	// Controller 3 opens the volume and claims epoch E+2.
	server3, _ := newDurabilityController(t, backend, bufferTest, nil, pb.MetadataDurability_BARRIER)
	client3, _ := dialController(t, server3)
	switchableClient.setTarget(client3)

	// Two failovers elapsed before FsyncDir: must fail once with EIO.
	if fuseStatus := fs.FsyncDir(nil, &fuse.FsyncIn{InHeader: fuse.InHeader{NodeId: fuse.FUSE_ROOT_ID}}); fuseStatus != fuse.EIO {
		t.Fatalf("first FsyncDir after double failover returned %v, want EIO", fuseStatus)
	}
	// Second FsyncDir succeeds cleanly.
	if fuseStatus := fs.FsyncDir(nil, &fuse.FsyncIn{InHeader: fuse.InHeader{NodeId: fuse.FUSE_ROOT_ID}}); fuseStatus != fuse.OK {
		t.Fatalf("second FsyncDir after double failover returned %v, want OK", fuseStatus)
	}
}
