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

package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	pb "github.com/gke-labs/in-cluster-storage/pkg/api/objectfs/v1alpha1"
	"github.com/gke-labs/in-cluster-storage/pkg/objectfs/controller"
	"github.com/gke-labs/in-cluster-storage/pkg/objectfs/controller/controllertest"
	"github.com/gke-labs/in-cluster-storage/pkg/wal/streamserver/streamservertest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

type recordedLeaseCall struct {
	method  string
	leaseID string
	mountID string
}

type leaseLostHarness struct {
	driver *objectFSDriver
	server *controller.Server
	client pb.ObjectFSControllerClient
	mu     sync.Mutex
	calls  []recordedLeaseCall
}

func leaseLostStatusError(t *testing.T, detail *pb.LeaseLost) error {
	t.Helper()
	grpcStatus, err := status.New(codes.FailedPrecondition, "exclusive lease lost").WithDetails(detail)
	if err != nil {
		t.Fatalf("WithDetails(LeaseLost): %v", err)
	}
	return grpcStatus.Err()
}

func newLeaseLostHarness(t *testing.T, inject func(method, leaseID string) *pb.LeaseLost) *leaseLostHarness {
	t.Helper()
	return newLeaseLostHarnessWithOptions(t, inject, nil)
}

func newLeaseLostHarnessWithOptions(t *testing.T, inject func(method, leaseID string) *pb.LeaseLost, serverOptions []controller.ServerOption) *leaseLostHarness {
	t.Helper()
	harness := &leaseLostHarness{server: controllertest.NewTestServer(controller.NewMemoryBackend(), serverOptions...)}
	listener := bufconn.Listen(1024 * 1024)
	grpcServer := grpc.NewServer()
	pb.RegisterObjectFSControllerServer(grpcServer, harness.server)
	go func() {
		if err := grpcServer.Serve(listener); err != nil && !errors.Is(err, net.ErrClosed) {
			t.Logf("grpc server: %v", err)
		}
	}()
	connection, err := grpc.NewClient("passthrough://bufnet",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return listener.Dial() }),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithUnaryInterceptor(func(callCtx context.Context, fullMethod string, request, reply any, clientConnection *grpc.ClientConn, invoker grpc.UnaryInvoker, options ...grpc.CallOption) error {
			method := fullMethod[strings.LastIndex(fullMethod, "/")+1:]
			var leaseID, mountID string
			if leaseHolder, ok := request.(interface{ GetLeaseId() string }); ok {
				leaseID = leaseHolder.GetLeaseId()
			}
			if mounter, ok := request.(interface{ GetMountId() string }); ok {
				mountID = mounter.GetMountId()
			}
			harness.mu.Lock()
			harness.calls = append(harness.calls, recordedLeaseCall{method: method, leaseID: leaseID, mountID: mountID})
			harness.mu.Unlock()
			if inject != nil {
				if lost := inject(method, leaseID); lost != nil {
					return leaseLostStatusError(t, lost)
				}
			}
			return invoker(callCtx, fullMethod, request, reply, clientConnection, options...)
		}),
	)
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}
	harness.client = pb.NewObjectFSControllerClient(connection)
	harness.driver = &objectFSDriver{
		nodeID: "node-1", cacheDir: t.TempDir(), rpcTimeout: 5 * time.Second,
		renewInterval: time.Hour, client: harness.client, mounts: make(map[string]*activeMount),
	}
	t.Cleanup(func() {
		harness.driver.mu.Lock()
		mounts := make([]*activeMount, 0, len(harness.driver.mounts))
		for target, mountInfo := range harness.driver.mounts {
			mounts = append(mounts, mountInfo)
			delete(harness.driver.mounts, target)
		}
		harness.driver.mu.Unlock()
		for _, mountInfo := range mounts {
			if mountInfo.cancelFunc != nil {
				mountInfo.cancelFunc()
			}
			if mountInfo.syncWg != nil {
				mountInfo.syncWg.Wait()
			}
			if mountInfo.renewCancel != nil {
				mountInfo.renewCancel()
			}
			if mountInfo.renewWg != nil {
				mountInfo.renewWg.Wait()
			}
		}
		if closeErr := connection.Close(); closeErr != nil {
			t.Errorf("close connection: %v", closeErr)
		}
		grpcServer.Stop()
		if closeErr := harness.server.Close(); closeErr != nil {
			t.Errorf("close server: %v", closeErr)
		}
	})
	return harness
}

func (h *leaseLostHarness) callIndex(method, leaseID, mountID string) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	for index, call := range h.calls {
		if call.method == method && (leaseID == "" || call.leaseID == leaseID) && (mountID == "" || call.mountID == mountID) {
			return index
		}
	}
	return -1
}

func (h *leaseLostHarness) setupVolume(t *testing.T, volumeID, fileName, content string, metadata *mountMetadata) string {
	t.Helper()
	volumeDirectory := filepath.Join(h.driver.cacheDir, volumeID)
	for _, subdirectory := range []string{"lower", "upper"} {
		if err := os.MkdirAll(filepath.Join(volumeDirectory, subdirectory), 0755); err != nil {
			t.Fatalf("MkdirAll %s: %v", subdirectory, err)
		}
	}
	if fileName != "" {
		if err := os.WriteFile(filepath.Join(volumeDirectory, "upper", fileName), []byte(content), 0644); err != nil {
			t.Fatalf("WriteFile %s: %v", fileName, err)
		}
	}
	if metadata != nil {
		if err := saveMountMetadata(t.Context(), volumeDirectory, *metadata); err != nil {
			t.Fatalf("saveMountMetadata: %v", err)
		}
	}
	return volumeDirectory
}

func (h *leaseLostHarness) setAsideDirs(t *testing.T, volumeID string) []string {
	t.Helper()
	entries, err := os.ReadDir(h.driver.cacheDir)
	if err != nil {
		t.Fatalf("ReadDir: %v", err)
	}
	var matches []string
	for _, entry := range entries {
		if entry.IsDir() && strings.HasPrefix(entry.Name(), volumeID+setAsideSuffix) {
			matches = append(matches, filepath.Join(h.driver.cacheDir, entry.Name()))
		}
	}
	return matches
}

func TestLeaseLostDetectorAndSetAside(t *testing.T) {
	detail := &pb.LeaseLost{VolumeId: "vol-1", PresentedLeaseId: "lease-old", CurrentLeaseId: "lease-new", HolderNodeId: "node-2"}
	typedErr := leaseLostStatusError(t, detail)
	for _, testCase := range []struct {
		name     string
		err      error
		wantLost bool
	}{
		{"nil", nil, false},
		{"plain", errors.New("LeaseLost"), false},
		{"bare FailedPrecondition", status.Error(codes.FailedPrecondition, "lease lost"), false},
		{"direct", typedErr, true},
		{"wrapped", fmt.Errorf("replay: %w", fmt.Errorf("create: %w", typedErr)), true},
		{"joined", errors.Join(status.Error(codes.FailedPrecondition, "other"), typedErr), true},
	} {
		lost, ok := leaseLost(testCase.err)
		if ok != testCase.wantLost || (ok && (lost.GetCurrentLeaseId() != "lease-new" || lost.GetHolderNodeId() != "node-2")) {
			t.Fatalf("%s: leaseLost = (%+v, %v), want ok=%v", testCase.name, lost, ok, testCase.wantLost)
		}
	}

	volumeDirectory := filepath.Join(t.TempDir(), "vol-aside")
	if err := os.MkdirAll(filepath.Join(volumeDirectory, "upper"), 0755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	if err := os.WriteFile(filepath.Join(volumeDirectory, "upper", "file.txt"), []byte("saved"), 0644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	destination, err := setAside(t.Context(), volumeDirectory)
	if err != nil || !strings.HasPrefix(filepath.Base(destination), "vol-aside"+setAsideSuffix) {
		t.Fatalf("setAside = (%q, %v)", destination, err)
	}
	if data, readErr := os.ReadFile(filepath.Join(destination, "upper", "file.txt")); readErr != nil || string(data) != "saved" {
		t.Fatalf("set-aside file = (%q, %v)", data, readErr)
	}
	if empty, err := setAside(t.Context(), volumeDirectory); err != nil || empty != "" {
		t.Fatalf("setAside missing = (%q, %v), want empty/nil", empty, err)
	}
}

func TestStartExclusiveLocalSync_LeaseLostCancelsLoops(t *testing.T) {
	const volumeID = "vol-sync-lost"
	detail := &pb.LeaseLost{VolumeId: volumeID, PresentedLeaseId: "lease-4", CurrentLeaseId: "lease-5", HolderNodeId: "node-other"}
	for _, testCase := range []struct {
		name               string
		checkpointInterval time.Duration
		renewInterval      time.Duration
		lostMethod         string
		triggerCheckpoint  bool
	}{
		{"periodic checkpoint", 20 * time.Millisecond, time.Hour, "CreateFile", false},
		{"WatchVolume requested checkpoint", 0, time.Hour, "CreateFile", true},
		{"renew loop", 0, 20 * time.Millisecond, "RenewExclusive", false},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			harness := newLeaseLostHarness(t, func(method, _ string) *pb.LeaseLost {
				if method == testCase.lostMethod {
					return detail
				}
				return nil
			})
			harness.driver.renewInterval = testCase.renewInterval
			volumeDirectory := harness.setupVolume(t, volumeID, "dirty.txt", "local writes", nil)

			var syncGroup, renewGroup, triggerGroup sync.WaitGroup
			watchCtx, watchCancel := context.WithCancel(t.Context())
			defer watchCancel()
			renewCtx, renewCancel := context.WithCancel(t.Context())
			defer renewCancel()
			harness.driver.startExclusiveLocalSync(
				watchCtx, watchCancel, &syncGroup, renewCtx, renewCancel, &renewGroup,
				harness.client, volumeID, volumeDirectory, "/mnt/target", testCase.checkpointInterval, "lease-4",
			)
			if testCase.triggerCheckpoint {
				triggerGroup.Add(1)
				go func() {
					defer triggerGroup.Done()
					for watchCtx.Err() == nil {
						attemptCtx, attemptCancel := context.WithTimeout(watchCtx, 50*time.Millisecond)
						if _, checkpointErr := harness.server.Checkpoint(attemptCtx, &pb.CheckpointRequest{VolumeId: volumeID}); checkpointErr != nil && !errors.Is(checkpointErr, context.Canceled) && !errors.Is(checkpointErr, context.DeadlineExceeded) {
							t.Logf("Checkpoint attempt: %v", checkpointErr)
						}
						attemptCancel()
					}
				}()
			}

			done := make(chan struct{})
			go func() { syncGroup.Wait(); renewGroup.Wait(); triggerGroup.Wait(); close(done) }()
			select {
			case <-done:
			case <-time.After(5 * time.Second):
				watchCancel()
				renewCancel()
				t.Fatal("loops did not cancel on LeaseLost")
			}
			if watchCtx.Err() == nil || renewCtx.Err() == nil {
				t.Fatalf("expected both contexts canceled: watch=%v renew=%v", watchCtx.Err(), renewCtx.Err())
			}
			if _, err := os.Stat(filepath.Join(volumeDirectory, "upper", "dirty.txt")); err != nil || len(harness.setAsideDirs(t, volumeID)) != 0 {
				t.Fatalf("expected mounted volumeDirectory untouched, stat err=%v", err)
			}
		})
	}
}

func TestUnpublishExclusiveLocal_LeaseLostSetsAsideAndSkipsRelease(t *testing.T) {
	const volumeID = "vol-unpublish-lost"
	detail := &pb.LeaseLost{VolumeId: volumeID, PresentedLeaseId: "lease-5", CurrentLeaseId: "lease-6", HolderNodeId: "node-other"}
	for _, testCase := range []struct {
		name        string
		acquireHold bool
		lostMethod  string
	}{
		{"commitUpper returns LeaseLost", true, "CreateFile"},
		{"RenewExclusive returns LeaseLost", false, "RenewExclusive"},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			ctx := t.Context()
			harness := newLeaseLostHarness(t, func(method, _ string) *pb.LeaseLost {
				if method == testCase.lostMethod {
					return detail
				}
				return nil
			})
			volumeDirectory := harness.setupVolume(t, volumeID, "dirty.txt", "preserved upper", nil)
			targetPath := filepath.Join(t.TempDir(), "target")
			leaseID := "lease-5"
			if testCase.acquireHold {
				acquireResponse, err := harness.server.AcquireExclusive(ctx, &pb.AcquireExclusiveRequest{VolumeId: volumeID, NodeId: "node-1", MountId: targetPath})
				if err != nil {
					t.Fatalf("AcquireExclusive: %v", err)
				}
				leaseID = acquireResponse.GetHold().GetLeaseId()
			}
			var syncGroup, renewGroup sync.WaitGroup
			watchCtx, watchCancel := context.WithCancel(ctx)
			renewCtx, renewCancel := context.WithCancel(ctx)
			harness.driver.startExclusiveLocalSync(watchCtx, watchCancel, &syncGroup, renewCtx, renewCancel, &renewGroup, harness.client, volumeID, volumeDirectory, targetPath, 0, leaseID)
			mountInfo := &activeMount{
				volumeID: volumeID, mode: "exclusive-local", volumeDir: volumeDirectory, mountID: targetPath, leaseID: leaseID,
				cancelFunc: watchCancel, syncWg: &syncGroup, renewCancel: renewCancel, renewWg: &renewGroup,
			}

			response, err := harness.driver.unpublishExclusiveLocal(ctx, &csi.NodeUnpublishVolumeRequest{VolumeId: volumeID, TargetPath: targetPath}, volumeID, volumeDirectory, mountInfo)
			if err != nil || response == nil || renewCtx.Err() == nil {
				t.Fatalf("unpublish = (%v, %v), renewCtx=%v", response, err, renewCtx.Err())
			}
			matches := harness.setAsideDirs(t, volumeID)
			if len(matches) != 1 || harness.callIndex("ReleaseExclusive", "", "") != -1 {
				t.Fatalf("expected 1 set-aside dir and no ReleaseExclusive, dirs=%v", matches)
			}
			if data, readErr := os.ReadFile(filepath.Join(matches[0], "upper", "dirty.txt")); readErr != nil || string(data) != "preserved upper" {
				t.Fatalf("set-aside file = (%q, %v)", data, readErr)
			}
		})
	}
}

func TestPublishExclusiveLocal_LeftoverRecoveryOrderingAndGuards(t *testing.T) {
	publish := func(t *testing.T, ctx context.Context, driver *objectFSDriver, volumeID, targetPath string) {
		t.Helper()
		_, err := driver.NodePublishVolume(ctx, newExclusiveLocalPublishRequest(volumeID, targetPath))
		if err == nil {
			t.Cleanup(func() {
				if _, unpublishErr := driver.NodeUnpublishVolume(context.WithoutCancel(ctx), &csi.NodeUnpublishVolumeRequest{VolumeId: volumeID, TargetPath: targetPath}); unpublishErr != nil {
					t.Errorf("cleanup unpublish: %v", unpublishErr)
				}
			})
		} else if !strings.Contains(err.Error(), "operation not permitted") && !strings.Contains(err.Error(), "permission denied") && !strings.Contains(err.Error(), "invalid argument") {
			t.Fatalf("NodePublishVolume: %v", err)
		}
	}

	t.Run("commits under old lease ID and releases before AcquireExclusive", func(t *testing.T) {
		const volumeID, previousMountID = "vol-leftover-order", "/old/mount"
		harness := newLeaseLostHarness(t, nil)
		acquiredPrevious, err := harness.server.AcquireExclusive(t.Context(), &pb.AcquireExclusiveRequest{
			VolumeId: volumeID, NodeId: "node-1", MountId: previousMountID,
		})
		if err != nil {
			t.Fatalf("AcquireExclusive setup: %v", err)
		}
		previousLeaseID := acquiredPrevious.GetHold().GetLeaseId()
		harness.setupVolume(t, volumeID, "leftover.txt", "old-session", &mountMetadata{
			Mode: "exclusive-local", VolumeID: volumeID, TargetPath: previousMountID, LeaseID: previousLeaseID,
		})
		publish(t, t.Context(), harness.driver, volumeID, filepath.Join(t.TempDir(), "target"))

		createIndex := harness.callIndex("CreateFile", previousLeaseID, "")
		releaseIndex := harness.callIndex("ReleaseExclusive", previousLeaseID, previousMountID)
		acquireIndex := harness.callIndex("AcquireExclusive", "", "")
		if !(createIndex != -1 && createIndex < releaseIndex && releaseIndex < acquireIndex) {
			t.Fatalf("expected CreateFile < ReleaseExclusive(old) < AcquireExclusive, indices=%d,%d,%d", createIndex, releaseIndex, acquireIndex)
		}
	})

	t.Run("sets aside on LeaseLost before acquiring fresh lease", func(t *testing.T) {
		ctx := t.Context()
		const volumeID, previousLeaseID = "vol-leftover-lost", "lease-prev"
		harness := newLeaseLostHarness(t, func(method, leaseID string) *pb.LeaseLost {
			if method == "CreateFile" && leaseID == previousLeaseID {
				return &pb.LeaseLost{VolumeId: volumeID, PresentedLeaseId: previousLeaseID, CurrentLeaseId: "lease-other", HolderNodeId: "node-2"}
			}
			return nil
		})
		volumeDirectory := harness.setupVolume(t, volumeID, "stale.txt", "lost-session", &mountMetadata{
			Mode: "exclusive-local", VolumeID: volumeID, TargetPath: "/old/mount", LeaseID: previousLeaseID,
		})
		publish(t, ctx, harness.driver, volumeID, filepath.Join(t.TempDir(), "target"))

		createIndex := harness.callIndex("CreateFile", previousLeaseID, "")
		acquireIndex := harness.callIndex("AcquireExclusive", "", "")
		if createIndex == -1 || acquireIndex == -1 || createIndex >= acquireIndex || len(harness.setAsideDirs(t, volumeID)) != 1 {
			t.Fatalf("expected CreateFile < AcquireExclusive and 1 set-aside dir, dirs=%v", harness.setAsideDirs(t, volumeID))
		}
		if fresh, found, err := loadMountMetadata(ctx, volumeDirectory); err != nil || !found || fresh.LeaseID == "" || fresh.LeaseID == previousLeaseID {
			t.Fatalf("fresh mount.json = (%+v, %v, %v)", fresh, found, err)
		}
		if lookupResponse, err := harness.client.Lookup(ctx, &pb.LookupRequest{VolumeId: volumeID, ParentInode: 1, Name: "stale.txt"}); err != nil || lookupResponse.GetError() != int32(syscall.ENOENT) {
			t.Fatalf("expected stale.txt uncommitted (ENOENT), got (%v, %v)", lookupResponse, err)
		}
	})

	t.Run("rejects concurrent publish while active or still mounted locally", func(t *testing.T) {
		ctx := t.Context()
		const volumeID = "vol-live-local"
		harness := newLeaseLostHarness(t, nil)
		volumeDirectory := harness.setupVolume(t, volumeID, "live.txt", "live-data", nil)
		harness.driver.mounts["/existing/target"] = &activeMount{volumeID: volumeID, leaseID: "lease-live"}

		if _, err := harness.driver.NodePublishVolume(ctx, newExclusiveLocalPublishRequest(volumeID, filepath.Join(t.TempDir(), "second"))); status.Code(err) != codes.Aborted || harness.callIndex("CreateFile", "", "") != -1 {
			t.Fatalf("active mount guard: err=%v, want Aborted and no replay", err)
		}
		if notMount, mountErr := isNotMountPoint("/dev/shm"); mountErr == nil && !notMount {
			harness.driver.mounts = make(map[string]*activeMount)
			harness.setupVolume(t, volumeID, "live.txt", "live-data", &mountMetadata{
				Mode: "exclusive-local", VolumeID: volumeID, TargetPath: "/dev/shm", LeaseID: "lease-live",
			})
			if _, err := harness.driver.NodePublishVolume(ctx, newExclusiveLocalPublishRequest(volumeID, filepath.Join(t.TempDir(), "third"))); status.Code(err) != codes.Aborted || harness.callIndex("CreateFile", "", "") != -1 {
				t.Fatalf("mounted previous target guard: err=%v, want Aborted and no replay", err)
			}
		}
		if _, statErr := os.Stat(filepath.Join(volumeDirectory, "upper", "live.txt")); statErr != nil {
			t.Fatalf("expected live upper preserved: %v", statErr)
		}
	})
}

func TestReadoptExclusiveLocalMounts_RenewsPersistedLeaseAndSkipsLeaseLost(t *testing.T) {
	const targetPath = "/dev/shm"
	if notMount, err := isNotMountPoint(targetPath); err != nil || notMount {
		t.Skipf("skipping: %s is not a mount point", targetPath)
	}
	for _, injectLost := range []bool{false, true} {
		t.Run(fmt.Sprintf("leaseLost=%v", injectLost), func(t *testing.T) {
			ctx := t.Context()
			const volumeID = "vol-readopt"
			harness := newLeaseLostHarness(t, func(method, leaseID string) *pb.LeaseLost {
				if injectLost && method == "RenewExclusive" {
					return &pb.LeaseLost{VolumeId: volumeID, PresentedLeaseId: leaseID, CurrentLeaseId: "lease-other", HolderNodeId: "node-2"}
				}
				return nil
			})
			persistedLeaseID := "lease-stale"
			if !injectLost {
				acquireResponse, err := harness.server.AcquireExclusive(ctx, &pb.AcquireExclusiveRequest{VolumeId: volumeID, NodeId: "node-1", MountId: targetPath})
				if err != nil {
					t.Fatalf("AcquireExclusive setup: %v", err)
				}
				persistedLeaseID = acquireResponse.GetHold().GetLeaseId()
			}
			harness.setupVolume(t, volumeID, "", "", &mountMetadata{Mode: "exclusive-local", VolumeID: volumeID, TargetPath: targetPath, LeaseID: persistedLeaseID})
			harness.setupVolume(t, volumeID+setAsideSuffix+"20261221T000000.000000000Z", "", "", &mountMetadata{Mode: "exclusive-local", VolumeID: volumeID, TargetPath: targetPath})

			if err := harness.driver.readoptExclusiveLocalMounts(ctx); err != nil {
				t.Fatalf("readoptExclusiveLocalMounts: %v", err)
			}
			harness.driver.mu.Lock()
			mountInfo, adopted := harness.driver.mounts[targetPath]
			harness.driver.mu.Unlock()
			if injectLost && adopted {
				t.Fatal("expected mount NOT adopted on LeaseLost")
			}
			if !injectLost && (!adopted || mountInfo.leaseID != persistedLeaseID) {
				t.Fatalf("expected mount adopted with lease %q, got adopted=%v mountInfo=%+v", persistedLeaseID, adopted, mountInfo)
			}
			if harness.callIndex("RenewExclusive", persistedLeaseID, "") == -1 || harness.callIndex("AcquireExclusive", "", "") != -1 {
				t.Fatalf("expected RenewExclusive(lease=%q) without AcquireExclusive", persistedLeaseID)
			}
		})
	}
}

func TestExclusiveLocal_LeaseLostStopsCheckpointsAndKeepsUpperAside(t *testing.T) {
	ctx := t.Context()
	clock := streamservertest.NewFakeClock(time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC))
	harness := newLeaseLostHarnessWithOptions(t, nil, []controller.ServerOption{
		controller.WithExclusiveLeaseTTL(10 * time.Second),
		controller.WithServerClock(clock),
	})
	harness.driver.nodeID = "node-a"

	const volumeID = "vol-e2e-lease-lost"
	targetA := filepath.Join(t.TempDir(), "target-a")

	// Node A acquires a lease and stages uncommitted local writes in upper/.
	acquiredA, err := harness.client.AcquireExclusive(ctx, &pb.AcquireExclusiveRequest{
		VolumeId: volumeID, NodeId: "node-a", MountId: targetA,
	})
	leaseA := acquiredA.GetHold().GetLeaseId()
	if err != nil || leaseA == "" {
		t.Fatalf("Node A AcquireExclusive: resp=%+v err=%v", acquiredA, err)
	}
	volumeDirA := harness.setupVolume(t, volumeID, "only-a.txt", "uncommitted-from-a", &mountMetadata{
		Mode: "exclusive-local", VolumeID: volumeID, TargetPath: targetA, LeaseID: leaseA,
	})
	if err := os.WriteFile(filepath.Join(volumeDirA, "upper", "shared.txt"), []byte("stale-from-node-a"), 0644); err != nil {
		t.Fatalf("write upper shared.txt: %v", err)
	}

	// Lease expires; Node B takes over with a fresh lease_id and writes shared.txt on the controller.
	clock.Advance(11 * time.Second)
	acquiredB, err := harness.client.AcquireExclusive(ctx, &pb.AcquireExclusiveRequest{
		VolumeId: volumeID, NodeId: "node-b", MountId: "/mnt/node-b",
	})
	leaseB := acquiredB.GetHold().GetLeaseId()
	if err != nil || leaseB == "" || leaseB == leaseA {
		t.Fatalf("Node B AcquireExclusive: resp=%+v err=%v", acquiredB, err)
	}
	createdB, err := harness.client.CreateFile(ctx, &pb.CreateFileRequest{
		VolumeId: volumeID, ParentInode: 1, Name: "shared.txt", Mode: 0644,
		InitialContent: []byte("authoritative-from-node-b"), NoHandle: true, LeaseId: leaseB,
	})
	if err != nil || createdB.GetError() != 0 {
		t.Fatalf("Node B CreateFile: resp=%+v err=%v", createdB, err)
	}

	// Node A's checkpoint loop receives real controller LeaseLost and cancels both sync and renew loops.
	syncCtx, syncCancel := context.WithCancel(ctx)
	defer syncCancel()
	renewCtx, renewCancel := context.WithCancel(ctx)
	defer renewCancel()
	var syncWg, renewWg sync.WaitGroup
	harness.driver.startExclusiveLocalSync(syncCtx, syncCancel, &syncWg, renewCtx, renewCancel, &renewWg, harness.client, volumeID, volumeDirA, targetA, 25*time.Millisecond, leaseA)
	waitLoopsStopped(t, &syncWg, &renewWg, syncCtx, renewCtx)

	// Node A unpublishes: real controller LeaseLost sets aside upper/ to *.lost-* and preserves Node B's state.
	mountInfoA := &activeMount{
		volumeID: volumeID, mode: "exclusive-local", volumeDir: volumeDirA, mountID: targetA,
		leaseID: leaseA, cancelFunc: syncCancel, syncWg: &syncWg, renewCancel: renewCancel, renewWg: &renewWg,
	}
	if _, err := harness.driver.unpublishExclusiveLocal(ctx, &csi.NodeUnpublishVolumeRequest{
		VolumeId: volumeID, TargetPath: targetA,
	}, volumeID, volumeDirA, mountInfoA); err != nil {
		t.Fatalf("Node A unpublishExclusiveLocal: %v", err)
	}
	assertNodeASetAsideAndNodeBIntact(ctx, t, harness, volumeID, volumeDirA, createdB.GetAttr().GetInode().GetIno(), leaseB)
}

func waitLoopsStopped(t *testing.T, syncWg, renewWg *sync.WaitGroup, syncCtx, renewCtx context.Context) {
	t.Helper()
	waitDone := make(chan struct{})
	go func() {
		syncWg.Wait()
		renewWg.Wait()
		close(waitDone)
	}()
	select {
	case <-waitDone:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for Node A checkpoint and renew loops to stop on real LeaseLost")
	}
	if syncCtx.Err() == nil || renewCtx.Err() == nil {
		t.Fatalf("expected syncCtx and renewCtx canceled after LeaseLost, got sync=%v renew=%v", syncCtx.Err(), renewCtx.Err())
	}
}

func assertNodeASetAsideAndNodeBIntact(ctx context.Context, t *testing.T, harness *leaseLostHarness, volumeID, volumeDirA string, sharedInode uint64, leaseB string) {
	t.Helper()
	if _, err := os.Stat(volumeDirA); !os.IsNotExist(err) {
		t.Fatalf("expected original volumeDirA moved aside, stat err=%v", err)
	}
	setAsideDirs := harness.setAsideDirs(t, volumeID)
	if len(setAsideDirs) != 1 {
		t.Fatalf("expected 1 set-aside dir for %s, got %v", volumeID, setAsideDirs)
	}
	preserved, err := os.ReadFile(filepath.Join(setAsideDirs[0], "upper", "only-a.txt"))
	if err != nil || string(preserved) != "uncommitted-from-a" {
		t.Fatalf("set-aside upper/only-a.txt = (%q, %v), want %q", string(preserved), err, "uncommitted-from-a")
	}
	holdResponse, err := harness.client.GetExclusiveHold(ctx, &pb.GetExclusiveHoldRequest{VolumeId: volumeID})
	if err != nil || holdResponse.GetHold().GetNodeId() != "node-b" || holdResponse.GetHold().GetLeaseId() != leaseB {
		t.Fatalf("expected Node B lease (%q) intact, got resp=%+v err=%v", leaseB, holdResponse, err)
	}
	readResponse, err := harness.client.ReadFile(ctx, &pb.ReadFileRequest{
		VolumeId: volumeID, Inode: sharedInode, Offset: 0, Size: 128,
	})
	if err != nil || readResponse.GetError() != 0 || string(readResponse.GetData()) != "authoritative-from-node-b" {
		t.Fatalf("Node B shared.txt corrupted: data=%q errno=%d err=%v", string(readResponse.GetData()), readResponse.GetError(), err)
	}
	lookupA, err := harness.client.Lookup(ctx, &pb.LookupRequest{VolumeId: volumeID, ParentInode: 1, Name: "only-a.txt"})
	if err != nil || lookupA.GetError() != int32(syscall.ENOENT) {
		t.Fatalf("expected Node A only-a.txt absent (ENOENT), got resp=%+v err=%v", lookupA, err)
	}
}
