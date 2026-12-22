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
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	pb "github.com/gke-labs/in-cluster-storage/pkg/api/objectfs/v1alpha1"
	"github.com/gke-labs/in-cluster-storage/pkg/objectfs/controller"
	"github.com/gke-labs/in-cluster-storage/pkg/objectfs/controller/controllertest"
	objectfuse "github.com/gke-labs/in-cluster-storage/pkg/objectfs/fuse"
	"github.com/gke-labs/in-cluster-storage/pkg/objectfs/fuseholder"
	"github.com/gke-labs/in-cluster-storage/pkg/objectfs/volumemode"
	gofuse "github.com/hanwen/go-fuse/v2/fuse"
	"golang.org/x/sys/unix"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

func TestParseEndpoint(t *testing.T) {
	tests := []struct {
		endpoint  string
		wantProto string
		wantAddr  string
		wantErr   bool
	}{
		{"unix:///tmp/csi.sock", "unix", "/tmp/csi.sock", false},
		{"tcp://127.0.0.1:10000", "tcp", "127.0.0.1:10000", false},
		{"http://127.0.0.1:10000", "", "", true},
		{"invalid", "", "", true},
	}

	for _, tt := range tests {
		proto, addr, err := parseEndpoint(tt.endpoint)
		if (err != nil) != tt.wantErr {
			t.Errorf("parseEndpoint(%q) err = %v, wantErr %v", tt.endpoint, err, tt.wantErr)
		}
		if proto != tt.wantProto || addr != tt.wantAddr {
			t.Errorf("parseEndpoint(%q) = (%q, %q), want (%q, %q)", tt.endpoint, proto, addr, tt.wantProto, tt.wantAddr)
		}
	}
}

func setupTestDriver(t *testing.T) *objectFSDriver {
	ctx := t.Context()
	server := controllertest.NewTestServer(controller.NewMemoryBackend())
	listener := bufconn.Listen(1024 * 1024)
	grpcServer := grpc.NewServer()
	pb.RegisterObjectFSControllerServer(grpcServer, server)
	go func() {
		if err := grpcServer.Serve(listener); err != nil && !errors.Is(err, net.ErrClosed) {
			t.Logf("grpc server error: %v", err)
		}
	}()
	t.Cleanup(grpcServer.Stop)

	driver, err := newDriver(ctx, "test-node", "passthrough://bufnet", t.TempDir(), 1024*1024, 10*1024*1024, 30*time.Second, 10*time.Minute, 30*time.Second, "", true, "/run/objectfs/fuse-holder.sock")
	if err != nil {
		t.Fatalf("newDriver failed: %v", err)
	}
	t.Cleanup(func() {
		if closeErr := driver.Close(); closeErr != nil {
			t.Errorf("driver.Close failed: %v", closeErr)
		}
	})

	connection, err := grpc.NewClient("passthrough://bufnet",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return listener.Dial() }),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("grpc.NewClient failed: %v", err)
	}
	t.Cleanup(func() {
		if closeErr := connection.Close(); closeErr != nil {
			t.Errorf("connection.Close failed: %v", closeErr)
		}
	})
	driver.client = pb.NewObjectFSControllerClient(connection)
	return driver
}

func newFakeMountSocketPair(t *testing.T) (int, int) {
	descriptors, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM, 0)
	if err != nil {
		t.Fatalf("unix.Socketpair failed: %v", err)
	}
	t.Cleanup(func() {
		if closeErr := unix.Close(descriptors[1]); closeErr != nil && !errors.Is(closeErr, unix.EBADF) {
			t.Errorf("close peer descriptor: %v", closeErr)
		}
		if closeErr := unix.Close(descriptors[0]); closeErr != nil && !errors.Is(closeErr, unix.EBADF) {
			t.Errorf("close mount descriptor: %v", closeErr)
		}
	})
	return descriptors[0], descriptors[1]
}

func TestPluginInfo(t *testing.T) {
	driver := setupTestDriver(t)
	ctx := t.Context()

	info, err := driver.GetPluginInfo(ctx, &csi.GetPluginInfoRequest{})
	if err != nil {
		t.Fatalf("GetPluginInfo failed: %v", err)
	}
	if info.GetName() != "objectfs.labs.gke.io" {
		t.Errorf("Expected driver name objectfs.labs.gke.io, got %s", info.GetName())
	}

	nodeInfo, err := driver.NodeGetInfo(ctx, &csi.NodeGetInfoRequest{})
	if err != nil {
		t.Fatalf("NodeGetInfo failed: %v", err)
	}
	if nodeInfo.GetNodeId() != "test-node" {
		t.Errorf("Expected node ID test-node, got %s", nodeInfo.GetNodeId())
	}
}

func TestNodeGetVolumeStats(t *testing.T) {
	ctx := t.Context()
	driver := setupTestDriver(t)
	volumeID := "test-csi-stats-vol"

	resp, err := driver.NodeGetVolumeStats(ctx, &csi.NodeGetVolumeStatsRequest{
		VolumeId: volumeID,
	})
	if err != nil {
		t.Fatalf("NodeGetVolumeStats failed: %v", err)
	}
	if len(resp.GetUsage()) != 2 {
		t.Fatalf("expected 2 usage entries (bytes and inodes), got %d", len(resp.GetUsage()))
	}
	bytesUsage := resp.GetUsage()[0]
	if bytesUsage.GetUnit() != csi.VolumeUsage_BYTES {
		t.Errorf("expected unit BYTES, got %v", bytesUsage.GetUnit())
	}
	inodesUsage := resp.GetUsage()[1]
	if inodesUsage.GetUnit() != csi.VolumeUsage_INODES {
		t.Errorf("expected unit INODES, got %v", inodesUsage.GetUnit())
	}
	if inodesUsage.GetUsed() != 1 { // root directory inode
		t.Errorf("expected 1 used inode, got %d", inodesUsage.GetUsed())
	}
}

func TestNodeDaemonSecurityFlags(t *testing.T) {
	ctx := t.Context()
	// 1. Without insecure, non-existent client cert dir -> fails closed
	nonExistentDir := "/nonexistent/test/certs/client"
	driver, err := newDriver(ctx, "test-node", "localhost:50051", t.TempDir(), 1024*1024, 10*1024*1024, 30*time.Second, 10*time.Minute, 30*time.Second, nonExistentDir, false, "")
	if err != nil {
		t.Fatalf("newDriver failed: %v", err)
	}
	defer func() {
		if closeErr := driver.Close(); closeErr != nil {
			t.Errorf("driver.Close failed: %v", closeErr)
		}
	}()

	_, err = driver.getClient(t.Context())
	if err == nil {
		t.Fatalf("expected error from getClient with non-existent cert dir")
	}
	if !strings.Contains(err.Error(), nonExistentDir) {
		t.Errorf("expected error to name nonexistent cert dir %s, got: %v", nonExistentDir, err)
	}
}

func TestNodePublishVolume_ConsistencyModeValidation(t *testing.T) {
	driver := setupTestDriver(t)
	_, err := driver.NodePublishVolume(t.Context(), &csi.NodePublishVolumeRequest{
		VolumeId:      "test-vol",
		TargetPath:    t.TempDir(),
		VolumeContext: map[string]string{"consistency": "close_to_open"},
	})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("got status %v, want InvalidArgument", status.Code(err))
	}
}

func TestNodePublishVolume_ExclusiveLocalMisspellingFails(t *testing.T) {
	driver := setupTestDriver(t)
	_, err := driver.NodePublishVolume(t.Context(), &csi.NodePublishVolumeRequest{
		VolumeId:   "test-vol",
		TargetPath: t.TempDir(),
		VolumeContext: map[string]string{
			"mode":        "exclusive-local",
			"consistency": "close_to_open",
		},
	})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("got status %v, want InvalidArgument", status.Code(err))
	}
}

func TestNodePublishVolume_InvalidVolumeModeFails(t *testing.T) {
	driver := setupTestDriver(t)
	_, err := driver.NodePublishVolume(t.Context(), &csi.NodePublishVolumeRequest{
		VolumeId:      "test-vol",
		TargetPath:    t.TempDir(),
		VolumeContext: map[string]string{"mode": "exclusive_local"},
	})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("got status %v, want InvalidArgument", status.Code(err))
	}
}

type fakeHeldMount struct {
	entry           fuseholder.Entry
	mountDescriptor int
	peerDescriptor  int
}

func mustEncodeReattachConn(t *testing.T, state gofuse.ReattachConn) string {
	t.Helper()
	payload, err := json.Marshal(state)
	if err != nil {
		t.Fatalf("json.Marshal ReattachConn failed: %v", err)
	}
	return string(payload)
}

func defaultFakeReattachConnJSON(t *testing.T) string {
	t.Helper()
	return mustEncodeReattachConn(t, gofuse.ReattachConn{
		In: gofuse.InitIn{
			Major:        7,
			Minor:        36,
			MaxReadAhead: 128 * 1024,
		},
		Out: gofuse.InitOut{
			Major:        7,
			Minor:        36,
			MaxReadAhead: 128 * 1024,
			MaxWrite:     128 * 1024,
		},
	})
}

func newFakeHeldMount(t *testing.T, target, volumeID, consistency string, mountDescriptor, peerDescriptor int) *fakeHeldMount {
	t.Helper()
	return &fakeHeldMount{
		entry: fuseholder.Entry{
			Target:   target,
			VolumeID: volumeID,
			Mode:     volumemode.String(pb.VolumeMode_FUSE),
			MaxRead:  128 * 1024,
			Attributes: map[string]string{
				volumeAttributeConsistency: consistency,
				volumeAttributeFuseInit:    defaultFakeReattachConnJSON(t),
			},
		},
		mountDescriptor: mountDescriptor,
		peerDescriptor:  peerDescriptor,
	}
}

type fakeHolderClient struct {
	mountDescriptor    int
	peerDescriptor     int
	mountRequest       fuseholder.MountRequest
	mountCalled        bool
	setAttributesError error
	unmountTarget      string
	unmountCalled      bool
	unmountError       error
	closeCalled        bool
	heldMounts         map[string]*fakeHeldMount
}

func sendFakeInit(peerDescriptor int) error {
	packet := make([]byte, 56)
	binary.LittleEndian.PutUint32(packet[0:4], 56)
	binary.LittleEndian.PutUint32(packet[4:8], 26) // _OP_INIT
	binary.LittleEndian.PutUint64(packet[8:16], 1)
	binary.LittleEndian.PutUint64(packet[16:24], 1)
	binary.LittleEndian.PutUint32(packet[40:44], 7)
	binary.LittleEndian.PutUint32(packet[44:48], 36)
	binary.LittleEndian.PutUint32(packet[48:52], 128*1024)
	if err := unix.Send(peerDescriptor, packet, 0); err != nil {
		return fmt.Errorf("failed to send fake init: %w", err)
	}
	return nil
}

func (f *fakeHolderClient) Mount(request fuseholder.MountRequest) (int, error) {
	f.mountRequest = request
	f.mountCalled = true
	if f.heldMounts != nil {
		if _, exists := f.heldMounts[request.Target]; exists {
			return -1, fmt.Errorf("target %s already mounted", request.Target)
		}
	}
	if f.peerDescriptor != 0 {
		if err := sendFakeInit(f.peerDescriptor); err != nil {
			return -1, err
		}
	}
	if f.heldMounts != nil {
		entry := request.Entry
		entry.Attributes = maps.Clone(entry.Attributes)
		f.heldMounts[request.Target] = &fakeHeldMount{
			entry:           entry,
			mountDescriptor: f.mountDescriptor,
			peerDescriptor:  f.peerDescriptor,
		}
	}
	return f.mountDescriptor, nil
}

func (f *fakeHolderClient) Get(target string) (int, fuseholder.Entry, error) {
	if f.heldMounts != nil {
		if held, ok := f.heldMounts[target]; ok {
			entry := held.entry
			entry.Attributes = maps.Clone(entry.Attributes)
			return held.mountDescriptor, entry, nil
		}
	}
	return -1, fuseholder.Entry{}, fuseholder.ErrNotFound
}

func (f *fakeHolderClient) List() ([]fuseholder.Entry, error) {
	if f.heldMounts != nil {
		entries := make([]fuseholder.Entry, 0, len(f.heldMounts))
		for _, held := range f.heldMounts {
			entry := held.entry
			entry.Attributes = maps.Clone(entry.Attributes)
			entries = append(entries, entry)
		}
		sort.Slice(entries, func(i, j int) bool {
			return entries[i].Target < entries[j].Target
		})
		return entries, nil
	}
	return nil, nil
}

func (f *fakeHolderClient) SetAttributes(target string, attributes map[string]string) error {
	if f.setAttributesError != nil {
		return f.setAttributesError
	}
	if f.heldMounts != nil {
		held, ok := f.heldMounts[target]
		if !ok {
			return fuseholder.ErrNotFound
		}
		if held.entry.Attributes == nil {
			held.entry.Attributes = make(map[string]string, len(attributes))
		}
		for key, value := range attributes {
			held.entry.Attributes[key] = value
		}
	}
	return nil
}

func (f *fakeHolderClient) Unmount(target string, detach bool) error {
	f.unmountTarget = target
	f.unmountCalled = true
	if f.heldMounts != nil {
		delete(f.heldMounts, target)
	}
	return f.unmountError
}

func (f *fakeHolderClient) Close() error {
	f.closeCalled = true
	return nil
}

func TestNodePublishAndUnpublishVolume_WithHolderClient(t *testing.T) {
	ctx := t.Context()
	driver := setupTestDriver(t)
	volumeID := "test-fuse-publish-vol"

	mountDescriptor, peerDescriptor := newFakeMountSocketPair(t)
	fakeHolder := &fakeHolderClient{
		mountDescriptor: mountDescriptor,
		peerDescriptor:  peerDescriptor,
	}
	driver.dialHolder = func(socketPath string) (fuseHolderClient, error) {
		return fakeHolder, nil
	}

	targetDirectory := t.TempDir()
	publishResponse, err := driver.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId:   volumeID,
		TargetPath: targetDirectory,
		VolumeContext: map[string]string{
			"mode": "fuse",
		},
	})
	if err != nil {
		t.Fatalf("NodePublishVolume failed: %v", err)
	}
	if publishResponse == nil {
		t.Fatal("expected non-nil NodePublishVolumeResponse")
	}

	if !fakeHolder.mountCalled {
		t.Error("expected holder.Mount to be called")
	}
	if fakeHolder.mountRequest.Target != targetDirectory {
		t.Errorf("expected target %s, got %s", targetDirectory, fakeHolder.mountRequest.Target)
	}
	if fakeHolder.mountRequest.VolumeID != volumeID {
		t.Errorf("expected volumeID %s, got %s", volumeID, fakeHolder.mountRequest.VolumeID)
	}
	if fakeHolder.mountRequest.Mode != "fuse" {
		t.Errorf("expected mode fuse, got %s", fakeHolder.mountRequest.Mode)
	}

	unpublishResponse, err := driver.NodeUnpublishVolume(ctx, &csi.NodeUnpublishVolumeRequest{
		VolumeId:   volumeID,
		TargetPath: targetDirectory,
	})
	if err != nil {
		t.Fatalf("NodeUnpublishVolume failed: %v", err)
	}
	if unpublishResponse == nil {
		t.Fatal("expected non-nil NodeUnpublishVolumeResponse")
	}

	if !fakeHolder.unmountCalled {
		t.Error("expected holder.Unmount to be called")
	}
	if fakeHolder.unmountTarget != targetDirectory {
		t.Errorf("expected unmount target %s, got %s", targetDirectory, fakeHolder.unmountTarget)
	}
}

func TestNodePublishVolume_SurvivesHolderRestart(t *testing.T) {
	ctx := t.Context()
	driver := setupTestDriver(t)

	callCount := 0
	driver.dialHolder = func(socketPath string) (fuseHolderClient, error) {
		callCount++
		mountDescriptor, peerDescriptor := newFakeMountSocketPair(t)
		return &fakeHolderClient{
			mountDescriptor: mountDescriptor,
			peerDescriptor:  peerDescriptor,
		}, nil
	}

	target1 := t.TempDir()
	_, err := driver.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId:   "vol-1",
		TargetPath: target1,
		VolumeContext: map[string]string{
			"mode": "fuse",
		},
	})
	if err != nil {
		t.Fatalf("first NodePublishVolume failed: %v", err)
	}

	target2 := t.TempDir()
	_, err = driver.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId:   "vol-2",
		TargetPath: target2,
		VolumeContext: map[string]string{
			"mode": "fuse",
		},
	})
	if err != nil {
		t.Fatalf("second NodePublishVolume after holder restart failed: %v", err)
	}

	if callCount != 2 {
		t.Errorf("expected 2 holder dial calls, got %d", callCount)
	}

	_, err = driver.NodeUnpublishVolume(ctx, &csi.NodeUnpublishVolumeRequest{
		VolumeId:   "vol-1",
		TargetPath: target1,
	})
	if err != nil {
		t.Fatalf("unpublish vol-1 failed: %v", err)
	}
	_, err = driver.NodeUnpublishVolume(ctx, &csi.NodeUnpublishVolumeRequest{
		VolumeId:   "vol-2",
		TargetPath: target2,
	})
	if err != nil {
		t.Fatalf("unpublish vol-2 failed: %v", err)
	}
}

func TestNodeUnpublishVolume_HolderFailurePreservesMount(t *testing.T) {
	ctx := t.Context()
	driver := setupTestDriver(t)

	targetDirectory := t.TempDir()
	driver.mounts[targetDirectory] = &activeMount{
		volumeID: "test-vol",
		mode:     volumemode.String(pb.VolumeMode_FUSE),
	}

	expectedError := errors.New("injected unmount failure")
	driver.dialHolder = func(socketPath string) (fuseHolderClient, error) {
		return &fakeHolderClient{
			unmountError: expectedError,
		}, nil
	}

	_, err := driver.NodeUnpublishVolume(ctx, &csi.NodeUnpublishVolumeRequest{
		VolumeId:   "test-vol",
		TargetPath: targetDirectory,
	})
	if err == nil {
		t.Fatal("expected error from NodeUnpublishVolume when holder unmount fails, got nil")
	}

	driver.mu.Lock()
	mount, exists := driver.mounts[targetDirectory]
	driver.mu.Unlock()

	if !exists || mount == nil {
		t.Fatalf("expected mount %s to remain in mounts map on unmount failure, but it was removed", targetDirectory)
	}
}

func TestNodePublishVolume_RequiresFuseHolderSocket(t *testing.T) {
	ctx := t.Context()
	driver, err := newDriver(ctx, "test-node", "localhost:50051", t.TempDir(), 1024*1024, 10*1024*1024, 30*time.Second, 10*time.Minute, 30*time.Second, "", true, "")
	if err != nil {
		t.Fatalf("newDriver failed: %v", err)
	}
	t.Cleanup(func() {
		if closeErr := driver.Close(); closeErr != nil {
			t.Errorf("driver.Close failed: %v", closeErr)
		}
	})

	_, err = driver.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId:   "test-vol",
		TargetPath: t.TempDir(),
		VolumeContext: map[string]string{
			"mode": "fuse",
		},
	})
	if err == nil {
		t.Fatal("expected error without fuse-holder-socket in FUSE mode, got nil")
	}
}

func TestStartupReattach_ServesHeldMountsAndDuplicatePublishDoesNotMount(t *testing.T) {
	ctx := t.Context()
	driver := setupTestDriver(t)

	firstMountDescriptor, firstPeerDescriptor := newFakeMountSocketPair(t)
	secondMountDescriptor, secondPeerDescriptor := newFakeMountSocketPair(t)
	firstTargetDirectory := t.TempDir()
	secondTargetDirectory := t.TempDir()
	badTargetDirectory := t.TempDir()

	fakeHolder := &fakeHolderClient{
		heldMounts: map[string]*fakeHeldMount{
			firstTargetDirectory:  newFakeHeldMount(t, firstTargetDirectory, "vol-reattach-1", "", firstMountDescriptor, firstPeerDescriptor),
			secondTargetDirectory: newFakeHeldMount(t, secondTargetDirectory, "vol-reattach-2", "", secondMountDescriptor, secondPeerDescriptor),
			badTargetDirectory: {
				entry: fuseholder.Entry{
					Target:   badTargetDirectory,
					VolumeID: "vol-bad",
					Mode:     volumemode.String(pb.VolumeMode_FUSE),
					Attributes: map[string]string{
						"consistency": "invalid-consistency",
					},
				},
			},
		},
	}
	driver.dialHolder = func(socketPath string) (fuseHolderClient, error) {
		return fakeHolder, nil
	}

	if err := driver.reattachHeldMounts(ctx); err != nil {
		t.Fatalf("reattachHeldMounts failed: %v", err)
	}

	driver.mu.Lock()
	for _, expected := range []struct {
		target   string
		volumeID string
	}{
		{firstTargetDirectory, "vol-reattach-1"},
		{secondTargetDirectory, "vol-reattach-2"},
	} {
		mount, exists := driver.mounts[expected.target]
		if !exists || mount == nil {
			t.Fatalf("expected mount at %s to be reattached", expected.target)
		}
		expectedVolumeDir := filepath.Join(driver.cacheDir, expected.volumeID)
		if mount.volumeID != expected.volumeID || mount.mode != "fuse" || mount.volumeDir != expectedVolumeDir {
			t.Errorf("mount at %s: got volumeID=%s mode=%s volumeDir=%s; want %s, fuse, %s", expected.target, mount.volumeID, mount.mode, mount.volumeDir, expected.volumeID, expectedVolumeDir)
		}
	}
	if _, badExists := driver.mounts[badTargetDirectory]; badExists {
		t.Errorf("expected bad mount %s to be skipped, but found in active mounts", badTargetDirectory)
	}
	driver.mu.Unlock()

	// Duplicate publish of an already-held mount must not call holder Mount.
	publishResponse, err := driver.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId:   "vol-reattach-1",
		TargetPath: firstTargetDirectory,
		VolumeContext: map[string]string{
			"mode": "fuse",
		},
	})
	if err != nil {
		t.Fatalf("duplicate NodePublishVolume failed: %v", err)
	}
	if publishResponse == nil {
		t.Fatal("expected non-nil NodePublishVolumeResponse")
	}
	if fakeHolder.mountCalled {
		t.Error("expected duplicate publish not to call holder Mount")
	}
}

func TestStartupReattach_CloseToOpen(t *testing.T) {
	ctx := t.Context()
	driver := setupTestDriver(t)
	mountDescriptor, peerDescriptor := newFakeMountSocketPair(t)
	targetDirectory := t.TempDir()

	fakeHolder := &fakeHolderClient{
		mountDescriptor: mountDescriptor,
		peerDescriptor:  peerDescriptor,
		heldMounts:      make(map[string]*fakeHeldMount),
	}
	driver.dialHolder = func(socketPath string) (fuseHolderClient, error) {
		return fakeHolder, nil
	}

	publishResponse, err := driver.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId:   "vol-c2o",
		TargetPath: targetDirectory,
		VolumeContext: map[string]string{
			"mode":        "fuse",
			"consistency": "close-to-open",
		},
	})
	if err != nil {
		t.Fatalf("NodePublishVolume failed: %v", err)
	}
	if publishResponse == nil {
		t.Fatal("expected non-nil NodePublishVolumeResponse")
	}

	// Capture the negotiated FUSE INIT exchange from the fresh mount before simulated stop.
	driver.mu.Lock()
	oldMount := driver.mounts[targetDirectory]
	driver.mounts = make(map[string]*activeMount)
	driver.mu.Unlock()
	if oldMount == nil || oldMount.rawFS == nil || oldMount.rawFS.Conn() == nil {
		t.Fatalf("expected active mount with negotiated FUSE connection state")
	}
	negotiatedIn := oldMount.rawFS.Conn().In()
	negotiatedOut := oldMount.rawFS.Conn().Out()
	if oldMount.cancelFunc != nil {
		oldMount.cancelFunc()
	}
	if closeErr := unix.Close(peerDescriptor); closeErr != nil {
		t.Fatalf("failed to close old peer descriptor: %v", closeErr)
	}
	time.Sleep(20 * time.Millisecond)

	// The holder retains the mount (including recorded fuse_init attributes) and yields a
	// new descriptor upon Get without sending FUSE_INIT again.
	newMountDescriptor, newPeerDescriptor := newFakeMountSocketPair(t)
	fakeHolder.heldMounts[targetDirectory].mountDescriptor = newMountDescriptor
	fakeHolder.heldMounts[targetDirectory].peerDescriptor = newPeerDescriptor

	if err := driver.reattachHeldMounts(ctx); err != nil {
		t.Fatalf("reattachHeldMounts failed: %v", err)
	}

	driver.mu.Lock()
	mount, exists := driver.mounts[targetDirectory]
	driver.mu.Unlock()

	if !exists || mount == nil {
		t.Fatalf("expected mount at %s to be reattached", targetDirectory)
	}
	if mount.consistencyMode != pb.ConsistencyMode_CLOSE_TO_OPEN {
		t.Errorf("expected consistencyMode CLOSE_TO_OPEN, got %v", mount.consistencyMode)
	}
	if mount.server == nil || mount.rawFS == nil || mount.rawFS.Conn() == nil {
		t.Fatalf("expected reattached mount to have active server and Conn")
	}
	if got := *mount.server.KernelSettings(); got != negotiatedIn {
		t.Errorf("reattached KernelSettings = %+v, want %+v", got, negotiatedIn)
	}
	if got := mount.rawFS.Conn().Out(); got != negotiatedOut {
		t.Errorf("reattached InitOut = %+v, want %+v", got, negotiatedOut)
	}
	for _, notifyType := range []int{gofuse.NOTIFY_INVAL_INODE, gofuse.NOTIFY_INVAL_ENTRY, gofuse.NOTIFY_DELETE} {
		if !mount.server.KernelSettings().SupportsNotify(notifyType) {
			t.Errorf("reattached server KernelSettings.SupportsNotify(%d) = false, want true", notifyType)
		}
	}
}

func TestStartupReattach_RefusesMissingOrMalformedFuseInit(t *testing.T) {
	ctx := t.Context()
	driver := setupTestDriver(t)

	validMountDescriptor, validPeerDescriptor := newFakeMountSocketPair(t)
	badVersionMountDescriptor, badVersionPeerDescriptor := newFakeMountSocketPair(t)

	missingTarget := t.TempDir()
	malformedTarget := t.TempDir()
	emptyObjectTarget := t.TempDir()
	badVersionTarget := t.TempDir()
	validTarget := t.TempDir()

	fakeHolder := &fakeHolderClient{
		heldMounts: map[string]*fakeHeldMount{
			missingTarget: {
				entry: fuseholder.Entry{
					Target:   missingTarget,
					VolumeID: "vol-missing-init",
					Mode:     volumemode.String(pb.VolumeMode_FUSE),
					Attributes: map[string]string{
						volumeAttributeConsistency: "",
					},
				},
			},
			malformedTarget: {
				entry: fuseholder.Entry{
					Target:   malformedTarget,
					VolumeID: "vol-malformed-init",
					Mode:     volumemode.String(pb.VolumeMode_FUSE),
					Attributes: map[string]string{
						volumeAttributeConsistency: "",
						volumeAttributeFuseInit:    "{not-valid-json",
					},
				},
			},
			emptyObjectTarget: {
				entry: fuseholder.Entry{
					Target:   emptyObjectTarget,
					VolumeID: "vol-empty-init",
					Mode:     volumemode.String(pb.VolumeMode_FUSE),
					Attributes: map[string]string{
						volumeAttributeConsistency: "",
						volumeAttributeFuseInit:    "{}",
					},
				},
			},
			badVersionTarget: {
				entry: fuseholder.Entry{
					Target:   badVersionTarget,
					VolumeID: "vol-bad-version",
					Mode:     volumemode.String(pb.VolumeMode_FUSE),
					Attributes: map[string]string{
						volumeAttributeConsistency: "",
						volumeAttributeFuseInit: mustEncodeReattachConn(t, gofuse.ReattachConn{
							In:  gofuse.InitIn{Major: 99, Minor: 36},
							Out: gofuse.InitOut{Major: 99, Minor: 36},
						}),
					},
				},
				mountDescriptor: badVersionMountDescriptor,
				peerDescriptor:  badVersionPeerDescriptor,
			},
			validTarget: newFakeHeldMount(t, validTarget, "vol-valid", "", validMountDescriptor, validPeerDescriptor),
		},
	}
	driver.dialHolder = func(socketPath string) (fuseHolderClient, error) {
		return fakeHolder, nil
	}

	if err := driver.reattachHeldMounts(ctx); err != nil {
		t.Fatalf("reattachHeldMounts failed: %v", err)
	}

	driver.mu.Lock()
	defer driver.mu.Unlock()
	for _, refused := range []string{missingTarget, malformedTarget, emptyObjectTarget, badVersionTarget} {
		if _, exists := driver.mounts[refused]; exists {
			t.Errorf("expected mount %s without valid fuse_init to be refused, but found in active mounts", refused)
		}
	}
	validMount, exists := driver.mounts[validTarget]
	if !exists || validMount == nil {
		t.Fatalf("expected valid mount %s to be reattached", validTarget)
	}
	if !validMount.server.KernelSettings().SupportsNotify(gofuse.NOTIFY_INVAL_INODE) {
		t.Errorf("expected reattached valid mount to report SupportsNotify(NOTIFY_INVAL_INODE) = true")
	}
}

func TestNodePublishVolume_ServesAlreadyHeldTarget(t *testing.T) {
	ctx := t.Context()
	driver := setupTestDriver(t)

	mountDescriptor, peerDescriptor := newFakeMountSocketPair(t)
	targetDirectory := t.TempDir()

	fakeHolder := &fakeHolderClient{
		heldMounts: map[string]*fakeHeldMount{
			targetDirectory: newFakeHeldMount(t, targetDirectory, "vol-lost-reply", "", mountDescriptor, peerDescriptor),
		},
	}
	driver.dialHolder = func(socketPath string) (fuseHolderClient, error) {
		return fakeHolder, nil
	}

	// Publish target that is already held in the holder without active server (e.g. after lost reply).
	publishResponse, err := driver.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId:   "vol-lost-reply",
		TargetPath: targetDirectory,
		VolumeContext: map[string]string{
			"mode": "fuse",
		},
	})
	if err != nil {
		t.Fatalf("NodePublishVolume on already-held target failed: %v", err)
	}
	if publishResponse == nil {
		t.Fatal("expected non-nil NodePublishVolumeResponse")
	}
	if fakeHolder.mountCalled {
		t.Error("expected publish of already-held target not to call holder Mount")
	}

	driver.mu.Lock()
	active, exists := driver.mounts[targetDirectory]
	driver.mu.Unlock()

	if !exists || active == nil {
		t.Fatalf("expected mount for %s to be active after publish", targetDirectory)
	}
	expectedVolumeDir := filepath.Join(driver.cacheDir, "vol-lost-reply")
	if active.volumeID != "vol-lost-reply" || active.mode != "fuse" || active.volumeDir != expectedVolumeDir {
		t.Errorf("active mount: got volumeID=%s mode=%s volumeDir=%s; want vol-lost-reply, fuse, %s", active.volumeID, active.mode, active.volumeDir, expectedVolumeDir)
	}
	if !active.server.KernelSettings().SupportsNotify(gofuse.NOTIFY_INVAL_INODE) {
		t.Errorf("expected reattached server to report SupportsNotify(NOTIFY_INVAL_INODE) = true")
	}
}

func TestNodePublishVolume_RefusesAlreadyHeldTargetWithoutFuseInit(t *testing.T) {
	ctx := t.Context()
	driver := setupTestDriver(t)

	mountDescriptor, peerDescriptor := newFakeMountSocketPair(t)
	targetDirectory := t.TempDir()

	fakeHolder := &fakeHolderClient{
		heldMounts: map[string]*fakeHeldMount{
			targetDirectory: {
				entry: fuseholder.Entry{
					Target:   targetDirectory,
					VolumeID: "vol-missing-init",
					Mode:     volumemode.String(pb.VolumeMode_FUSE),
					Attributes: map[string]string{
						volumeAttributeConsistency: "",
					},
				},
				mountDescriptor: mountDescriptor,
				peerDescriptor:  peerDescriptor,
			},
		},
	}
	driver.dialHolder = func(socketPath string) (fuseHolderClient, error) {
		return fakeHolder, nil
	}

	_, err := driver.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId:   "vol-missing-init",
		TargetPath: targetDirectory,
		VolumeContext: map[string]string{
			"mode": "fuse",
		},
	})
	if err == nil {
		t.Fatal("expected NodePublishVolume to refuse already-held target missing fuse_init, got nil")
	}
	if fakeHolder.mountCalled {
		t.Error("expected refused publish not to call holder Mount")
	}
	if fakeHolder.unmountCalled {
		t.Error("expected refused publish of already-held target not to call holder Unmount")
	}
	driver.mu.Lock()
	_, exists := driver.mounts[targetDirectory]
	driver.mu.Unlock()
	if exists {
		t.Error("expected refused target not to be recorded in active mounts")
	}
}

type unpublishTraceClient struct {
	pb.ObjectFSControllerClient
	writeCount int
	fsyncCount int
	failWrite  bool
}

func (c *unpublishTraceClient) WriteFile(ctx context.Context, in *pb.WriteFileRequest, opts ...grpc.CallOption) (*pb.WriteFileResponse, error) {
	c.writeCount++
	if c.failWrite {
		return nil, status.Errorf(codes.Internal, "injected write failure")
	}
	return c.ObjectFSControllerClient.WriteFile(ctx, in, opts...)
}

func (c *unpublishTraceClient) Fsync(ctx context.Context, in *pb.FsyncRequest, opts ...grpc.CallOption) (*pb.FsyncResponse, error) {
	c.fsyncCount++
	return c.ObjectFSControllerClient.Fsync(ctx, in, opts...)
}

func TestNodeUnpublishVolume_FlushesDirtyNodeCacheWithoutFsync(t *testing.T) {
	ctx := t.Context()
	driver := setupTestDriver(t)

	baseClient, err := driver.getClient(ctx)
	if err != nil {
		t.Fatalf("getClient failed: %v", err)
	}
	traceClient := &unpublishTraceClient{ObjectFSControllerClient: baseClient}

	const volumeID = "vol-unpublish-flush-dirty"
	cache := objectfuse.NewNodeCache(4 * 1024 * 1024)
	rawFS := objectfuse.NewObjectFS(traceClient, volumeID, cache)

	var created gofuse.CreateOut
	if st := rawFS.Create(nil, &gofuse.CreateIn{
		InHeader: gofuse.InHeader{NodeId: gofuse.FUSE_ROOT_ID},
		Mode:     0644,
	}, "pending.txt", &created); st != gofuse.OK {
		t.Fatalf("Create failed: %v", st)
	}
	inode := created.EntryOut.NodeId
	payload := []byte("buffered-until-unpublish")
	if n, st := rawFS.Write(nil, &gofuse.WriteIn{
		InHeader: gofuse.InHeader{NodeId: inode},
		Fh:       created.OpenOut.Fh,
		Offset:   0,
	}, payload); st != gofuse.OK || int(n) != len(payload) {
		t.Fatalf("Write failed: written=%d status=%v", n, st)
	}
	if !cache.IsInodeDirty(inode) {
		t.Fatalf("expected inode %d to be dirty before NodeUnpublishVolume", inode)
	}

	targetPath := t.TempDir()
	fakeHolder := &fakeHolderClient{}
	driver.dialHolder = func(socketPath string) (fuseHolderClient, error) {
		return fakeHolder, nil
	}

	// First verify flush failure aborts unpublish and preserves the mount.
	traceClient.failWrite = true
	driver.mu.Lock()
	driver.mounts[targetPath] = &activeMount{
		rawFS:    rawFS,
		volumeID: volumeID,
		mode:     volumemode.String(pb.VolumeMode_FUSE),
	}
	driver.mu.Unlock()

	if _, err := driver.NodeUnpublishVolume(ctx, &csi.NodeUnpublishVolumeRequest{
		VolumeId:   volumeID,
		TargetPath: targetPath,
	}); err == nil {
		t.Fatalf("expected NodeUnpublishVolume to fail when FlushDirty fails")
	}
	if fakeHolder.unmountCalled {
		t.Fatalf("expected holder Unmount not to be called when FlushDirty fails")
	}
	driver.mu.Lock()
	_, stillMounted := driver.mounts[targetPath]
	driver.mu.Unlock()
	if !stillMounted {
		t.Fatalf("expected mount entry to be preserved after failed FlushDirty")
	}

	// Now allow flush to succeed and retry NodeUnpublishVolume.
	traceClient.failWrite = false
	traceClient.writeCount = 0
	traceClient.fsyncCount = 0

	if _, err := driver.NodeUnpublishVolume(ctx, &csi.NodeUnpublishVolumeRequest{
		VolumeId:   volumeID,
		TargetPath: targetPath,
	}); err != nil {
		t.Fatalf("NodeUnpublishVolume failed: %v", err)
	}
	if traceClient.writeCount != 1 {
		t.Fatalf("expected 1 WriteFile RPC during NodeUnpublishVolume, got %d", traceClient.writeCount)
	}
	if traceClient.fsyncCount != 0 {
		t.Fatalf("expected 0 Fsync RPCs during NodeUnpublishVolume, got %d", traceClient.fsyncCount)
	}
	if cache.GetDirtyBytes() != 0 {
		t.Fatalf("expected NodeCache dirty bytes to be 0 after NodeUnpublishVolume, got %d", cache.GetDirtyBytes())
	}
	if !fakeHolder.unmountCalled {
		t.Fatalf("expected holder Unmount to be called after flush succeeded")
	}

	readResp, err := baseClient.ReadFile(ctx, &pb.ReadFileRequest{
		VolumeId: volumeID,
		Inode:    inode,
		Size:     int64(len(payload)),
	})
	if err != nil || readResp.GetError() != 0 {
		t.Fatalf("controller ReadFile failed: err=%v errno=%d", err, readResp.GetError())
	}
	if string(readResp.GetData()) != string(payload) {
		t.Fatalf("controller ReadFile = %q, want %q", readResp.GetData(), payload)
	}
}

func TestValidateManifestResponse(t *testing.T) {
	validDigest := sha256.Sum256([]byte("chunk-0"))

	if err := validateManifestResponse("/ok.bin", &pb.GetManifestResponse{
		ChunkSha256:           [][]byte{validDigest[:], nil},
		ChunkPackTimeUnixNano: []int64{123, 0},
	}); err != nil {
		t.Fatalf("validateManifestResponse valid manifest error = %v, want nil", err)
	}

	if err := validateManifestResponse("/bad-pack-times.bin", &pb.GetManifestResponse{
		ChunkSha256:           [][]byte{validDigest[:], validDigest[:]},
		ChunkPackTimeUnixNano: []int64{123},
	}); err == nil {
		t.Fatal("validateManifestResponse accepted mismatched pack times, want error")
	}

	for _, bad := range [][]byte{[]byte("short"), []byte(strings.Repeat("a", 64))} {
		if err := validateManifestResponse("/bad-sha.bin", &pb.GetManifestResponse{
			ChunkSha256: [][]byte{validDigest[:], bad},
		}); err == nil {
			t.Fatalf("validateManifestResponse accepted sha length %d, want error", len(bad))
		}
	}
}
