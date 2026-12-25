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
	"errors"
	"flag"
	"fmt"
	"maps"
	"net"
	"os"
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
	"github.com/gke-labs/in-cluster-storage/pkg/scoped"
	"github.com/go-logr/logr"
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
		if closeErr := unix.Close(descriptors[1]); closeErr != nil {
			t.Errorf("close peer descriptor: %v", closeErr)
		}
		if closeErr := unix.Close(descriptors[0]); closeErr != nil {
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

const testFUSEInitJSON = `{"In":{"Major":7,"Minor":36,"MaxReadAhead":131072},"Out":{"Major":7,"Minor":36,"MaxWrite":131072}}`

func newFakeHeldMount(target, volumeID, consistency string, mountDescriptor, peerDescriptor int) *fakeHeldMount {
	return &fakeHeldMount{
		entry: fuseholder.Entry{
			Target:   target,
			VolumeID: volumeID,
			Mode:     volumemode.String(pb.VolumeMode_FUSE),
			MaxRead:  128 * 1024,
			Attributes: map[string]string{
				volumeAttributeConsistency: consistency,
				holderAttributeFUSEInit:    testFUSEInitJSON,
			},
		},
		mountDescriptor: mountDescriptor,
		peerDescriptor:  peerDescriptor,
	}
}

type fakeHolderClient struct {
	mountDescriptor    int
	peerDescriptor     int
	initMinor          uint32
	initFlags          uint64
	mountRequest       fuseholder.MountRequest
	mountCalled        bool
	setAttributesError error
	unmountTarget      string
	unmountCalled      bool
	unmountError       error
	closeCalled        bool
	heldMounts         map[string]*fakeHeldMount
}

func sendFakeInit(peerDescriptor int, minor uint32, flags uint64) error {
	if minor == 0 {
		minor = 36
	}
	packet := make([]byte, 104)
	binary.NativeEndian.PutUint32(packet[0:4], uint32(len(packet)))
	binary.NativeEndian.PutUint32(packet[4:8], 26) // _OP_INIT
	binary.NativeEndian.PutUint64(packet[8:16], 1)
	binary.NativeEndian.PutUint64(packet[16:24], 1)
	binary.NativeEndian.PutUint32(packet[40:44], 7)
	binary.NativeEndian.PutUint32(packet[44:48], minor)
	binary.NativeEndian.PutUint32(packet[48:52], 128*1024)
	binary.NativeEndian.PutUint32(packet[52:56], uint32(flags))
	binary.NativeEndian.PutUint32(packet[56:60], uint32(flags>>32))
	if err := unix.Send(peerDescriptor, packet, 0); err != nil {
		return fmt.Errorf("failed to send fake init: %w", err)
	}
	return nil
}

func duplicateMountDescriptor(descriptor int) (int, error) {
	if descriptor <= 0 {
		return descriptor, nil
	}
	duplicated, err := unix.FcntlInt(uintptr(descriptor), unix.F_DUPFD_CLOEXEC, 0)
	if err != nil {
		return -1, fmt.Errorf("duplicate mount descriptor %d: %w", descriptor, err)
	}
	return duplicated, nil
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
		if err := sendFakeInit(f.peerDescriptor, f.initMinor, f.initFlags); err != nil {
			return -1, err
		}
	}
	descriptor, err := duplicateMountDescriptor(f.mountDescriptor)
	if err != nil {
		return -1, err
	}
	if f.heldMounts != nil {
		entry := request.Entry
		entry.Attributes = maps.Clone(request.Entry.Attributes)
		f.heldMounts[request.Target] = &fakeHeldMount{
			entry:           entry,
			mountDescriptor: f.mountDescriptor,
			peerDescriptor:  f.peerDescriptor,
		}
	}
	return descriptor, nil
}

func (f *fakeHolderClient) Get(target string) (int, fuseholder.Entry, error) {
	if f.heldMounts != nil {
		if held, ok := f.heldMounts[target]; ok {
			descriptor, err := duplicateMountDescriptor(held.mountDescriptor)
			if err != nil {
				return -1, fuseholder.Entry{}, err
			}
			return descriptor, held.entry, nil
		}
	}
	return -1, fuseholder.Entry{}, fuseholder.ErrNotFound
}

func (f *fakeHolderClient) List() ([]fuseholder.Entry, error) {
	if f.heldMounts != nil {
		entries := make([]fuseholder.Entry, 0, len(f.heldMounts))
		for _, held := range f.heldMounts {
			entries = append(entries, held.entry)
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
			held.entry.Attributes = maps.Clone(attributes)
		} else {
			maps.Copy(held.entry.Attributes, attributes)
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
			firstTargetDirectory:  newFakeHeldMount(firstTargetDirectory, "vol-reattach-1", "", firstMountDescriptor, firstPeerDescriptor),
			secondTargetDirectory: newFakeHeldMount(secondTargetDirectory, "vol-reattach-2", "", secondMountDescriptor, secondPeerDescriptor),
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

	// Simulate daemon stop: cancel old watcher and shut down peer descriptor to disconnect old server.
	driver.mu.Lock()
	oldMount := driver.mounts[targetDirectory]
	driver.mounts = make(map[string]*activeMount)
	driver.mu.Unlock()
	if oldMount != nil && oldMount.cancelFunc != nil {
		oldMount.cancelFunc()
	}
	if shutdownErr := unix.Shutdown(peerDescriptor, unix.SHUT_RDWR); shutdownErr != nil {
		t.Fatalf("failed to shut down old peer descriptor: %v", shutdownErr)
	}
	time.Sleep(20 * time.Millisecond)

	// The holder retains the mount and yields a new descriptor upon Get.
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
}

func TestNodePublishVolume_ServesAlreadyHeldTarget(t *testing.T) {
	ctx := t.Context()
	driver := setupTestDriver(t)

	mountDescriptor, peerDescriptor := newFakeMountSocketPair(t)
	targetDirectory := t.TempDir()

	fakeHolder := &fakeHolderClient{
		heldMounts: map[string]*fakeHeldMount{
			targetDirectory: newFakeHeldMount(targetDirectory, "vol-lost-reply", "", mountDescriptor, peerDescriptor),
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
}

func TestFUSEInit_RecordAndReattach(t *testing.T) {
	ctx := t.Context()
	driver := setupTestDriver(t)
	mountDescriptor, peerDescriptor := newFakeMountSocketPair(t)
	targetDirectory := t.TempDir()
	fakeHolder := &fakeHolderClient{
		mountDescriptor: mountDescriptor,
		peerDescriptor:  peerDescriptor,
		initFlags:       gofuse.CAP_MAX_PAGES,
		heldMounts:      make(map[string]*fakeHeldMount),
	}
	driver.dialHolder = func(string) (fuseHolderClient, error) { return fakeHolder, nil }

	publish := func(volumeID, target string) error {
		_, err := driver.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
			VolumeId:      volumeID,
			TargetPath:    target,
			VolumeContext: map[string]string{"mode": "fuse"},
		})
		return err
	}
	if err := publish("vol-fuse-init", targetDirectory); err != nil {
		t.Fatalf("NodePublishVolume failed: %v", err)
	}
	if fakeHolder.mountRequest.MaxRead != defaultFUSEMaxWrite {
		t.Fatalf("mount request MaxRead = %d, want %d", fakeHolder.mountRequest.MaxRead, defaultFUSEMaxWrite)
	}
	wantMaxPages := uint16((defaultFUSEMaxWrite-1)/os.Getpagesize() + 1)
	recorded, err := parseFUSEInitAttribute(fakeHolder.heldMounts[targetDirectory].entry.Attributes)
	if err != nil || recorded.In.Major != 7 || recorded.In.Minor != 36 || recorded.Out.Major != 7 {
		t.Fatalf("recorded FUSE_INIT = %+v (err=%v), want major 7 minor 36", recorded, err)
	}
	if recorded.Out.MaxWrite != defaultFUSEMaxWrite || recorded.Out.MaxPages != wantMaxPages || recorded.Out.Flags64()&gofuse.CAP_MAX_PAGES == 0 {
		t.Fatalf("recorded FUSE_INIT Out = %+v, want MaxWrite=%d MaxPages=%d CAP_MAX_PAGES set", recorded.Out, defaultFUSEMaxWrite, wantMaxPages)
	}

	// Simulate daemon restart on a fresh socket pair with no second FUSE_INIT sent.
	driver.mu.Lock()
	oldMount := driver.mounts[targetDirectory]
	delete(driver.mounts, targetDirectory)
	driver.mu.Unlock()
	oldMount.cancelFunc()

	fakeHolder.heldMounts[targetDirectory].mountDescriptor, fakeHolder.heldMounts[targetDirectory].peerDescriptor = newFakeMountSocketPair(t)
	if err := driver.reattachHeldMounts(ctx); err != nil {
		t.Fatalf("reattachHeldMounts failed: %v", err)
	}
	driver.mu.Lock()
	reattached := driver.mounts[targetDirectory]
	driver.mu.Unlock()
	if reattached == nil || !reattached.server.KernelSettings().SupportsNotify(gofuse.NOTIFY_INVAL_INODE) {
		t.Fatalf("expected reattached server with SupportsNotify(NOTIFY_INVAL_INODE) == true, got %v", reattached)
	}
	if gotOut := reattached.rawFS.Conn().Out(); gotOut.MaxWrite != defaultFUSEMaxWrite || gotOut.MaxPages != wantMaxPages {
		t.Fatalf("reattached FUSE_INIT Out = %+v, want MaxWrite=%d MaxPages=%d", gotOut, defaultFUSEMaxWrite, wantMaxPages)
	}

	// Fresh mount must tear down via holder.Unmount when recording fuse_init fails.
	failMountDescriptor, failPeerDescriptor := newFakeMountSocketPair(t)
	failTarget := t.TempDir()
	failHolder := &fakeHolderClient{
		mountDescriptor:    failMountDescriptor,
		peerDescriptor:     failPeerDescriptor,
		setAttributesError: errors.New("set attributes failed"),
		heldMounts:         make(map[string]*fakeHeldMount),
	}
	driver.dialHolder = func(string) (fuseHolderClient, error) { return failHolder, nil }
	if err := publish("vol-fuse-init-fail", failTarget); err == nil {
		t.Fatal("expected NodePublishVolume to fail when SetAttributes fails")
	}
	if !failHolder.unmountCalled || failHolder.unmountTarget != failTarget {
		t.Errorf("expected failed fresh mount to be unmounted, got unmountCalled=%v target=%q", failHolder.unmountCalled, failHolder.unmountTarget)
	}
	driver.mu.Lock()
	_, activeAfterFail := driver.mounts[failTarget]
	driver.mu.Unlock()
	if activeAfterFail {
		t.Errorf("expected no active mount for %s after SetAttributes failure", failTarget)
	}
}

func TestReattachMaxWrite(t *testing.T) {
	cases := []struct {
		name         string
		entryMaxRead int
		reattach     *gofuse.ReattachConn
		want         int
	}{
		{
			name:         "negotiated 1 MiB",
			entryMaxRead: 1024 * 1024,
			reattach:     &gofuse.ReattachConn{Out: gofuse.InitOut{MaxWrite: 1024 * 1024}},
			want:         1024 * 1024,
		},
		{
			name:         "legacy 128 KiB held mount",
			entryMaxRead: 128 * 1024,
			reattach:     &gofuse.ReattachConn{Out: gofuse.InitOut{MaxWrite: 128 * 1024}},
			want:         128 * 1024,
		},
		{
			name:         "kernel clamped below entry MaxRead",
			entryMaxRead: 1024 * 1024,
			reattach:     &gofuse.ReattachConn{Out: gofuse.InitOut{MaxWrite: 128 * 1024}},
			want:         128 * 1024,
		},
		{
			name:         "legacy entry MaxRead fallback when Out.MaxWrite unset",
			entryMaxRead: 128 * 1024,
			reattach:     &gofuse.ReattachConn{},
			want:         128 * 1024,
		},
		{
			name: "default fallback when both unset",
			want: defaultFUSEMaxWrite,
		},
	}
	for _, tc := range cases {
		if got := reattachMaxWrite(tc.entryMaxRead, tc.reattach); got != tc.want {
			t.Errorf("%s: reattachMaxWrite(%d, %+v) = %d, want %d", tc.name, tc.entryMaxRead, tc.reattach, got, tc.want)
		}
	}
}

func TestReattach_RefusesInvalidFUSEInit(t *testing.T) {
	cases := []struct {
		name  string
		value string
		set   bool
	}{
		{name: "missing", set: false},
		{name: "malformed", value: "{not-json", set: true},
		{name: "zero version", value: "{}", set: true},
		{name: "invalid protocol version", value: `{"In":{"Major":7,"Minor":5},"Out":{"Major":7,"Minor":5}}`, set: true},
	}

	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			ctx := t.Context()
			driver := setupTestDriver(t)
			makeHeld := func(target string) *fakeHolderClient {
				mountDescriptor, peerDescriptor := newFakeMountSocketPair(t)
				held := newFakeHeldMount(target, "vol-invalid-init", "", mountDescriptor, peerDescriptor)
				if testCase.set {
					held.entry.Attributes[holderAttributeFUSEInit] = testCase.value
				} else {
					delete(held.entry.Attributes, holderAttributeFUSEInit)
				}
				return &fakeHolderClient{heldMounts: map[string]*fakeHeldMount{target: held}}
			}

			reattachHolder := makeHeld(t.TempDir())
			driver.dialHolder = func(string) (fuseHolderClient, error) { return reattachHolder, nil }
			if err := driver.reattachHeldMounts(ctx); err != nil {
				t.Fatalf("reattachHeldMounts failed: %v", err)
			}

			publishTarget := t.TempDir()
			publishHolder := makeHeld(publishTarget)
			driver.dialHolder = func(string) (fuseHolderClient, error) { return publishHolder, nil }
			if _, err := driver.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
				VolumeId:      "vol-invalid-init",
				TargetPath:    publishTarget,
				VolumeContext: map[string]string{"mode": "fuse"},
			}); err == nil {
				t.Errorf("expected NodePublishVolume to refuse held mount with %s fuse_init", testCase.name)
			}
			if reattachHolder.unmountCalled || publishHolder.unmountCalled {
				t.Errorf("refused re-attach must not unmount held mount")
			}
			driver.mu.Lock()
			activeCount := len(driver.mounts)
			driver.mu.Unlock()
			if activeCount != 0 {
				t.Errorf("expected 0 active mounts after refused re-attach, got %d", activeCount)
			}
		})
	}
}

func TestFUSEResend_InitAndReattach(t *testing.T) {
	ctx := t.Context()
	driver := setupTestDriver(t)
	freshMountDescriptor, freshPeerDescriptor := newFakeMountSocketPair(t)
	targetDirectory := t.TempDir()
	fakeHolder := &fakeHolderClient{
		mountDescriptor: freshMountDescriptor,
		peerDescriptor:  freshPeerDescriptor,
		initMinor:       40,
		initFlags:       gofuse.CAP_INIT_EXT | gofuse.CAP_HAS_RESEND,
		heldMounts:      make(map[string]*fakeHeldMount),
	}
	driver.dialHolder = func(string) (fuseHolderClient, error) { return fakeHolder, nil }

	if _, err := driver.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId:      "vol-resend",
		TargetPath:    targetDirectory,
		VolumeContext: map[string]string{"mode": "fuse"},
	}); err != nil {
		t.Fatalf("NodePublishVolume failed: %v", err)
	}

	replyBuffer := make([]byte, 128)
	replyBytes, _, err := unix.Recvfrom(freshPeerDescriptor, replyBuffer, unix.MSG_DONTWAIT)
	if err != nil || replyBytes < 52 || uint64(binary.NativeEndian.Uint32(replyBuffer[48:52]))<<32&gofuse.CAP_HAS_RESEND == 0 {
		t.Fatalf("FUSE_INIT reply bytes=%d err=%v, want CAP_HAS_RESEND in Flags2", replyBytes, err)
	}
	if _, _, extraErr := unix.Recvfrom(freshPeerDescriptor, replyBuffer, unix.MSG_DONTWAIT); !errors.Is(extraErr, unix.EAGAIN) {
		t.Fatalf("fresh mount wrote unexpected extra frame: err=%v", extraErr)
	}
	if recorded, parseErr := parseFUSEInitAttribute(fakeHolder.heldMounts[targetDirectory].entry.Attributes); parseErr != nil || !objectfuse.ResendNegotiated(recorded) {
		t.Fatalf("recorded FUSE_INIT = %+v (err=%v), want CAP_HAS_RESEND negotiated", recorded, parseErr)
	}

	// Re-attach on a negotiated connection: expect exactly one FUSE_NOTIFY_RESEND frame.
	driver.mu.Lock()
	oldMount := driver.mounts[targetDirectory]
	delete(driver.mounts, targetDirectory)
	driver.mu.Unlock()
	oldMount.cancelFunc()

	reattachMountDescriptor, reattachPeerDescriptor := newFakeMountSocketPair(t)
	fakeHolder.heldMounts[targetDirectory].mountDescriptor = reattachMountDescriptor
	fakeHolder.heldMounts[targetDirectory].peerDescriptor = reattachPeerDescriptor
	if err := driver.reattachHeldMounts(ctx); err != nil {
		t.Fatalf("reattachHeldMounts (negotiated) failed: %v", err)
	}
	notifyBytes, _, err := unix.Recvfrom(reattachPeerDescriptor, replyBuffer, unix.MSG_DONTWAIT)
	if err != nil || notifyBytes != 16 ||
		binary.NativeEndian.Uint32(replyBuffer[0:4]) != 16 ||
		int32(binary.NativeEndian.Uint32(replyBuffer[4:8])) != -gofuse.NOTIFY_RESEND ||
		binary.NativeEndian.Uint64(replyBuffer[8:16]) != 0 {
		t.Fatalf("FUSE_NOTIFY_RESEND bytes=%d err=%v raw=%x", notifyBytes, err, replyBuffer[:max(notifyBytes, 0)])
	}
	if _, _, extraErr := unix.Recvfrom(reattachPeerDescriptor, replyBuffer, unix.MSG_DONTWAIT); !errors.Is(extraErr, unix.EAGAIN) {
		t.Fatalf("re-attach sent more than one notify frame: err=%v", extraErr)
	}

	// Re-attach without negotiated FUSE_HAS_RESEND: expect no notify and a startup log.
	legacyTarget := t.TempDir()
	legacyMountDescriptor, legacyPeerDescriptor := newFakeMountSocketPair(t)
	legacyHolder := &fakeHolderClient{
		heldMounts: map[string]*fakeHeldMount{
			legacyTarget: newFakeHeldMount(legacyTarget, "vol-legacy", "", legacyMountDescriptor, legacyPeerDescriptor),
		},
	}
	driver.dialHolder = func(string) (fuseHolderClient, error) { return legacyHolder, nil }
	sink := newNodeLoggingTestSink()
	if err := driver.reattachHeldMounts(scoped.WithLog(ctx, logr.New(sink))); err != nil {
		t.Fatalf("reattachHeldMounts (legacy) failed: %v", err)
	}
	if bytesRead, _, readErr := unix.Recvfrom(legacyPeerDescriptor, replyBuffer, unix.MSG_DONTWAIT); !errors.Is(readErr, unix.EAGAIN) {
		t.Fatalf("legacy re-attach wrote unexpected notify: bytes=%d err=%v", bytesRead, readErr)
	}
	if _, found := sink.FindEntry("FUSE_HAS_RESEND not negotiated; in-flight requests from a previous crash will not be replayed"); !found {
		t.Fatalf("expected startup log noting in-flight requests will not be replayed")
	}
}

func TestFUSERequestIDPrefix_PersistAndReattach(t *testing.T) {
	ctx := t.Context()
	driver := setupTestDriver(t)
	mountDescriptor, peerDescriptor := newFakeMountSocketPair(t)
	targetDirectory := t.TempDir()
	fakeHolder := &fakeHolderClient{mountDescriptor: mountDescriptor, peerDescriptor: peerDescriptor, heldMounts: make(map[string]*fakeHeldMount)}
	driver.dialHolder = func(string) (fuseHolderClient, error) { return fakeHolder, nil }

	publishRequest := &csi.NodePublishVolumeRequest{VolumeId: "vol-req-prefix", TargetPath: targetDirectory, VolumeContext: map[string]string{"mode": "fuse"}}
	if _, err := driver.NodePublishVolume(ctx, publishRequest); err != nil {
		t.Fatalf("NodePublishVolume: %v", err)
	}
	recorded, err := parseRequestIDPrefixAttribute(fakeHolder.heldMounts[targetDirectory].entry.Attributes)
	if err != nil || recorded == ([8]byte{}) {
		t.Fatalf("recorded request_id_prefix = (%x, %v), want non-zero", recorded, err)
	}
	detach := func() [8]byte {
		driver.mu.Lock()
		mount := driver.mounts[targetDirectory]
		delete(driver.mounts, targetDirectory)
		driver.mu.Unlock()
		mount.cancelFunc()
		fakeHolder.heldMounts[targetDirectory].mountDescriptor, fakeHolder.heldMounts[targetDirectory].peerDescriptor = newFakeMountSocketPair(t)
		return mount.rawFS.RequestIDPrefix()
	}
	if got := detach(); got != recorded {
		t.Fatalf("initial prefix = %x, want %x", got, recorded)
	}
	if err := driver.reattachHeldMounts(ctx); err != nil || detach() != recorded {
		t.Fatalf("reattachHeldMounts failed or prefix mismatch: %v", err)
	}
	if _, err := driver.NodePublishVolume(ctx, publishRequest); err != nil || detach() != recorded {
		t.Fatalf("NodePublishVolume reattach failed or prefix mismatch: %v", err)
	}
	delete(fakeHolder.heldMounts[targetDirectory].entry.Attributes, holderAttributeRequestIDPrefix)
	if err := driver.reattachHeldMounts(ctx); err != nil {
		t.Fatalf("reattachHeldMounts (legacy): %v", err)
	}
	if got := detach(); got == ([8]byte{}) || got == recorded {
		t.Fatalf("legacy prefix = %x, want fresh non-zero fallback", got)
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
	payload := []byte("promoted-dirty-until-unpublish")
	if _, ok := cache.WriteAt(inode, 0, payload, 0, objectfuse.ChunkBase{Generation: cache.GetGeneration(inode)}, time.Now()); !ok {
		t.Fatalf("cache.WriteAt failed")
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

func TestDriverShutdown_FlushesDirtyFUSECachesWithoutUnmounting(t *testing.T) {
	ctx := t.Context()
	driver := setupTestDriver(t)
	baseClient, err := driver.getClient(ctx)
	if err != nil {
		t.Fatalf("getClient failed: %v", err)
	}

	stagePromotedDirty := func(client pb.ObjectFSControllerClient, volumeID string, payload []byte) (*objectfuse.NodeCache, *objectfuse.ObjectFS, uint64) {
		cache := objectfuse.NewNodeCache(4 * 1024 * 1024)
		rawFS := objectfuse.NewObjectFS(client, volumeID, cache)
		var created gofuse.CreateOut
		if fuseStatus := rawFS.Create(nil, &gofuse.CreateIn{InHeader: gofuse.InHeader{NodeId: gofuse.FUSE_ROOT_ID}, Mode: 0644}, "dirty.txt", &created); fuseStatus != gofuse.OK {
			t.Fatalf("Create(%s) failed: %v", volumeID, fuseStatus)
		}
		inode := created.EntryOut.NodeId
		if _, ok := cache.WriteAt(inode, 0, payload, 0, objectfuse.ChunkBase{Generation: cache.GetGeneration(inode)}, time.Now()); !ok {
			t.Fatalf("cache.WriteAt(%s) failed", volumeID)
		}
		return cache, rawFS, inode
	}

	// Verify write-through Write fails immediately when controller WriteFile fails and leaves no dirty bytes.
	failingCache, failingFS, failingInode := stagePromotedDirty(&unpublishTraceClient{ObjectFSControllerClient: baseClient, failWrite: true}, "vol-shutdown-fail", []byte("failing-promoted"))
	var createdWriteThrough gofuse.CreateOut
	if fuseStatus := failingFS.Create(nil, &gofuse.CreateIn{InHeader: gofuse.InHeader{NodeId: gofuse.FUSE_ROOT_ID}, Mode: 0644}, "wt-fail.txt", &createdWriteThrough); fuseStatus != gofuse.OK {
		t.Fatalf("Create(wt-fail.txt) failed: %v", fuseStatus)
	}
	if _, fuseStatus := failingFS.Write(nil, &gofuse.WriteIn{InHeader: gofuse.InHeader{NodeId: createdWriteThrough.EntryOut.NodeId}, Fh: createdWriteThrough.OpenOut.Fh}, []byte("must-fail")); fuseStatus == gofuse.OK {
		t.Fatalf("expected write-through Write to fail when controller WriteFile fails")
	}
	if failingCache.IsInodeDirty(createdWriteThrough.EntryOut.NodeId) {
		t.Fatalf("expected failed write-through Write not to leave dirty data in cache")
	}
	_ = failingInode

	payload := []byte("promoted-across-sigterm")
	healthyCache, healthyFS, healthyInode := stagePromotedDirty(baseClient, "vol-shutdown-ok", payload)
	if healthyCache.GetDirtyBytes() == 0 {
		t.Fatalf("expected dirty bytes > 0 before shutdown")
	}

	// Verify acknowledged write-through FUSE_WRITE is already visible on controller before shutdown (SIGKILL-safe).
	var createdWT gofuse.CreateOut
	if fuseStatus := healthyFS.Create(nil, &gofuse.CreateIn{InHeader: gofuse.InHeader{NodeId: gofuse.FUSE_ROOT_ID}, Mode: 0644}, "wt-ok.txt", &createdWT); fuseStatus != gofuse.OK {
		t.Fatalf("Create(wt-ok.txt) failed: %v", fuseStatus)
	}
	writeThroughPayload := []byte("sigkill-safe-write-through")
	if written, fuseStatus := healthyFS.Write(nil, &gofuse.WriteIn{InHeader: gofuse.InHeader{NodeId: createdWT.EntryOut.NodeId}, Fh: createdWT.OpenOut.Fh}, writeThroughPayload); fuseStatus != gofuse.OK || int(written) != len(writeThroughPayload) {
		t.Fatalf("Write(wt-ok.txt) failed: written=%d status=%v", written, fuseStatus)
	}
	if healthyCache.IsInodeDirty(createdWT.EntryOut.NodeId) {
		t.Fatalf("expected write-through inode not to be dirty after Write")
	}
	if beforeShutdownResp, err := baseClient.ReadFile(ctx, &pb.ReadFileRequest{VolumeId: "vol-shutdown-ok", Inode: createdWT.EntryOut.NodeId, Size: int64(len(writeThroughPayload))}); err != nil || beforeShutdownResp.GetError() != 0 || string(beforeShutdownResp.GetData()) != string(writeThroughPayload) {
		t.Fatalf("controller ReadFile before shutdown = (%q, err=%v, errno=%d), want %q", beforeShutdownResp.GetData(), err, beforeShutdownResp.GetError(), writeThroughPayload)
	}

	watchCtx, watchCancel := context.WithCancel(ctx)
	exclusiveCtx, exclusiveCancel := context.WithCancel(ctx)
	renewCtx, renewCancel := context.WithCancel(ctx)
	fakeHolder := &fakeHolderClient{}
	driver.dialHolder = func(socketPath string) (fuseHolderClient, error) { return fakeHolder, nil }

	root := t.TempDir()
	driver.mu.Lock()
	driver.mounts[filepath.Join(root, "a-failing")] = &activeMount{rawFS: failingFS, volumeID: "vol-shutdown-fail", mode: volumemode.String(pb.VolumeMode_FUSE)}
	driver.mounts[filepath.Join(root, "b-healthy")] = &activeMount{rawFS: healthyFS, cancelFunc: watchCancel, volumeID: "vol-shutdown-ok", mode: volumemode.String(pb.VolumeMode_FUSE)}
	driver.mounts[filepath.Join(root, "c-exclusive")] = &activeMount{cancelFunc: exclusiveCancel, renewCancel: renewCancel, volumeID: "vol-shutdown-exclusive", mode: volumemode.String(pb.VolumeMode_EXCLUSIVE_LOCAL)}
	driver.mu.Unlock()

	driver.shutdown(ctx)

	if watchCtx.Err() == nil || exclusiveCtx.Err() == nil || renewCtx.Err() == nil {
		t.Fatalf("expected mount background contexts to be cancelled on shutdown")
	}
	if healthyCache.GetDirtyBytes() != 0 {
		t.Fatalf("expected NodeCache dirty bytes to be 0 after shutdown, got %d", healthyCache.GetDirtyBytes())
	}
	if fakeHolder.unmountCalled {
		t.Fatalf("expected holder.Unmount not to be called during shutdown")
	}
	readResponse, err := baseClient.ReadFile(ctx, &pb.ReadFileRequest{VolumeId: "vol-shutdown-ok", Inode: healthyInode, Size: int64(len(payload))})
	if err != nil || readResponse.GetError() != 0 || string(readResponse.GetData()) != string(payload) {
		t.Fatalf("controller ReadFile = (%q, err=%v, errno=%d), want %q", readResponse.GetData(), err, readResponse.GetError(), payload)
	}
}

func TestDriverClose_KeepsClientConnOpenWhileFUSEServerActive(t *testing.T) {
	connection, err := grpc.NewClient("passthrough:///127.0.0.1:0", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}
	driver := &objectFSDriver{
		clientConn: connection,
		mounts: map[string]*activeMount{
			"/mnt/active": {server: &gofuse.Server{}},
		},
	}
	t.Cleanup(func() {
		if driver.clientConn != nil {
			if closeErr := connection.Close(); closeErr != nil {
				t.Errorf("close test connection: %v", closeErr)
			}
		}
	})
	if err := driver.Close(); err != nil {
		t.Fatalf("driver.Close with active FUSE mount: %v", err)
	}
	if driver.clientConn == nil {
		t.Fatalf("expected clientConn to remain open while an active FUSE server is serving")
	}

	delete(driver.mounts, "/mnt/active")
	if err := driver.Close(); err != nil {
		t.Fatalf("driver.Close without active FUSE mounts: %v", err)
	}
	if driver.clientConn != nil {
		t.Fatalf("expected clientConn to be closed once no active FUSE mounts remain")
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

func TestNodePublishVolume_FuseOnly(t *testing.T) {
	driver := setupTestDriver(t)
	driver.fuseOnly = true

	_, err := driver.NodePublishVolume(t.Context(), &csi.NodePublishVolumeRequest{
		VolumeId:      "vol-exclusive-disabled",
		TargetPath:    filepath.Join(t.TempDir(), "exclusive-target"),
		VolumeContext: map[string]string{"mode": "exclusive-local"},
		VolumeCapability: &csi.VolumeCapability{
			AccessMode: &csi.VolumeCapability_AccessMode{
				Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_SINGLE_WRITER,
			},
		},
	})
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("expected FailedPrecondition for exclusive-local under --fuse-only, got: %v", err)
	}

	// Verify FUSE publish does not create targetPath locally on the node-daemon filesystem.
	unmountedTarget := filepath.Join(t.TempDir(), "nonexistent-parent", "mount")
	driver.dialHolder = func(socketPath string) (fuseHolderClient, error) {
		return nil, errors.New("holder dial sentinel")
	}
	_, err = driver.NodePublishVolume(t.Context(), &csi.NodePublishVolumeRequest{
		VolumeId:   "vol-fuse-no-mkdir",
		TargetPath: unmountedTarget,
	})
	if err == nil || !strings.Contains(err.Error(), "holder dial sentinel") {
		t.Fatalf("expected holder dial sentinel error, got: %v", err)
	}
	if _, statErr := os.Stat(unmountedTarget); !os.IsNotExist(statErr) {
		t.Fatalf("expected target path %s not to be created by node daemon, stat err: %v", unmountedTarget, statErr)
	}
}

func TestOptionsParseAndValidate(t *testing.T) {
	defaults, err := parseOptions(flag.NewFlagSet("objectfs-node-daemon", flag.ContinueOnError), nil)
	if err != nil {
		t.Fatalf("parseOptions(defaults): %v", err)
	}
	wantDefaults := Options{
		Endpoint:               "unix:///tmp/csi.sock",
		ControllerAddress:      "objectfs-controller:50051",
		ClientCertDir:          "/etc/objectfs/certs/client",
		CacheSizeMB:            128,
		DiskCacheSizeMB:        10240,
		CacheDir:               "/var/cache/objectfs",
		ControllerRPCTimeout:   90 * time.Second,
		ControllerSyncTimeout:  10 * time.Minute,
		BackgroundSyncInterval: 30 * time.Second,
	}
	if defaults != wantDefaults {
		t.Fatalf("defaults = %+v, want %+v", defaults, wantDefaults)
	}
	if err := defaults.Validate(); err == nil || !strings.Contains(err.Error(), "--node-id") {
		t.Fatalf("Validate(missing node-id) = %v, want --node-id error", err)
	}

	t.Setenv("STORAGE_NODE_ID", "env-node")
	t.Setenv("STORAGE_FUSE_HOLDER_SOCKET", "/run/objectfs/holder.sock")
	t.Setenv("STORAGE_CACHE_SIZE_MB", "256")
	t.Setenv("STORAGE_FUSE_ONLY", "true")
	t.Setenv("STORAGE_CACHE_DIR", "")
	parsed, err := parseOptions(flag.NewFlagSet("objectfs-node-daemon", flag.ContinueOnError), []string{"--node-id=cli-node", "--v=0"})
	if err != nil {
		t.Fatalf("parseOptions(env+cli): %v", err)
	}
	if parsed.NodeID != "cli-node" || parsed.FuseHolderSocket != "/run/objectfs/holder.sock" || parsed.CacheSizeMB != 256 || !parsed.FuseOnly || parsed.CacheDir != "/var/cache/objectfs" {
		t.Fatalf("parsed = %+v, want node=cli-node socket=/run/objectfs/holder.sock cache=256 fuseOnly=true cacheDir=/var/cache/objectfs", parsed)
	}
	if err := parsed.Validate(); err != nil {
		t.Fatalf("Validate(valid) = %v", err)
	}

	parsed.FuseHolderSocket = ""
	if err := parsed.Validate(); err == nil || !strings.Contains(err.Error(), "--fuse-holder-socket") {
		t.Fatalf("Validate(missing socket) = %v, want --fuse-holder-socket error", err)
	}
}

func TestFUSEWritebackCache_AccessModeAndReattach(t *testing.T) {
	cases := []struct {
		name     string
		mode     csi.VolumeCapability_AccessMode_Mode
		readonly bool
		wantWB   bool
	}{
		{"single-node-writer", csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER, false, true},
		{"single-node-single-writer", csi.VolumeCapability_AccessMode_SINGLE_NODE_SINGLE_WRITER, false, true},
		{"single-node-writer-readonly", csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER, true, false},
		{"single-node-multi-writer", csi.VolumeCapability_AccessMode_SINGLE_NODE_MULTI_WRITER, false, false},
		{"multi-node-multi-writer", csi.VolumeCapability_AccessMode_MULTI_NODE_MULTI_WRITER, false, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			driver := setupTestDriver(t)
			mountFD, peerFD := newFakeMountSocketPair(t)
			target := t.TempDir()
			holder := &fakeHolderClient{
				mountDescriptor: mountFD,
				peerDescriptor:  peerFD,
				initMinor:       40,
				initFlags:       gofuse.CAP_INIT_EXT | gofuse.CAP_HAS_RESEND | gofuse.CAP_WRITEBACK_CACHE,
				heldMounts:      make(map[string]*fakeHeldMount),
			}
			driver.dialHolder = func(string) (fuseHolderClient, error) { return holder, nil }
			if _, err := driver.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
				VolumeId:   "vol-wb-" + tc.name,
				TargetPath: target,
				Readonly:   tc.readonly,
				VolumeCapability: &csi.VolumeCapability{
					AccessMode: &csi.VolumeCapability_AccessMode{Mode: tc.mode},
				},
			}); err != nil {
				t.Fatalf("NodePublishVolume: %v", err)
			}
			recorded, err := parseFUSEInitAttribute(holder.heldMounts[target].entry.Attributes)
			if err != nil {
				t.Fatalf("parseFUSEInitAttribute: %v", err)
			}
			if gotWB := recorded.Out.Flags&gofuse.CAP_WRITEBACK_CACHE != 0; gotWB != tc.wantWB {
				t.Fatalf("CAP_WRITEBACK_CACHE negotiated = %v, want %v", gotWB, tc.wantWB)
			}
			if tc.wantWB {
				reattachFD, reattachPeerFD := newFakeMountSocketPair(t)
				holder.heldMounts[target].mountDescriptor = reattachFD
				holder.heldMounts[target].peerDescriptor = reattachPeerFD
				reattachedDriver := setupTestDriver(t)
				reattachedDriver.dialHolder = func(string) (fuseHolderClient, error) { return holder, nil }
				if err := reattachedDriver.reattachHeldMounts(ctx); err != nil {
					t.Fatalf("reattachHeldMounts: %v", err)
				}
				conn := reattachedDriver.mounts[target].rawFS.Conn()
				if conn == nil || conn.Out().Flags&gofuse.CAP_WRITEBACK_CACHE == 0 {
					t.Fatalf("reattached mount lost CAP_WRITEBACK_CACHE")
				}
			}
		})
	}
}
