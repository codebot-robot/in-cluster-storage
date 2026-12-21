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
	"testing"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	pb "github.com/gke-labs/in-cluster-storage/pkg/api/objectfs/v1alpha1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func testVolumeCapability(mode csi.VolumeCapability_AccessMode_Mode) *csi.VolumeCapability {
	return &csi.VolumeCapability{
		AccessType: &csi.VolumeCapability_Mount{Mount: &csi.VolumeCapability_MountVolume{}},
		AccessMode: &csi.VolumeCapability_AccessMode{Mode: mode},
	}
}

func mustCreateCSIVolume(t *testing.T, csiController *CSIController, volumeID string, mode csi.VolumeCapability_AccessMode_Mode) {
	t.Helper()
	if _, err := csiController.CreateVolume(t.Context(), &csi.CreateVolumeRequest{
		Name:               volumeID,
		VolumeCapabilities: []*csi.VolumeCapability{testVolumeCapability(mode)},
	}); err != nil {
		t.Fatalf("CreateVolume(%s) failed: %v", volumeID, err)
	}
}

func TestCSIControllerPublishUnpublish_AttachLifecycle(t *testing.T) {
	ctx := t.Context()
	clock := &testClock{now: time.Date(2026, time.December, 21, 12, 0, 0, 0, time.UTC)}
	server := NewTestServer(t, NewMemoryBackend(), WithServerClock(clock), WithExclusiveLeaseTTL(30*time.Second))
	csiController := NewCSIController(server)

	const volumeID = "csi-attach-lifecycle"
	publish := func(nodeID string) error {
		_, err := csiController.ControllerPublishVolume(ctx, &csi.ControllerPublishVolumeRequest{
			VolumeId:         volumeID,
			NodeId:           nodeID,
			VolumeCapability: testVolumeCapability(csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER),
		})
		return err
	}

	if err := publish("node-1"); status.Code(err) != codes.NotFound {
		t.Fatalf("publish missing volume code = %v, want NotFound", status.Code(err))
	}
	mustCreateCSIVolume(t, csiController, volumeID, csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER)

	// Same-node publish is idempotent; conflicting node is rejected even after 5 minutes.
	if err := publish("node-1"); err != nil {
		t.Fatalf("publish(node-1) failed: %v", err)
	}
	if err := publish("node-1"); err != nil {
		t.Fatalf("idempotent publish(node-1) failed: %v", err)
	}
	clock.Advance(5 * time.Minute)
	if err := publish("node-2"); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("conflicting publish after 5m code = %v, want FailedPrecondition", status.Code(err))
	}

	// Wrong-node unpublish is a no-op; holder unpublish (idempotent) releases ownership.
	if _, err := csiController.ControllerUnpublishVolume(ctx, &csi.ControllerUnpublishVolumeRequest{VolumeId: volumeID, NodeId: "node-2"}); err != nil {
		t.Fatalf("unpublish(node-2) failed: %v", err)
	}
	if err := publish("node-2"); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("conflicting publish after wrong-node unpublish code = %v, want FailedPrecondition", status.Code(err))
	}
	for range 2 {
		if _, err := csiController.ControllerUnpublishVolume(ctx, &csi.ControllerUnpublishVolumeRequest{VolumeId: volumeID, NodeId: "node-1"}); err != nil {
			t.Fatalf("unpublish(node-1) failed: %v", err)
		}
	}
	if err := publish("node-2"); err != nil {
		t.Fatalf("publish(node-2) after detach failed: %v", err)
	}

	if _, err := csiController.DeleteVolume(ctx, &csi.DeleteVolumeRequest{VolumeId: volumeID}); err != nil {
		t.Fatalf("DeleteVolume failed: %v", err)
	}
	if err := publish("node-2"); status.Code(err) != codes.NotFound {
		t.Fatalf("publish deleted volume code = %v, want NotFound", status.Code(err))
	}
}

func TestCSIControllerPublishUnpublish_ExclusiveLeaseFencing(t *testing.T) {
	ctx := t.Context()
	clock := &testClock{now: time.Date(2026, time.December, 21, 12, 0, 0, 0, time.UTC)}
	server := NewTestServer(t, NewMemoryBackend(), WithServerClock(clock), WithExclusiveLeaseTTL(30*time.Second))
	csiController := NewCSIController(server)

	const volumeID = "csi-exclusive-fencing"
	mustCreateCSIVolume(t, csiController, volumeID, csi.VolumeCapability_AccessMode_SINGLE_NODE_SINGLE_WRITER)

	publish := func(nodeID string) error {
		_, err := csiController.ControllerPublishVolume(ctx, &csi.ControllerPublishVolumeRequest{
			VolumeId:         volumeID,
			NodeId:           nodeID,
			VolumeCapability: testVolumeCapability(csi.VolumeCapability_AccessMode_SINGLE_NODE_SINGLE_WRITER),
			VolumeContext:    map[string]string{"mode": "exclusive-local"},
		})
		return err
	}

	if err := publish("node-1"); err != nil {
		t.Fatalf("publish(node-1) failed: %v", err)
	}
	if _, err := server.AcquireExclusive(ctx, &pb.AcquireExclusiveRequest{
		VolumeId: volumeID, NodeId: "node-1", MountId: "/var/lib/kubelet/pods/a/mount",
	}); err != nil {
		t.Fatalf("AcquireExclusive(node-1) failed: %v", err)
	}

	// Force-detach while node-1's exclusive lease is live still fences node-2 until lease expiry.
	if _, err := csiController.ControllerUnpublishVolume(ctx, &csi.ControllerUnpublishVolumeRequest{VolumeId: volumeID, NodeId: "node-1"}); err != nil {
		t.Fatalf("unpublish(node-1) failed: %v", err)
	}
	if err := publish("node-2"); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("publish(node-2) while exclusive lease live code = %v, want FailedPrecondition", status.Code(err))
	}
	clock.Advance(31 * time.Second)
	if err := publish("node-2"); err != nil {
		t.Fatalf("publish(node-2) after exclusive lease expiry failed: %v", err)
	}
}

func TestCSIControllerPublishUnpublish_EndpointAndMultiNode(t *testing.T) {
	ctx := t.Context()
	server := NewTestServer(t, NewMemoryBackend())
	csiController := NewCSIController(server)

	const volumeID = "csi-endpoint-multinode"
	mustCreateCSIVolume(t, csiController, volumeID, csi.VolumeCapability_AccessMode_MULTI_NODE_MULTI_WRITER)

	for _, nodeID := range []string{"node-1", "node-2"} {
		publishResponse, err := csiController.ControllerPublishVolume(ctx, &csi.ControllerPublishVolumeRequest{
			VolumeId:         volumeID,
			NodeId:           nodeID,
			VolumeCapability: testVolumeCapability(csi.VolumeCapability_AccessMode_MULTI_NODE_MULTI_WRITER),
		})
		if err != nil {
			t.Fatalf("ControllerPublishVolume(%s) failed: %v", nodeID, err)
		}
		if endpoint := publishResponse.GetPublishContext()[publishContextControllerEndpoint]; endpoint != "" {
			t.Fatalf("single-controller publish endpoint = %q, want empty", endpoint)
		}
	}

	if _, err := server.MetaServer().RegisterVolumeController(ctx, &pb.RegisterVolumeControllerRequest{
		ControllerId: "vc-1", Endpoint: "vc-1.objectfs:50051", MaxVolumes: 4,
	}); err != nil {
		t.Fatalf("RegisterVolumeController failed: %v", err)
	}
	resolvedResponse, err := csiController.ControllerPublishVolume(ctx, &csi.ControllerPublishVolumeRequest{
		VolumeId:         volumeID,
		NodeId:           "node-1",
		VolumeCapability: testVolumeCapability(csi.VolumeCapability_AccessMode_MULTI_NODE_MULTI_WRITER),
	})
	if err != nil {
		t.Fatalf("ControllerPublishVolume with registered controller failed: %v", err)
	}
	if got := resolvedResponse.GetPublishContext()[publishContextControllerEndpoint]; got != "vc-1.objectfs:50051" {
		t.Fatalf("PublishContext[controller_endpoint] = %q, want %q", got, "vc-1.objectfs:50051")
	}
}
