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

func mustCreateCSISnapshot(t *testing.T, csiController *CSIController, sourceVolumeID, snapshotName string) *csi.Snapshot {
	t.Helper()
	response, err := csiController.CreateSnapshot(t.Context(), &csi.CreateSnapshotRequest{
		SourceVolumeId: sourceVolumeID,
		Name:           snapshotName,
	})
	if err != nil {
		t.Fatalf("CreateSnapshot(%s/%s) failed: %v", sourceVolumeID, snapshotName, err)
	}
	return response.GetSnapshot()
}

func TestCSIControllerSnapshots_CreateAndDelete(t *testing.T) {
	ctx := t.Context()
	server := NewTestServer(t, NewMemoryBackend())
	csiController := NewCSIController(server)

	capabilitiesResponse, err := csiController.ControllerGetCapabilities(ctx, &csi.ControllerGetCapabilitiesRequest{})
	if err != nil {
		t.Fatalf("ControllerGetCapabilities failed: %v", err)
	}
	hasCreateDelete, hasList := false, false
	for _, capability := range capabilitiesResponse.GetCapabilities() {
		switch capability.GetRpc().GetType() {
		case csi.ControllerServiceCapability_RPC_CREATE_DELETE_SNAPSHOT:
			hasCreateDelete = true
		case csi.ControllerServiceCapability_RPC_LIST_SNAPSHOTS:
			hasList = true
		}
	}
	if !hasCreateDelete || !hasList {
		t.Fatalf("capabilities missing snapshot RPCs: createDelete=%v list=%v", hasCreateDelete, hasList)
	}
	if _, err := csiController.CreateSnapshot(ctx, &csi.CreateSnapshotRequest{SourceVolumeId: "missing-volume", Name: "snap-1"}); status.Code(err) != codes.NotFound {
		t.Fatalf("CreateSnapshot missing volume code = %v, want NotFound", status.Code(err))
	}

	const volumeID = "csi-snap-vol"
	mustCreateCSIVolume(t, csiController, volumeID, csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER)
	writeFileContent(t, ctx, server, volumeID, "hello.txt", "v1", true)

	first := mustCreateCSISnapshot(t, csiController, volumeID, "snap-1")
	wantID := volumeID + "/snap-1"
	if first.GetSnapshotId() != wantID || first.GetSourceVolumeId() != volumeID || !first.GetReadyToUse() || first.GetCreationTime() == nil {
		t.Fatalf("unexpected snapshot: %+v", first)
	}
	retry := mustCreateCSISnapshot(t, csiController, volumeID, "snap-1")
	if retry.GetSnapshotId() != wantID || !retry.GetCreationTime().AsTime().Equal(first.GetCreationTime().AsTime()) {
		t.Fatalf("idempotent snapshot = %+v, want %+v", retry, first)
	}

	writeFileContent(t, ctx, server, volumeID, "hello.txt", "v2", false)
	mustCreateCSISnapshot(t, csiController, volumeID, "snap-2")

	for range 2 {
		if _, err := csiController.DeleteSnapshot(ctx, &csi.DeleteSnapshotRequest{SnapshotId: wantID}); err != nil {
			t.Fatalf("DeleteSnapshot(%s) failed: %v", wantID, err)
		}
	}
	listed, err := csiController.ListSnapshots(ctx, &csi.ListSnapshotsRequest{SnapshotId: wantID})
	if err != nil || len(listed.GetEntries()) != 0 {
		t.Fatalf("ListSnapshots after delete = (%+v, %v), want empty", listed, err)
	}
	if _, err := csiController.DeleteSnapshot(ctx, &csi.DeleteSnapshotRequest{SnapshotId: "unknown-volume/snap-x"}); err != nil {
		t.Fatalf("DeleteSnapshot missing volume should be idempotent, got: %v", err)
	}
	if _, err := csiController.DeleteSnapshot(ctx, &csi.DeleteSnapshotRequest{SnapshotId: volumeID + "/snap-2"}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("DeleteSnapshot newest code = %v, want FailedPrecondition", status.Code(err))
	}
}

func TestCSIControllerSnapshots_ListAndPaging(t *testing.T) {
	ctx := t.Context()
	server := NewTestServer(t, NewMemoryBackend())
	csiController := NewCSIController(server)

	const firstVolumeID = "csi-list-vol-a"
	const secondVolumeID = "csi-list-vol-b"
	mustCreateCSIVolume(t, csiController, firstVolumeID, csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER)
	mustCreateCSIVolume(t, csiController, secondVolumeID, csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER)

	writeFileContent(t, ctx, server, firstVolumeID, "hello.txt", "v1", true)
	first := mustCreateCSISnapshot(t, csiController, firstVolumeID, "snap-1")
	writeFileContent(t, ctx, server, firstVolumeID, "hello.txt", "v2", false)
	mustCreateCSISnapshot(t, csiController, firstVolumeID, "snap-2")
	mustCreateCSISnapshot(t, csiController, secondVolumeID, "snap-b1")

	byID, err := csiController.ListSnapshots(ctx, &csi.ListSnapshotsRequest{SnapshotId: first.GetSnapshotId()})
	if err != nil || len(byID.GetEntries()) != 1 || byID.GetEntries()[0].GetSnapshot().GetSnapshotId() != first.GetSnapshotId() {
		t.Fatalf("ListSnapshots(by ID) = (%+v, %v), want [%s]", byID, err, first.GetSnapshotId())
	}
	byVolume, err := csiController.ListSnapshots(ctx, &csi.ListSnapshotsRequest{SourceVolumeId: firstVolumeID})
	if err != nil || len(byVolume.GetEntries()) != 2 {
		t.Fatalf("ListSnapshots(by volume) = (%+v, %v), want 2 entries", byVolume, err)
	}

	var collectedIDs []string
	for token := ""; ; {
		page, err := csiController.ListSnapshots(ctx, &csi.ListSnapshotsRequest{MaxEntries: 2, StartingToken: token})
		if err != nil {
			t.Fatalf("ListSnapshots(paged) failed: %v", err)
		}
		for _, entry := range page.GetEntries() {
			collectedIDs = append(collectedIDs, entry.GetSnapshot().GetSnapshotId())
		}
		if token = page.GetNextToken(); token == "" {
			break
		}
	}
	if len(collectedIDs) != 3 {
		t.Fatalf("paginated snapshot IDs = %v, want 3 entries", collectedIDs)
	}
	if _, err := csiController.ListSnapshots(ctx, &csi.ListSnapshotsRequest{StartingToken: "not-a-valid-token"}); status.Code(err) != codes.Aborted {
		t.Fatalf("ListSnapshots invalid token code = %v, want Aborted", status.Code(err))
	}
}

func TestCSIControllerCreateVolume_FromSnapshotContentSource(t *testing.T) {
	ctx := t.Context()
	server := NewTestServer(t, NewMemoryBackend())
	csiController := NewCSIController(server)

	const sourceVolumeID = "csi-source-vol"
	const cloneVolumeID = "csi-clone-vol"
	mustCreateCSIVolume(t, csiController, sourceVolumeID, csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER)
	writeFileContent(t, ctx, server, sourceVolumeID, "data.txt", "snapshot-payload", true)
	snapshotID := mustCreateCSISnapshot(t, csiController, sourceVolumeID, "base-snap").GetSnapshotId()

	writeFileContent(t, ctx, server, sourceVolumeID, "data.txt", "updated-payload", false)
	otherSnapshotID := mustCreateCSISnapshot(t, csiController, sourceVolumeID, "other-snap").GetSnapshotId()

	createFromSnapshot := func(targetVolumeID, sourceSnapshotID string) (*csi.CreateVolumeResponse, error) {
		return csiController.CreateVolume(ctx, &csi.CreateVolumeRequest{
			Name:               targetVolumeID,
			VolumeCapabilities: []*csi.VolumeCapability{testVolumeCapability(csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER)},
			VolumeContentSource: &csi.VolumeContentSource{
				Type: &csi.VolumeContentSource_Snapshot{
					Snapshot: &csi.VolumeContentSource_SnapshotSource{SnapshotId: sourceSnapshotID},
				},
			},
		})
	}

	cloneResponse, err := createFromSnapshot(cloneVolumeID, snapshotID)
	if err != nil {
		t.Fatalf("CreateVolume(from snapshot) failed: %v", err)
	}
	if got := cloneResponse.GetVolume().GetContentSource().GetSnapshot().GetSnapshotId(); got != snapshotID {
		t.Fatalf("CreateVolume response ContentSource = %q, want %q", got, snapshotID)
	}
	if got := readFileContent(t, ctx, server, cloneVolumeID, "data.txt"); got != "snapshot-payload" {
		t.Fatalf("cloned volume data.txt = %q, want %q", got, "snapshot-payload")
	}

	retryResponse, err := createFromSnapshot(cloneVolumeID, snapshotID)
	if err != nil || retryResponse.GetVolume().GetContentSource().GetSnapshot().GetSnapshotId() != snapshotID {
		t.Fatalf("idempotent CreateVolume(from snapshot) = (%+v, %v), want %q", retryResponse, err, snapshotID)
	}
	if _, err := createFromSnapshot(cloneVolumeID, otherSnapshotID); status.Code(err) != codes.AlreadyExists {
		t.Fatalf("conflicting CreateVolume(from snapshot) code = %v, want AlreadyExists", status.Code(err))
	}
	if _, err := createFromSnapshot("csi-missing-source-clone", "missing-vol/snap-1"); status.Code(err) != codes.NotFound {
		t.Fatalf("CreateVolume(missing source volume) code = %v, want NotFound", status.Code(err))
	}
	if _, err := csiController.CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name:               "csi-unsupported-source",
		VolumeCapabilities: []*csi.VolumeCapability{testVolumeCapability(csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER)},
		VolumeContentSource: &csi.VolumeContentSource{
			Type: &csi.VolumeContentSource_Volume{
				Volume: &csi.VolumeContentSource_VolumeSource{VolumeId: sourceVolumeID},
			},
		},
	}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("CreateVolume(volume content source) code = %v, want InvalidArgument", status.Code(err))
	}
}
