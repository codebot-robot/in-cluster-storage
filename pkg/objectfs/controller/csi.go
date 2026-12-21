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
	"context"
	"errors"
	"path"
	"slices"
	"strings"

	"github.com/container-storage-interface/spec/lib/go/csi"
	pb "github.com/gke-labs/in-cluster-storage/pkg/api/objectfs/v1alpha1"
	sdsv1 "github.com/gke-labs/in-cluster-storage/pkg/api/sds/v1"
	"github.com/gke-labs/in-cluster-storage/pkg/objectfs/consistency"
	"github.com/gke-labs/in-cluster-storage/pkg/objectfs/meta"
	"github.com/gke-labs/in-cluster-storage/pkg/objectfs/metadatadurability"
	"github.com/gke-labs/in-cluster-storage/pkg/objectfs/volumemode"
	"github.com/gke-labs/in-cluster-storage/pkg/objectfs/waldurability"
	"github.com/gke-labs/in-cluster-storage/pkg/protoenum"
	"github.com/gke-labs/in-cluster-storage/pkg/scoped"
	"go.opentelemetry.io/otel/attribute"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	spanCSIControllerPublish   = "objectfs.csi.controller_publish_volume"
	spanCSIControllerUnpublish = "objectfs.csi.controller_unpublish_volume"
	spanCSICreateSnapshot      = "objectfs.csi.create_snapshot"
	spanCSIDeleteSnapshot      = "objectfs.csi.delete_snapshot"
	spanCSIListSnapshots       = "objectfs.csi.list_snapshots"

	attributeCSINodeID             = "objectfs.csi.node_id"
	attributeCSIAccessMode         = "objectfs.csi.access_mode"
	attributeCSIControllerEndpoint = "objectfs.csi.controller_endpoint"
	attributeCSISnapshotID         = "objectfs.csi.snapshot_id"
	attributeCSISnapshotName       = "objectfs.csi.snapshot_name"

	publishContextControllerEndpoint = "controller_endpoint"

	csiExtraCreateMetadataPrefix = "csi.storage.k8s.io/"
)

func parseBlobDurability(value string) (pb.BlobDurability, error) {
	number, err := protoenum.Parse(pb.BlobDurability(0).Descriptor(), value)
	return pb.BlobDurability(number), err
}

func validateCreateVolumeParameters(parameters map[string]string) error {
	var unknown []string
	for key := range parameters {
		if strings.HasPrefix(key, csiExtraCreateMetadataPrefix) {
			continue
		}
		switch key {
		case "consistency",
			"metadata-durability",
			"blob-durability",
			waldurability.ParameterName,
			"mode",
			"checkpointInterval":
		default:
			unknown = append(unknown, key)
		}
	}
	if len(unknown) > 0 {
		slices.Sort(unknown)
		return status.Errorf(codes.InvalidArgument, "unknown volume parameter(s): %s", strings.Join(unknown, ", "))
	}
	return nil
}

// CSIController implements the CSI IdentityServer and ControllerServer interfaces.
type CSIController struct {
	csi.UnimplementedIdentityServer
	csi.UnimplementedControllerServer
	server *Server
}

func NewCSIController(server *Server) *CSIController {
	return &CSIController{
		server: server,
	}
}

// Identity Server Implementation

func (c *CSIController) GetPluginInfo(ctx context.Context, req *csi.GetPluginInfoRequest) (*csi.GetPluginInfoResponse, error) {
	return &csi.GetPluginInfoResponse{
		Name:          "objectfs.labs.gke.io",
		VendorVersion: "0.0.1",
	}, nil
}

func (c *CSIController) GetPluginCapabilities(ctx context.Context, req *csi.GetPluginCapabilitiesRequest) (*csi.GetPluginCapabilitiesResponse, error) {
	return &csi.GetPluginCapabilitiesResponse{
		Capabilities: []*csi.PluginCapability{
			{
				Type: &csi.PluginCapability_Service_{
					Service: &csi.PluginCapability_Service{
						Type: csi.PluginCapability_Service_CONTROLLER_SERVICE,
					},
				},
			},
		},
	}, nil
}

func (c *CSIController) Probe(ctx context.Context, req *csi.ProbeRequest) (*csi.ProbeResponse, error) {
	return &csi.ProbeResponse{}, nil
}

// Controller Server Implementation

func (c *CSIController) CreateVolume(ctx context.Context, req *csi.CreateVolumeRequest) (*csi.CreateVolumeResponse, error) {
	if req.GetName() == "" {
		return nil, status.Error(codes.InvalidArgument, "volume name is required")
	}
	if req.GetVolumeCapabilities() == nil || len(req.GetVolumeCapabilities()) == 0 {
		return nil, status.Error(codes.InvalidArgument, "volume capabilities are required")
	}
	if err := validateCreateVolumeParameters(req.GetParameters()); err != nil {
		return nil, err
	}

	volumeID := req.GetName()
	volParams := make(map[string]string)
	for k, v := range req.GetParameters() {
		volParams[k] = v
	}
	volParams["volumeID"] = volumeID

	var reqBytes int64 = 10 * 1024 * 1024 * 1024 // default 10GiB
	if req.GetCapacityRange() != nil && req.GetCapacityRange().GetRequiredBytes() > 0 {
		reqBytes = req.GetCapacityRange().GetRequiredBytes()
	}

	consistencyMode, err := consistency.Parse(req.GetParameters()["consistency"])
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}

	metadataDurability, err := metadatadurability.Parse(req.GetParameters()["metadata-durability"])
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}

	blobDurability, err := parseBlobDurability(req.GetParameters()["blob-durability"])
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}

	walDurability, err := waldurability.Parse(req.GetParameters()[waldurability.ParameterName])
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}

	contentSource, err := c.prepareVolumeFromContentSource(ctx, volumeID, req.GetVolumeContentSource())
	if err != nil {
		return nil, err
	}

	// Initialize the volume in the server
	volume, release, err := c.server.borrowVolume(ctx, volumeID)
	if err != nil {
		if _, ok := status.FromError(err); ok {
			return nil, err
		}
		return nil, status.Errorf(codes.Internal, "failed to get volume: %v", err)
	}
	defer release()

	storedMode := volume.StoredMetadataDurability()
	if metadataDurability != pb.MetadataDurability_METADATA_DURABILITY_UNSPECIFIED {
		if storedMode != pb.MetadataDurability_METADATA_DURABILITY_UNSPECIFIED && storedMode != metadataDurability {
			return nil, status.Errorf(codes.AlreadyExists, "volume %q already exists with metadata durability %v, requested %v", volumeID, storedMode, metadataDurability)
		}
	}

	storedBlobDurability := volume.StoredBlobDurability()
	if blobDurability != pb.BlobDurability_BLOB_DURABILITY_UNSPECIFIED {
		if storedBlobDurability != pb.BlobDurability_BLOB_DURABILITY_UNSPECIFIED && storedBlobDurability != blobDurability {
			return nil, status.Errorf(codes.AlreadyExists, "volume %q already exists with blob durability %v, requested %v", volumeID, storedBlobDurability, blobDurability)
		}
	}

	storedWalDurability := volume.StoredWalDurability()
	if walDurability != pb.WalDurability_WAL_DURABILITY_UNSPECIFIED {
		if storedWalDurability != pb.WalDurability_WAL_DURABILITY_UNSPECIFIED && storedWalDurability != walDurability {
			return nil, status.Errorf(codes.AlreadyExists, "volume %q already exists with WAL durability %s, requested %s", volumeID, waldurability.String(storedWalDurability), waldurability.String(walDurability))
		}
	}

	if consistencyMode != pb.ConsistencyMode_CONSISTENCY_MODE_UNSPECIFIED {
		if err := volume.PersistConsistencyMode(ctx, consistencyMode); err != nil {
			return nil, status.Errorf(codes.Internal, "failed to persist consistency mode: %v", err)
		}
	}

	if metadataDurability != pb.MetadataDurability_METADATA_DURABILITY_UNSPECIFIED && storedMode == pb.MetadataDurability_METADATA_DURABILITY_UNSPECIFIED {
		if err := volume.PersistMetadataDurability(ctx, metadataDurability); err != nil {
			return nil, status.Errorf(codes.Internal, "failed to persist metadata durability: %v", err)
		}
	}

	if blobDurability != pb.BlobDurability_BLOB_DURABILITY_UNSPECIFIED && storedBlobDurability == pb.BlobDurability_BLOB_DURABILITY_UNSPECIFIED {
		if err := volume.PersistBlobDurability(ctx, blobDurability); err != nil {
			return nil, status.Errorf(codes.Internal, "failed to persist blob durability: %v", err)
		}
	}

	if walDurability != pb.WalDurability_WAL_DURABILITY_UNSPECIFIED && storedWalDurability == pb.WalDurability_WAL_DURABILITY_UNSPECIFIED {
		if err := volume.PersistWalDurability(ctx, walDurability); err != nil {
			return nil, status.Errorf(codes.Internal, "failed to persist WAL durability: %v", err)
		}
	}

	return &csi.CreateVolumeResponse{
		Volume: &csi.Volume{
			VolumeId:      volumeID,
			CapacityBytes: reqBytes,
			VolumeContext: volParams,
			ContentSource: contentSource,
		},
	}, nil
}

func (c *CSIController) DeleteVolume(ctx context.Context, request *csi.DeleteVolumeRequest) (*csi.DeleteVolumeResponse, error) {
	if request.GetVolumeId() == "" {
		return nil, status.Error(codes.InvalidArgument, "volume ID is required")
	}

	if _, err := c.server.DeleteVolume(ctx, &pb.DeleteVolumeRequest{VolumeId: request.GetVolumeId()}); err != nil {
		return nil, err
	}

	return &csi.DeleteVolumeResponse{}, nil
}

func (c *CSIController) ControllerGetCapabilities(ctx context.Context, req *csi.ControllerGetCapabilitiesRequest) (*csi.ControllerGetCapabilitiesResponse, error) {
	return &csi.ControllerGetCapabilitiesResponse{
		Capabilities: []*csi.ControllerServiceCapability{
			{
				Type: &csi.ControllerServiceCapability_Rpc{
					Rpc: &csi.ControllerServiceCapability_RPC{
						Type: csi.ControllerServiceCapability_RPC_CREATE_DELETE_VOLUME,
					},
				},
			},
			{
				Type: &csi.ControllerServiceCapability_Rpc{
					Rpc: &csi.ControllerServiceCapability_RPC{
						Type: csi.ControllerServiceCapability_RPC_PUBLISH_UNPUBLISH_VOLUME,
					},
				},
			},
			{
				Type: &csi.ControllerServiceCapability_Rpc{
					Rpc: &csi.ControllerServiceCapability_RPC{
						Type: csi.ControllerServiceCapability_RPC_SINGLE_NODE_MULTI_WRITER,
					},
				},
			},
			{
				Type: &csi.ControllerServiceCapability_Rpc{
					Rpc: &csi.ControllerServiceCapability_RPC{
						Type: csi.ControllerServiceCapability_RPC_CREATE_DELETE_SNAPSHOT,
					},
				},
			},
			{
				Type: &csi.ControllerServiceCapability_Rpc{
					Rpc: &csi.ControllerServiceCapability_RPC{
						Type: csi.ControllerServiceCapability_RPC_LIST_SNAPSHOTS,
					},
				},
			},
		},
	}, nil
}

// CreateSnapshot publishes a named objectfs snapshot and returns a CSI snapshot
// whose ID is "<volume id>/<snapshot name>". Snapshot name idempotency is scoped
// per source volume to avoid scanning idle volumes on every create: repeating a
// name on the same source volume returns the existing snapshot, whereas reusing
// the same name on a different source volume creates a distinct snapshot rather
// than returning AlreadyExists. Kubernetes csi-snapshotter generates globally
// unique snapshot-<uid> names per VolumeSnapshotContent.
func (c *CSIController) CreateSnapshot(ctx context.Context, request *csi.CreateSnapshotRequest) (*csi.CreateSnapshotResponse, error) {
	sourceVolumeID := request.GetSourceVolumeId()
	if !isValidVolumeID(sourceVolumeID) {
		return nil, status.Errorf(codes.InvalidArgument, "invalid source volume ID %q", sourceVolumeID)
	}
	snapshotName := request.GetName()
	if !isValidSnapshotName(snapshotName) {
		return nil, status.Errorf(codes.InvalidArgument, "invalid snapshot name %q", snapshotName)
	}

	ctx, span := scoped.StartSpan(ctx, spanCSICreateSnapshot,
		scoped.VolumeID(sourceVolumeID),
		attribute.String(attributeCSISnapshotName, snapshotName),
	)
	response, err := c.createSnapshot(ctx, sourceVolumeID, snapshotName)
	scoped.EndSpan(span, &err)
	if err == nil {
		scoped.Log(ctx).Info("created CSI snapshot",
			"volume", sourceVolumeID,
			"snapshot", snapshotName,
			"snapshotID", response.GetSnapshot().GetSnapshotId(),
		)
	}
	return response, err
}

func (c *CSIController) createSnapshot(ctx context.Context, sourceVolumeID, snapshotName string) (*csi.CreateSnapshotResponse, error) {
	volume, release, err := c.server.findVolume(ctx, sourceVolumeID)
	if err != nil {
		return nil, err
	}
	defer release()

	pointer, err := volume.LookupSnapshot(ctx, snapshotName)
	if errors.Is(err, ErrSnapshotNotFound) {
		if _, createErr := volume.CreateSnapshot(ctx, snapshotName); createErr != nil && !errors.Is(createErr, ErrSnapshotAlreadyExists) {
			return nil, csiSnapshotError(createErr, "failed to create snapshot")
		}
		pointer, err = volume.LookupSnapshot(ctx, snapshotName)
	}
	if err != nil {
		return nil, csiSnapshotError(err, "failed to load snapshot")
	}
	return &csi.CreateSnapshotResponse{Snapshot: csiSnapshotFromPointer(sourceVolumeID, pointer)}, nil
}

func (c *CSIController) DeleteSnapshot(ctx context.Context, request *csi.DeleteSnapshotRequest) (*csi.DeleteSnapshotResponse, error) {
	snapshotID := request.GetSnapshotId()
	if snapshotID == "" {
		return nil, status.Error(codes.InvalidArgument, "snapshot ID is required")
	}
	volumeID, snapshotName, ok := parseCSISnapshotID(snapshotID)
	attributes := []attribute.KeyValue{attribute.String(attributeCSISnapshotID, snapshotID)}
	if ok {
		attributes = append(attributes, scoped.VolumeID(volumeID), attribute.String(attributeCSISnapshotName, snapshotName))
	}
	ctx, span := scoped.StartSpan(ctx, spanCSIDeleteSnapshot, attributes...)
	response, err := c.deleteSnapshot(ctx, volumeID, snapshotName, ok)
	scoped.EndSpan(span, &err)
	if err == nil {
		scoped.Log(ctx).Info("deleted CSI snapshot",
			"snapshotID", snapshotID,
			"volume", volumeID,
			"snapshot", snapshotName,
		)
	}
	return response, err
}

func (c *CSIController) deleteSnapshot(ctx context.Context, volumeID, snapshotName string, validID bool) (*csi.DeleteSnapshotResponse, error) {
	if !validID {
		return &csi.DeleteSnapshotResponse{}, nil
	}
	if _, err := c.server.DeleteSnapshot(ctx, &pb.DeleteSnapshotRequest{
		VolumeId:     volumeID,
		SnapshotName: snapshotName,
	}); err != nil && status.Code(err) != codes.NotFound {
		return nil, err
	}
	return &csi.DeleteSnapshotResponse{}, nil
}

func (c *CSIController) ListSnapshots(ctx context.Context, request *csi.ListSnapshotsRequest) (*csi.ListSnapshotsResponse, error) {
	if request.GetMaxEntries() < 0 {
		return nil, status.Error(codes.InvalidArgument, "max_entries must not be negative")
	}
	startingToken := request.GetStartingToken()
	if startingToken != "" {
		if _, _, ok := parseCSISnapshotID(startingToken); !ok {
			return nil, status.Errorf(codes.Aborted, "invalid starting token %q", startingToken)
		}
	}

	var attributes []attribute.KeyValue
	if snapshotID := request.GetSnapshotId(); snapshotID != "" {
		attributes = append(attributes, attribute.String(attributeCSISnapshotID, snapshotID))
		if volumeID, snapshotName, ok := parseCSISnapshotID(snapshotID); ok {
			attributes = append(attributes, scoped.VolumeID(volumeID), attribute.String(attributeCSISnapshotName, snapshotName))
		}
	} else if sourceVolumeID := request.GetSourceVolumeId(); sourceVolumeID != "" {
		attributes = append(attributes, scoped.VolumeID(sourceVolumeID))
	}

	ctx, span := scoped.StartSpan(ctx, spanCSIListSnapshots, attributes...)
	response, err := c.listSnapshots(ctx, request, startingToken)
	scoped.EndSpan(span, &err)
	return response, err
}

func (c *CSIController) listSnapshots(ctx context.Context, request *csi.ListSnapshotsRequest, startingToken string) (*csi.ListSnapshotsResponse, error) {
	snapshots, err := c.collectCSISnapshots(ctx, request.GetSnapshotId(), request.GetSourceVolumeId())
	if err != nil {
		return nil, err
	}
	slices.SortFunc(snapshots, func(left, right *csi.Snapshot) int {
		return strings.Compare(left.GetSnapshotId(), right.GetSnapshotId())
	})
	if startingToken != "" {
		snapshots = slices.DeleteFunc(snapshots, func(snapshot *csi.Snapshot) bool {
			return snapshot.GetSnapshotId() <= startingToken
		})
	}

	nextToken := ""
	if maxEntries := int(request.GetMaxEntries()); maxEntries > 0 && len(snapshots) > maxEntries {
		snapshots = snapshots[:maxEntries]
		nextToken = snapshots[len(snapshots)-1].GetSnapshotId()
	}
	entries := make([]*csi.ListSnapshotsResponse_Entry, 0, len(snapshots))
	for _, snapshot := range snapshots {
		entries = append(entries, &csi.ListSnapshotsResponse_Entry{Snapshot: snapshot})
	}
	return &csi.ListSnapshotsResponse{Entries: entries, NextToken: nextToken}, nil
}

func (c *CSIController) prepareVolumeFromContentSource(ctx context.Context, volumeID string, contentSource *csi.VolumeContentSource) (*csi.VolumeContentSource, error) {
	if contentSource == nil {
		return nil, nil
	}
	snapshotSource := contentSource.GetSnapshot()
	if snapshotSource == nil {
		return nil, status.Error(codes.InvalidArgument, "unsupported volume content source: only snapshot source is supported")
	}
	snapshotID := snapshotSource.GetSnapshotId()
	if snapshotID == "" {
		return nil, status.Error(codes.InvalidArgument, "snapshot ID is required in volume content source")
	}
	sourceVolumeID, snapshotName, ok := parseCSISnapshotID(snapshotID)
	if !ok {
		return nil, status.Errorf(codes.NotFound, "snapshot %q not found", snapshotID)
	}

	// Verify the source volume exists so CreateVolumeFromSnapshot does not auto-create it.
	_, releaseSource, err := c.server.findVolume(ctx, sourceVolumeID)
	if err != nil {
		return nil, err
	}
	releaseSource()

	responseSource := &csi.VolumeContentSource{
		Type: &csi.VolumeContentSource_Snapshot{
			Snapshot: &csi.VolumeContentSource_SnapshotSource{SnapshotId: snapshotID},
		},
	}
	err = c.server.CreateVolumeFromSnapshot(ctx, volumeID, sourceVolumeID, snapshotName)
	if err == nil {
		return responseSource, nil
	}
	if status.Code(err) == codes.AlreadyExists {
		matches, checkErr := c.volumeMatchesSnapshotSource(ctx, volumeID, snapshotID)
		if checkErr != nil {
			return nil, checkErr
		}
		if matches {
			return responseSource, nil
		}
		return nil, status.Errorf(codes.AlreadyExists, "volume %q already exists with different content source", volumeID)
	}
	return nil, csiSnapshotError(err, "failed to create volume from snapshot")
}

func (c *CSIController) volumeMatchesSnapshotSource(ctx context.Context, volumeID, snapshotID string) (bool, error) {
	volume, release, err := c.server.borrowVolume(ctx, volumeID)
	if err != nil {
		return false, csiSnapshotError(err, "failed to inspect existing volume")
	}
	defer release()

	pointers, err := volume.ListSnapshots(ctx)
	if err != nil {
		return false, csiSnapshotError(err, "failed to list snapshots for volume")
	}
	for _, pointer := range pointers {
		if pointer.GetClonedFrom() == snapshotID {
			return true, nil
		}
	}
	return false, nil
}

func (c *CSIController) collectCSISnapshots(ctx context.Context, snapshotID, sourceVolumeID string) ([]*csi.Snapshot, error) {
	if snapshotID != "" {
		volumeID, snapshotName, ok := parseCSISnapshotID(snapshotID)
		if !ok || (sourceVolumeID != "" && sourceVolumeID != volumeID) {
			return nil, nil
		}
		volume, release, err := c.server.findVolume(ctx, volumeID)
		if err != nil {
			if status.Code(err) == codes.NotFound {
				return nil, nil
			}
			return nil, err
		}
		defer release()

		pointer, err := volume.LookupSnapshot(ctx, snapshotName)
		if errors.Is(err, ErrSnapshotNotFound) {
			return nil, nil
		}
		if err != nil {
			return nil, csiSnapshotError(err, "failed to look up snapshot")
		}
		return []*csi.Snapshot{csiSnapshotFromPointer(volumeID, pointer)}, nil
	}

	if sourceVolumeID != "" {
		if !isValidVolumeID(sourceVolumeID) {
			return nil, nil
		}
		return c.listVolumeCSISnapshots(ctx, sourceVolumeID)
	}

	volumesResponse, err := c.server.ListVolumes(ctx, &pb.ListVolumesRequest{})
	if err != nil {
		return nil, err
	}
	var snapshots []*csi.Snapshot
	for _, volumeInfo := range volumesResponse.GetVolumes() {
		volumeSnapshots, err := c.listVolumeCSISnapshots(ctx, volumeInfo.GetVolumeId())
		if err != nil {
			return nil, err
		}
		snapshots = append(snapshots, volumeSnapshots...)
	}
	return snapshots, nil
}

func (c *CSIController) listVolumeCSISnapshots(ctx context.Context, volumeID string) ([]*csi.Snapshot, error) {
	volume, release, err := c.server.findVolume(ctx, volumeID)
	if err != nil {
		if status.Code(err) == codes.NotFound {
			return nil, nil
		}
		return nil, err
	}
	defer release()

	pointers, err := volume.ListSnapshots(ctx)
	if err != nil {
		return nil, csiSnapshotError(err, "failed to list snapshots for volume")
	}
	snapshots := make([]*csi.Snapshot, 0, len(pointers))
	for _, pointer := range pointers {
		snapshots = append(snapshots, csiSnapshotFromPointer(volumeID, pointer))
	}
	return snapshots, nil
}

func csiSnapshotError(err error, contextMessage string) error {
	if _, ok := status.FromError(err); ok {
		return err
	}
	if errors.Is(err, ErrInvalidSnapshotName) {
		return status.Errorf(codes.InvalidArgument, "%v", err)
	}
	if errors.Is(err, ErrSnapshotUnsupported) || errors.Is(err, ErrSnapshotObjectMissing) {
		return status.Errorf(codes.FailedPrecondition, "%v", err)
	}
	return status.Errorf(codes.Internal, "%s: %v", contextMessage, err)
}

func parseCSISnapshotID(snapshotID string) (string, string, bool) {
	volumeID, snapshotName, found := strings.Cut(snapshotID, "/")
	if !found || !isValidVolumeID(volumeID) || !isValidSnapshotName(snapshotName) {
		return "", "", false
	}
	return volumeID, snapshotName, true
}

func csiSnapshotFromPointer(sourceVolumeID string, pointer *sdsv1.SnapshotPointer) *csi.Snapshot {
	snapshotName := pointer.GetName()
	if snapshotName == "" {
		snapshotName = path.Base(pointer.GetLocation())
	}
	creationTime := pointer.GetCreatedAt()
	if creationTime == nil {
		if parsed := parseSnapshotTime(snapshotName); !parsed.IsZero() {
			creationTime = timestamppb.New(parsed)
		}
	}
	return &csi.Snapshot{
		SnapshotId:     sourceVolumeID + "/" + snapshotName,
		SourceVolumeId: sourceVolumeID,
		CreationTime:   creationTime,
		ReadyToUse:     true,
	}
}

func (c *CSIController) ControllerPublishVolume(ctx context.Context, request *csi.ControllerPublishVolumeRequest) (response *csi.ControllerPublishVolumeResponse, err error) {
	volumeID := request.GetVolumeId()
	if volumeID == "" {
		return nil, status.Error(codes.InvalidArgument, "volume ID is required")
	}
	nodeID := request.GetNodeId()
	if nodeID == "" {
		return nil, status.Error(codes.InvalidArgument, "node ID is required")
	}
	capability := request.GetVolumeCapability()
	if capability == nil || capability.GetAccessMode() == nil {
		return nil, status.Error(codes.InvalidArgument, "volume capability is required")
	}
	volumeMode, err := volumemode.Parse(request.GetVolumeContext()["mode"])
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}

	accessMode := capability.GetAccessMode().GetMode()
	ctx, span := scoped.StartSpan(ctx, spanCSIControllerPublish,
		scoped.VolumeID(volumeID),
		attribute.String(attributeCSINodeID, nodeID),
		attribute.String(attributeCSIAccessMode, accessMode.String()),
	)
	defer scoped.EndSpan(span, &err)

	metaController, err := c.server.getMetaController(ctx)
	if err != nil {
		return nil, err
	}

	controllerEndpoint, err := resolveControllerEndpoint(ctx, metaController, volumeID)
	if err != nil {
		return nil, err
	}
	if controllerEndpoint != "" {
		span.SetAttributes(attribute.String(attributeCSIControllerEndpoint, controllerEndpoint))
	}

	if isSingleNodeExclusiveAttach(volumeMode, accessMode) {
		if err := metaController.AttachVolume(ctx, volumeID, nodeID); err != nil {
			return nil, err
		}
	}

	publishContext := map[string]string{}
	if controllerEndpoint != "" {
		publishContext[publishContextControllerEndpoint] = controllerEndpoint
	}

	scoped.Log(ctx).Info("controller published CSI volume",
		"volume", volumeID,
		"node", nodeID,
		"accessMode", accessMode.String(),
		"controllerEndpoint", controllerEndpoint,
	)
	return &csi.ControllerPublishVolumeResponse{
		PublishContext: publishContext,
	}, nil
}

func (c *CSIController) ControllerUnpublishVolume(ctx context.Context, request *csi.ControllerUnpublishVolumeRequest) (response *csi.ControllerUnpublishVolumeResponse, err error) {
	volumeID := request.GetVolumeId()
	if volumeID == "" {
		return nil, status.Error(codes.InvalidArgument, "volume ID is required")
	}
	nodeID := request.GetNodeId()

	ctx, span := scoped.StartSpan(ctx, spanCSIControllerUnpublish,
		scoped.VolumeID(volumeID),
		attribute.String(attributeCSINodeID, nodeID),
	)
	defer scoped.EndSpan(span, &err)

	metaController, err := c.server.getMetaController(ctx)
	if err != nil {
		return nil, err
	}

	if err := metaController.DetachVolume(ctx, volumeID, nodeID); err != nil {
		return nil, err
	}

	scoped.Log(ctx).Info("controller unpublished CSI volume",
		"volume", volumeID,
		"node", nodeID,
	)
	return &csi.ControllerUnpublishVolumeResponse{}, nil
}

func resolveControllerEndpoint(ctx context.Context, metaController *meta.Controller, volumeID string) (string, error) {
	resolved, err := metaController.ResolveVolume(ctx, &pb.ResolveVolumeRequest{VolumeId: volumeID})
	if err != nil {
		if status.Code(err) == codes.ResourceExhausted && !metaController.HasRegisteredControllers() {
			return "", nil
		}
		return "", err
	}
	return resolved.GetAssignment().GetControllerEndpoint(), nil
}

func isSingleNodeExclusiveAttach(volumeMode pb.VolumeMode, accessMode csi.VolumeCapability_AccessMode_Mode) bool {
	if volumeMode == pb.VolumeMode_EXCLUSIVE_LOCAL {
		return true
	}
	switch accessMode {
	case csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER,
		csi.VolumeCapability_AccessMode_SINGLE_NODE_SINGLE_WRITER,
		csi.VolumeCapability_AccessMode_SINGLE_NODE_MULTI_WRITER:
		return true
	default:
		return false
	}
}

func (c *CSIController) ValidateVolumeCapabilities(ctx context.Context, req *csi.ValidateVolumeCapabilitiesRequest) (*csi.ValidateVolumeCapabilitiesResponse, error) {
	if req.GetVolumeId() == "" {
		return nil, status.Error(codes.InvalidArgument, "volume ID is required")
	}
	if req.GetVolumeCapabilities() == nil || len(req.GetVolumeCapabilities()) == 0 {
		return nil, status.Error(codes.InvalidArgument, "volume capabilities are required")
	}

	return &csi.ValidateVolumeCapabilitiesResponse{
		Confirmed: &csi.ValidateVolumeCapabilitiesResponse_Confirmed{
			VolumeCapabilities: req.GetVolumeCapabilities(),
		},
	}, nil
}
