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

	"github.com/container-storage-interface/spec/lib/go/csi"
	pb "github.com/gke-labs/in-cluster-storage/pkg/api/objectfs/v1alpha1"
	"github.com/gke-labs/in-cluster-storage/pkg/objectfs/consistency"
	"github.com/gke-labs/in-cluster-storage/pkg/objectfs/meta"
	"github.com/gke-labs/in-cluster-storage/pkg/objectfs/metadatadurability"
	"github.com/gke-labs/in-cluster-storage/pkg/objectfs/volumemode"
	"github.com/gke-labs/in-cluster-storage/pkg/protoenum"
	"github.com/gke-labs/in-cluster-storage/pkg/scoped"
	"go.opentelemetry.io/otel/attribute"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	spanCSIControllerPublish   = "objectfs.csi.controller_publish_volume"
	spanCSIControllerUnpublish = "objectfs.csi.controller_unpublish_volume"

	attributeCSINodeID             = "objectfs.csi.node_id"
	attributeCSIAccessMode         = "objectfs.csi.access_mode"
	attributeCSIControllerEndpoint = "objectfs.csi.controller_endpoint"

	publishContextControllerEndpoint = "controller_endpoint"
)

func parseBlobDurability(value string) (pb.BlobDurability, error) {
	number, err := protoenum.Parse(pb.BlobDurability(0).Descriptor(), value)
	return pb.BlobDurability(number), err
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

	return &csi.CreateVolumeResponse{
		Volume: &csi.Volume{
			VolumeId:      volumeID,
			CapacityBytes: reqBytes,
			VolumeContext: volParams,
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
		},
	}, nil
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
