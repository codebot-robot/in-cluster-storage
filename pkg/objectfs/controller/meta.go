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
	"fmt"
	"path/filepath"
	"time"

	pb "github.com/gke-labs/in-cluster-storage/pkg/api/objectfs/v1alpha1"
	"github.com/gke-labs/in-cluster-storage/pkg/crypto/aead"
	"github.com/gke-labs/in-cluster-storage/pkg/grpcutil"
	"github.com/gke-labs/in-cluster-storage/pkg/objectfs/meta"
	"github.com/gke-labs/in-cluster-storage/pkg/objectstore"
	"github.com/gke-labs/in-cluster-storage/pkg/scoped"
	walclient "github.com/gke-labs/in-cluster-storage/pkg/wal/client"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const exclusiveLeaseName = meta.ExclusiveLeaseName

func (s *Server) dropLostLeadershipMetaLocked(ctx context.Context) error {
	log := scoped.Log(ctx)
	if s.metaController != nil {
		s.metaController.Close()
	}
	if err := s.metaStream.Close(); err != nil {
		log.Error(err, "failed to close superseded meta WAL stream")
	}
	if s.wal.dir != "" {
		movedPath, err := walclient.MoveSegmentsAside(filepath.Join(s.wal.dir, "meta"), meta.MetaStreamID)
		if err != nil {
			return status.Errorf(codes.Internal, "move superseded meta WAL segments aside: %v", err)
		}
		log.Info("moved superseded meta WAL segments aside", "path", movedPath)
	}
	s.metaController = nil
	s.metaStream = nil
	return nil
}

func (s *Server) openMetaStream(ctx context.Context, streamKey *[aead.KeySize]byte) (walclient.Stream, error) {
	if err := ctx.Err(); err != nil {
		return nil, status.FromContextError(err).Err()
	}
	if s.wal.dirErr != nil {
		return nil, status.Errorf(codes.FailedPrecondition, "failed to initialize WAL directory: %v", s.wal.dirErr)
	}
	if s.wal.dir == "" {
		return nil, status.Error(codes.FailedPrecondition, "WAL directory is required for meta stream")
	}
	if s.wal.err != nil {
		return nil, status.Errorf(codes.Unavailable, "failed to connect to WAL buffer: %v", s.wal.err)
	}

	metaDirectory := filepath.Join(s.wal.dir, "meta")
	options := s.walClientOptions()
	if streamKey != nil {
		options = append(options, walEncryptionOption(*streamKey))
	}
	stream, err := walclient.Open(ctx, metaDirectory, meta.MetaStreamID, s.wal.target, options...)
	if err != nil {
		if ctx.Err() != nil {
			return nil, status.FromContextError(ctx.Err()).Err()
		}
		if _, ok := status.FromError(err); ok {
			return nil, err
		}
		return nil, status.Errorf(codes.Unavailable, "open meta WAL stream: %v", err)
	}
	return stream, nil
}

func (s *Server) getMetaController(ctx context.Context) (*meta.Controller, error) {
	s.metaMu.Lock()
	defer s.metaMu.Unlock()

	if s.metaClosed {
		return nil, status.Error(codes.Unavailable, "server is closed")
	}
	if s.metaController != nil {
		if !s.metaController.LostLeadership() {
			return s.metaController, nil
		}
		if err := s.dropLostLeadershipMetaLocked(ctx); err != nil {
			return nil, err
		}
	}

	metaKey, encrypted, err := meta.LoadOrCreateMetaKey(ctx, s.backend, s.keyProvider)
	if err != nil {
		if ctx.Err() != nil {
			return nil, status.FromContextError(ctx.Err()).Err()
		}
		if errors.Is(err, objectstore.ErrUnavailable) {
			return nil, fmt.Errorf("%w: %w", grpcutil.ResendStatus("object store unavailable", time.Second), err)
		}
		return nil, status.Errorf(codes.FailedPrecondition, "load meta encryption key: %v", err)
	}
	var metaKeyPointer *[aead.KeySize]byte
	var metaStreamKeyPointer *[aead.KeySize]byte
	if encrypted {
		defer clear(metaKey[:])
		metaStreamKey, deriveErr := deriveStreamKey(metaKey, meta.MetaStreamID)
		if deriveErr != nil {
			return nil, status.Errorf(codes.Internal, "derive meta stream key: %v", deriveErr)
		}
		defer clear(metaStreamKey[:])
		metaKeyPointer = &metaKey
		metaStreamKeyPointer = &metaStreamKey
	}

	stream, err := s.openMetaStream(ctx, metaStreamKeyPointer)
	if err != nil {
		return nil, err
	}

	metaController, err := meta.New(ctx, meta.Config{
		Stream:                stream,
		Backend:               s.backend,
		LeaseTTL:              s.exclusiveLeaseTTL,
		Clock:                 s.clock,
		DisableWALHistoryTrim: !s.wal.trimHistory,
		KeyProvider:           s.keyProvider,
		MetaKey:               metaKeyPointer,
	})
	if err != nil {
		if closeErr := stream.Close(); closeErr != nil {
			scoped.Log(ctx).Error(closeErr, "failed to close meta WAL stream after initialization error")
		}
		if ctx.Err() != nil {
			return nil, status.FromContextError(ctx.Err()).Err()
		}
		if errors.Is(err, objectstore.ErrUnavailable) {
			return nil, fmt.Errorf("%w: %w", grpcutil.ResendStatus("object store unavailable", time.Second), err)
		}
		return nil, status.Errorf(codes.Unavailable, "initialize meta controller: %v", err)
	}

	s.metaStream = stream
	s.metaController = metaController
	return metaController, nil
}

func (s *Server) snapshotMetaController(ctx context.Context) error {
	s.metaMu.Lock()
	metaController := s.metaController
	closed := s.metaClosed
	s.metaMu.Unlock()

	if closed || metaController == nil {
		return nil
	}
	_, _, err := metaController.Snapshot(ctx)
	return err
}

func (s *Server) closeMetaController() error {
	s.metaMu.Lock()
	defer s.metaMu.Unlock()

	s.metaClosed = true
	if s.metaController != nil {
		s.metaController.Close()
	}
	if s.metaStream == nil {
		s.metaController = nil
		return nil
	}
	lostLeadership := s.metaController != nil && s.metaController.LostLeadership()
	var errs []error
	if err := s.metaStream.Close(); err != nil {
		errs = append(errs, err)
	}
	if lostLeadership && s.wal.dir != "" {
		if _, err := walclient.MoveSegmentsAside(filepath.Join(s.wal.dir, "meta"), meta.MetaStreamID); err != nil {
			errs = append(errs, fmt.Errorf("move superseded meta WAL segments aside: %w", err))
		}
	}
	s.metaStream = nil
	s.metaController = nil
	return errors.Join(errs...)
}

// MetaServer returns a pb.ObjectFSMetaServer that lazily initializes and forwards
// RPCs to the server's in-process meta.Controller.
func (s *Server) MetaServer() pb.ObjectFSMetaServer {
	return &metaServerAdapter{server: s}
}

type metaServerAdapter struct {
	pb.UnimplementedObjectFSMetaServer
	server *Server
}

func forwardMeta[Request any, Response any](ctx context.Context, server *Server, request Request, call func(*meta.Controller, context.Context, Request) (Response, error)) (Response, error) {
	metaController, err := server.getMetaController(ctx)
	if err != nil {
		var zero Response
		return zero, err
	}
	return call(metaController, ctx, request)
}

func (a *metaServerAdapter) CreateVolume(ctx context.Context, request *pb.CreateVolumeRequest) (*pb.CreateVolumeResponse, error) {
	return forwardMeta(ctx, a.server, request, (*meta.Controller).CreateVolume)
}

func (a *metaServerAdapter) GetVolume(ctx context.Context, request *pb.GetVolumeRequest) (*pb.GetVolumeResponse, error) {
	return forwardMeta(ctx, a.server, request, (*meta.Controller).GetVolume)
}

func (a *metaServerAdapter) ListVolumes(ctx context.Context, request *pb.MetaListVolumesRequest) (*pb.MetaListVolumesResponse, error) {
	return forwardMeta(ctx, a.server, request, (*meta.Controller).ListVolumes)
}

func (a *metaServerAdapter) DeleteVolume(ctx context.Context, request *pb.MetaDeleteVolumeRequest) (*pb.MetaDeleteVolumeResponse, error) {
	return forwardMeta(ctx, a.server, request, (*meta.Controller).DeleteVolume)
}

func (a *metaServerAdapter) RegisterVolumeController(ctx context.Context, request *pb.RegisterVolumeControllerRequest) (*pb.RegisterVolumeControllerResponse, error) {
	return forwardMeta(ctx, a.server, request, (*meta.Controller).RegisterVolumeController)
}

func (a *metaServerAdapter) ResolveVolume(ctx context.Context, request *pb.ResolveVolumeRequest) (*pb.ResolveVolumeResponse, error) {
	return forwardMeta(ctx, a.server, request, (*meta.Controller).ResolveVolume)
}

func (a *metaServerAdapter) AcquireLease(ctx context.Context, request *pb.AcquireLeaseRequest) (*pb.AcquireLeaseResponse, error) {
	return forwardMeta(ctx, a.server, request, (*meta.Controller).AcquireLease)
}

func (a *metaServerAdapter) RenewLease(ctx context.Context, request *pb.RenewLeaseRequest) (*pb.RenewLeaseResponse, error) {
	return forwardMeta(ctx, a.server, request, (*meta.Controller).RenewLease)
}

func (a *metaServerAdapter) ReleaseLease(ctx context.Context, request *pb.ReleaseLeaseRequest) (*pb.ReleaseLeaseResponse, error) {
	return forwardMeta(ctx, a.server, request, (*meta.Controller).ReleaseLease)
}

func (a *metaServerAdapter) GetLease(ctx context.Context, request *pb.GetLeaseRequest) (*pb.GetLeaseResponse, error) {
	return forwardMeta(ctx, a.server, request, (*meta.Controller).GetLease)
}

func exclusiveHoldFromLease(lease *pb.VolumeLease) *pb.ExclusiveHold {
	if lease == nil {
		return nil
	}
	return &pb.ExclusiveHold{
		VolumeId:    lease.GetVolumeId(),
		NodeId:      lease.GetHolderNodeId(),
		MountId:     lease.GetHolderMountId(),
		AcquiredAt:  lease.GetAcquiredAt(),
		LeaseExpiry: lease.GetLeaseExpiry(),
		LeaseId:     lease.GetLeaseId(),
	}
}

// AcquireExclusive records an exclusive-local hold on the volume for a specific node and mount.
// If another holder exists and its lease is live, it returns codes.Aborted with the holder's node id,
// allowing the node daemon to surface this as a retryable CSI error so kubelet retries with backoff.
func (s *Server) AcquireExclusive(ctx context.Context, request *pb.AcquireExclusiveRequest) (*pb.AcquireExclusiveResponse, error) {
	if request.GetVolumeId() == "" {
		return nil, status.Error(codes.InvalidArgument, "volume_id is required")
	}
	if !isValidVolumeID(request.GetVolumeId()) {
		return nil, status.Errorf(codes.InvalidArgument, "invalid volume ID %q (must match [A-Za-z0-9._-] and not be '.' or '..')", request.GetVolumeId())
	}
	if request.GetNodeId() == "" {
		return nil, status.Error(codes.InvalidArgument, "node_id is required")
	}
	if request.GetMountId() == "" {
		return nil, status.Error(codes.InvalidArgument, "mount_id is required")
	}

	metaController, err := s.getMetaController(ctx)
	if err != nil {
		return nil, err
	}
	response, err := metaController.AcquireLease(ctx, &pb.AcquireLeaseRequest{
		VolumeId:      request.GetVolumeId(),
		Name:          exclusiveLeaseName,
		HolderNodeId:  request.GetNodeId(),
		HolderMountId: request.GetMountId(),
	})
	if err != nil {
		return nil, err
	}
	return &pb.AcquireExclusiveResponse{Hold: exclusiveHoldFromLease(response.GetLease())}, nil
}

// RenewExclusive renews the exclusive-local hold for the holding node and mount.
func (s *Server) RenewExclusive(ctx context.Context, request *pb.RenewExclusiveRequest) (*pb.RenewExclusiveResponse, error) {
	if request.GetVolumeId() == "" {
		return nil, status.Error(codes.InvalidArgument, "volume_id is required")
	}
	if !isValidVolumeID(request.GetVolumeId()) {
		return nil, status.Errorf(codes.InvalidArgument, "invalid volume ID %q", request.GetVolumeId())
	}
	if request.GetNodeId() == "" {
		return nil, status.Error(codes.InvalidArgument, "node_id is required")
	}
	if request.GetMountId() == "" {
		return nil, status.Error(codes.InvalidArgument, "mount_id is required")
	}

	metaController, err := s.getMetaController(ctx)
	if err != nil {
		return nil, err
	}
	response, err := metaController.RenewLease(ctx, &pb.RenewLeaseRequest{
		VolumeId:      request.GetVolumeId(),
		Name:          exclusiveLeaseName,
		HolderNodeId:  request.GetNodeId(),
		HolderMountId: request.GetMountId(),
		LeaseId:       request.GetLeaseId(),
	})
	if err != nil {
		return nil, err
	}
	return &pb.RenewExclusiveResponse{Hold: exclusiveHoldFromLease(response.GetLease())}, nil
}

// ReleaseExclusive releases an active exclusive-local hold after the final unmount checkpoint has committed.
func (s *Server) ReleaseExclusive(ctx context.Context, request *pb.ReleaseExclusiveRequest) (*pb.ReleaseExclusiveResponse, error) {
	if request.GetVolumeId() == "" {
		return nil, status.Error(codes.InvalidArgument, "volume_id is required")
	}
	if !isValidVolumeID(request.GetVolumeId()) {
		return nil, status.Errorf(codes.InvalidArgument, "invalid volume ID %q", request.GetVolumeId())
	}
	if request.GetNodeId() == "" {
		return nil, status.Error(codes.InvalidArgument, "node_id is required")
	}
	if request.GetMountId() == "" {
		return nil, status.Error(codes.InvalidArgument, "mount_id is required")
	}

	metaController, err := s.getMetaController(ctx)
	if err != nil {
		return nil, err
	}
	if _, err := metaController.ReleaseLease(ctx, &pb.ReleaseLeaseRequest{
		VolumeId:      request.GetVolumeId(),
		Name:          exclusiveLeaseName,
		HolderNodeId:  request.GetNodeId(),
		HolderMountId: request.GetMountId(),
		LeaseId:       request.GetLeaseId(),
	}); err != nil {
		return nil, err
	}
	return &pb.ReleaseExclusiveResponse{}, nil
}

// GetExclusiveHold returns the current exclusive-local hold for a volume, or empty if no active hold exists.
func (s *Server) GetExclusiveHold(ctx context.Context, request *pb.GetExclusiveHoldRequest) (*pb.GetExclusiveHoldResponse, error) {
	if request.GetVolumeId() == "" {
		return nil, status.Error(codes.InvalidArgument, "volume_id is required")
	}

	metaController, err := s.getMetaController(ctx)
	if err != nil {
		return nil, err
	}
	response, err := metaController.GetLease(ctx, &pb.GetLeaseRequest{
		VolumeId: request.GetVolumeId(),
		Name:     exclusiveLeaseName,
	})
	if err != nil {
		return nil, err
	}
	return &pb.GetExclusiveHoldResponse{Hold: exclusiveHoldFromLease(response.GetLease())}, nil
}
