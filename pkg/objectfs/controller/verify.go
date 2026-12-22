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
	"encoding/hex"
	"errors"
	"maps"
	"slices"
	"strings"

	pb "github.com/gke-labs/in-cluster-storage/pkg/api/objectfs/v1alpha1"
	"github.com/gke-labs/in-cluster-storage/pkg/crypto/aead"
	"github.com/gke-labs/in-cluster-storage/pkg/objectfs/blob"
	"github.com/gke-labs/in-cluster-storage/pkg/objectstore"
	"github.com/gke-labs/in-cluster-storage/pkg/scoped"
	"github.com/gke-labs/in-cluster-storage/pkg/sds/record"
	"go.opentelemetry.io/otel/attribute"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	spanVerifyVolume = "controller.VerifyVolume"

	attributeVerifyIncludeSnapshots = "objectfs.verify.include_snapshots"
	attributeVerifyHealthy          = "objectfs.verify.healthy"
	attributeVerifyChunksChecked    = "objectfs.verify.chunks_checked"
	attributeVerifyIssues           = "objectfs.verify.issues"
)

type verifySnapshotTarget struct{ label, location, format string }

type verifyChunkReference struct {
	snapshot string
	inode    uint64
	offset   int64
}

type volumeVerifier struct {
	defaultChunkSize int64
	filesChecked     int64
	chunksChecked    int64
	snapshotsChecked int64
	digests          map[[32]byte]struct{}
	references       map[[32]byte][]verifyChunkReference
	issues           []*pb.VerifyVolumeIssue
}

// VerifyVolume performs a read-only integrity check of a volume's live metadata
// (and optionally retained or named snapshots) against remote object storage.
func (s *Server) VerifyVolume(ctx context.Context, request *pb.VerifyVolumeRequest) (*pb.VerifyVolumeResponse, error) {
	volumeID := request.GetVolumeId()
	if !isValidVolumeID(volumeID) {
		return nil, status.Errorf(codes.InvalidArgument, "invalid volume ID %q (must match [A-Za-z0-9._-] and not be '.' or '..')", volumeID)
	}
	if slices.Contains(request.GetSnapshotNames(), "") {
		return nil, status.Error(codes.InvalidArgument, "snapshot_names must not contain an empty name")
	}

	ctx, span := scoped.StartSpan(ctx, spanVerifyVolume,
		scoped.VolumeID(volumeID),
		attribute.Bool(attributeVerifyIncludeSnapshots, request.GetIncludeSnapshots()),
	)
	response, err := s.verifyVolume(ctx, volumeID, request.GetIncludeSnapshots(), request.GetSnapshotNames())
	if response != nil {
		span.SetAttributes(
			attribute.Bool(attributeVerifyHealthy, response.GetHealthy()),
			attribute.Int64(attributeVerifyChunksChecked, response.GetChunksChecked()),
			attribute.Int64(attributeVerifyIssues, int64(len(response.GetIssues()))),
		)
	}
	scoped.EndSpan(span, &err)
	return response, err
}

func (s *Server) verifyVolume(ctx context.Context, volumeID string, includeSnapshots bool, snapshotNames []string) (*pb.VerifyVolumeResponse, error) {
	metaController, err := s.getMetaController(ctx)
	if err != nil {
		return nil, err
	}
	if _, err := metaController.GetVolume(ctx, &pb.GetVolumeRequest{VolumeId: volumeID}); err != nil {
		return nil, err
	}
	volume, release, err := s.borrowVolume(ctx, volumeID)
	if err != nil {
		return nil, volInitError(err)
	}
	defer release()

	verifier := &volumeVerifier{
		defaultChunkSize: max(int64(volume.chunkSize), 64*1024),
		digests:          make(map[[32]byte]struct{}),
		references:       make(map[[32]byte][]verifyChunkReference),
	}

	targets, err := s.collectVerifyTargets(ctx, volume, volumeID, includeSnapshots, snapshotNames, verifier)
	if err != nil {
		return nil, verifyVolumeError(volumeID, err)
	}
	verifyCtx := ctx
	if len(targets) > 0 {
		snapshotDEKs, err := s.scanVerifySnapshots(ctx, volume, targets, verifier)
		if err != nil {
			clearDEKMap(snapshotDEKs)
			return nil, verifyVolumeError(volumeID, err)
		}
		if len(snapshotDEKs) > 0 {
			var clearDEKs func()
			verifyCtx, clearDEKs = withPinnedReadDEKs(ctx, volumeID, snapshotDEKs)
			defer clearDEKs()
		}
	}
	result, err := s.blobStore.VerifyBlobs(verifyCtx, volumeID, verifier.digests)
	if err != nil {
		return nil, verifyVolumeError(volumeID, err)
	}
	if err := transientVerifyError(result); err != nil {
		return nil, verifyVolumeError(volumeID, err)
	}
	verifier.appendBlobResult(result)

	healthy := len(verifier.issues) == 0
	scoped.Log(ctx).Info("completed volume verification",
		"volume", volumeID, "healthy", healthy, "filesChecked", verifier.filesChecked,
		"chunksChecked", verifier.chunksChecked, "snapshotsChecked", verifier.snapshotsChecked,
		"blobsVerified", result.BlobsVerified, "bytesVerified", result.BytesVerified, "issues", len(verifier.issues),
	)
	return &pb.VerifyVolumeResponse{
		Healthy: healthy, FilesChecked: verifier.filesChecked, ChunksChecked: verifier.chunksChecked,
		SnapshotsChecked: verifier.snapshotsChecked, PacksChecked: result.PacksChecked,
		BlobsVerified: result.BlobsVerified, BytesVerified: result.BytesVerified, Issues: verifier.issues,
	}, nil
}

func (s *Server) collectVerifyTargets(ctx context.Context, volume *Volume, volumeID string, includeSnapshots bool, snapshotNames []string, verifier *volumeVerifier) ([]verifySnapshotTarget, error) {
	volume.snapshotMu.Lock()
	defer volume.snapshotMu.Unlock()

	if err := volume.withLiveMetadataScanner(ctx, func(scanner blobRowScanner, registry *record.Registry) error {
		return verifier.scanMetadata(ctx, scanner, registry, "")
	}); err != nil {
		return nil, err
	}

	byLocation := make(map[string]verifySnapshotTarget)
	if includeSnapshots {
		retained, err := s.listRetainedSnapshots(ctx, volumeID, volume.StreamID())
		if err != nil {
			return nil, err
		}
		for location, format := range retained {
			byLocation[location] = verifySnapshotTarget{label: location, location: location, format: format}
		}
	}
	for _, name := range snapshotNames {
		pointer, err := volume.lookupSnapshotPointer(ctx, name)
		if errors.Is(err, ErrSnapshotNotFound) {
			return nil, status.Errorf(codes.NotFound, "snapshot %q not found in volume %s", name, volumeID)
		}
		if err != nil {
			return nil, err
		}
		location, format := pointer.GetLocation(), pointer.GetFormat()
		if format == "" {
			format = snapshotFormatFromKey(location)
		}
		byLocation[location] = verifySnapshotTarget{label: name, location: location, format: format}
	}

	targets := slices.Collect(maps.Values(byLocation))
	slices.SortFunc(targets, func(left, right verifySnapshotTarget) int {
		return strings.Compare(left.location, right.location)
	})
	return targets, nil
}

func (s *Server) scanVerifySnapshots(ctx context.Context, volume *Volume, targets []verifySnapshotTarget, verifier *volumeVerifier) (map[string][aead.KeySize]byte, error) {
	var volumeKey [aead.KeySize]byte
	var snapshotDEKs map[string][aead.KeySize]byte
	if volume.keyRing != nil {
		var err error
		volumeKey, err = volume.keyRing.copyVolumeKey()
		if err != nil {
			return nil, err
		}
		defer clear(volumeKey[:])
		snapshotDEKs = make(map[string][aead.KeySize]byte)
	}

	snapshotBackend := volume.snapshotBackend()
	streamID := volume.StreamID().String()
	for _, target := range targets {
		verifier.snapshotsChecked++
		err := s.withRestoredSnapshot(ctx, streamID, snapshotBackend, target.location, target.format, func(scanner blobRowScanner, registry *record.Registry) error {
			if snapshotDEKs != nil {
				if err := collectSnapshotDEKs(ctx, scanner, registry, volumeKey, snapshotDEKs); err != nil {
					return err
				}
			}
			return verifier.scanMetadata(ctx, scanner, registry, target.label)
		})
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, objectstore.ErrUnavailable) {
				clearDEKMap(snapshotDEKs)
				return nil, err
			}
			verifier.issues = append(verifier.issues, &pb.VerifyVolumeIssue{
				Kind: pb.VerifyVolumeIssue_SNAPSHOT_ERROR, Snapshot: target.label, ObjectKey: target.location, Message: err.Error(),
			})
		}
	}
	return snapshotDEKs, nil
}

func (v *volumeVerifier) scanMetadata(ctx context.Context, scanner blobRowScanner, registry *record.Registry, snapshot string) error {
	chunkSizes := make(map[uint64]int64)
	legacyDigests := make(map[uint64][]byte)

	err := scanBlobRows(ctx, scanner, registry,
		func(inode *pb.Inode) error {
			if inodeType(inode) == "file" {
				v.filesChecked++
			}
			if chunkSize := int64(inode.GetChunkSize()); chunkSize > 0 {
				chunkSizes[inode.GetIno()] = chunkSize
			}
			if raw := inode.GetContentSha256(); len(raw) > 0 && !inode.GetIsDir() && inode.GetSize() > 0 {
				legacyDigests[inode.GetIno()] = raw
			}
			return nil
		},
		func(chunk *pb.FileChunk) error {
			inodeID := chunk.GetIno()
			delete(legacyDigests, inodeID)
			chunkSize := chunkSizes[inodeID]
			if chunkSize <= 0 {
				chunkSize = v.defaultChunkSize
			}
			v.recordDigest(snapshot, inodeID, int64(chunk.GetIndex())*chunkSize, chunk.GetSha256())
			return nil
		},
	)
	if err != nil {
		return err
	}
	for _, inodeID := range slices.Sorted(maps.Keys(legacyDigests)) {
		v.recordDigest(snapshot, inodeID, 0, legacyDigests[inodeID])
	}
	return nil
}

func (v *volumeVerifier) recordDigest(snapshot string, inodeID uint64, offset int64, raw []byte) {
	if len(raw) == 0 {
		return
	}
	digest, ok, err := sha256FromBytes(raw)
	if err == nil && (!ok || digest == ([32]byte{})) {
		err = errors.New("all-zero sha256 digest")
	}
	if err != nil {
		v.issues = append(v.issues, &pb.VerifyVolumeIssue{
			Kind: pb.VerifyVolumeIssue_INVALID_DIGEST, Snapshot: snapshot, Inode: inodeID,
			Offset: offset, Sha256: hex.EncodeToString(raw), Message: err.Error(),
		})
		return
	}
	v.chunksChecked++
	v.digests[digest] = struct{}{}
	v.references[digest] = append(v.references[digest], verifyChunkReference{snapshot: snapshot, inode: inodeID, offset: offset})
}

func (v *volumeVerifier) appendBlobResult(result blob.VerifyBlobsResult) {
	appendIssues := func(kind pb.VerifyVolumeIssue_Kind, digest [32]byte, objectKey, message string) {
		encoded := hex.EncodeToString(digest[:])
		for _, reference := range v.references[digest] {
			v.issues = append(v.issues, &pb.VerifyVolumeIssue{
				Kind: kind, Snapshot: reference.snapshot, Inode: reference.inode,
				Offset: reference.offset, Sha256: encoded, ObjectKey: objectKey, Message: message,
			})
		}
	}
	for _, digest := range result.MissingBlobs {
		appendIssues(pb.VerifyVolumeIssue_MISSING_BLOB, digest, "", "referenced blob missing from object storage")
	}
	for _, corrupt := range result.CorruptBlobs {
		appendIssues(pb.VerifyVolumeIssue_CORRUPT_BLOB, corrupt.SHA256, corrupt.ObjectKey, corrupt.Err.Error())
	}
	for _, packError := range result.PackErrors {
		v.issues = append(v.issues, &pb.VerifyVolumeIssue{
			Kind: pb.VerifyVolumeIssue_PACK_ERROR, ObjectKey: packError.PackKey, Message: packError.Err.Error(),
		})
	}
}

func transientVerifyError(result blob.VerifyBlobsResult) error {
	for _, packError := range result.PackErrors {
		if errors.Is(packError.Err, objectstore.ErrUnavailable) {
			return packError.Err
		}
	}
	for _, corrupt := range result.CorruptBlobs {
		if errors.Is(corrupt.Err, objectstore.ErrUnavailable) {
			return corrupt.Err
		}
	}
	return nil
}

func verifyVolumeError(volumeID string, err error) error {
	if errors.Is(err, blob.ErrInvalidVerifyOptions) {
		return status.Errorf(codes.InvalidArgument, "%v", err)
	}
	if rpcErr := checkRPCErr(err); rpcErr != nil {
		return rpcErr
	}
	if _, ok := status.FromError(err); ok {
		return err
	}
	return status.Errorf(codes.Internal, "verify volume %s: %v", volumeID, err)
}
