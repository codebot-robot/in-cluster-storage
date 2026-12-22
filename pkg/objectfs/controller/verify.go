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
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"slices"
	"strings"
	"syscall"

	pb "github.com/gke-labs/in-cluster-storage/pkg/api/objectfs/v1alpha1"
	sdsv1 "github.com/gke-labs/in-cluster-storage/pkg/api/sds/v1"
	"github.com/gke-labs/in-cluster-storage/pkg/errutil"
	"github.com/gke-labs/in-cluster-storage/pkg/scoped"
	"github.com/gke-labs/in-cluster-storage/pkg/sds"
	"github.com/gke-labs/in-cluster-storage/pkg/sds/record"
	"go.opentelemetry.io/otel/attribute"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
)

const (
	spanVerifyVolume = "controller.VerifyVolume"

	attributeVerifyIncludeSnapshots = "objectfs.verify.include_snapshots"
	attributeVerifyFilesChecked     = "objectfs.verify.files_checked"
	attributeVerifyChunksChecked    = "objectfs.verify.chunks_checked"
	attributeVerifyBytesVerified    = "objectfs.verify.bytes_verified"
	attributeVerifySnapshotsChecked = "objectfs.verify.snapshots_checked"
	attributeVerifyIssues           = "objectfs.verify.issues"
)

type verifyChunkReference struct {
	snapshot string
	inode    uint64
	offset   int64
	digest   [32]byte
}

type verifySnapshotTarget struct {
	name     string
	location string
	format   string
	err      error
}

type verifyScanSummary struct {
	filesChecked  int64
	chunksChecked int64
	references    []verifyChunkReference
	issues        []*pb.VerifyIssue
}

// VerifyVolume performs a strictly read-only integrity check of a volume's
// live metadata and backing object-storage blobs (and optionally named snapshots).
func (s *Server) VerifyVolume(ctx context.Context, request *pb.VerifyVolumeRequest) (*pb.VerifyVolumeResponse, error) {
	volumeID := request.GetVolumeId()
	if !isValidVolumeID(volumeID) {
		return nil, status.Errorf(codes.InvalidArgument, "invalid volume ID %q (must match [A-Za-z0-9._-] and not be '.' or '..')", volumeID)
	}

	ctx, span := scoped.StartSpan(ctx, spanVerifyVolume,
		scoped.VolumeID(volumeID),
		attribute.Bool(attributeVerifyIncludeSnapshots, request.GetIncludeSnapshots()),
	)
	response, err := s.verifyVolume(ctx, volumeID, request.GetIncludeSnapshots())
	if response != nil {
		span.SetAttributes(
			attribute.Int64(attributeVerifyFilesChecked, response.GetFilesChecked()),
			attribute.Int64(attributeVerifyChunksChecked, response.GetChunksChecked()),
			attribute.Int64(attributeVerifyBytesVerified, response.GetBytesVerified()),
			attribute.Int64(attributeVerifySnapshotsChecked, response.GetSnapshotsChecked()),
			attribute.Int64(attributeVerifyIssues, int64(len(response.GetIssues()))),
		)
	}
	scoped.EndSpan(span, &err)
	return response, err
}

func (s *Server) verifyVolume(ctx context.Context, volumeID string, includeSnapshots bool) (*pb.VerifyVolumeResponse, error) {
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

	summary, snapshotTargets, err := func() (verifyScanSummary, []verifySnapshotTarget, error) {
		volume.snapshotMu.Lock()
		defer volume.snapshotMu.Unlock()

		liveSummary, scanErr := volume.collectVerifyReferences(ctx)
		if scanErr != nil {
			return verifyScanSummary{}, nil, scanErr
		}
		if !includeSnapshots {
			return liveSummary, nil, nil
		}
		targets, listErr := s.listNamedSnapshotsForVerify(ctx, volumeID)
		if listErr != nil {
			return verifyScanSummary{}, nil, listErr
		}
		return liveSummary, targets, nil
	}()
	if err != nil {
		return nil, verifyVolumeError(volumeID, err)
	}

	defaultChunkSize := volume.defaultVerifyChunkSize()
	var snapshotsChecked int64
	if includeSnapshots {
		streamID := volume.StreamID().String()
		snapshotBackend := volume.snapshotBackend()
		for _, target := range snapshotTargets {
			snapshotsChecked++
			if target.err != nil {
				summary.issues = append(summary.issues, &pb.VerifyIssue{
					Snapshot: target.name,
					Reason:   target.err.Error(),
				})
				continue
			}
			snapshotSummary, scanErr := s.scanNamedSnapshotForVerify(ctx, streamID, snapshotBackend, target, defaultChunkSize)
			if scanErr != nil {
				if ctx.Err() != nil {
					return nil, verifyVolumeError(volumeID, ctx.Err())
				}
				summary.issues = append(summary.issues, &pb.VerifyIssue{
					Snapshot: target.name,
					Reason:   scanErr.Error(),
				})
				continue
			}
			summary.filesChecked += snapshotSummary.filesChecked
			summary.chunksChecked += snapshotSummary.chunksChecked
			summary.references = append(summary.references, snapshotSummary.references...)
			summary.issues = append(summary.issues, snapshotSummary.issues...)
		}
	}

	uniqueDigests := make(map[[32]byte]struct{}, len(summary.references))
	for _, reference := range summary.references {
		uniqueDigests[reference.digest] = struct{}{}
	}

	blobResult, err := s.blobStore.VerifyBlobs(ctx, volumeID, uniqueDigests)
	if err != nil {
		return nil, verifyVolumeError(volumeID, err)
	}

	issues := summary.issues
	for _, packError := range blobResult.CorruptPacks {
		issues = append(issues, &pb.VerifyIssue{
			PackKey: packError.PackKey,
			Reason:  packError.Reason,
		})
	}
	for _, reference := range summary.references {
		digestError, failed := blobResult.DigestErrors[reference.digest]
		if !failed {
			continue
		}
		issues = append(issues, &pb.VerifyIssue{
			Snapshot: reference.snapshot,
			Inode:    reference.inode,
			Offset:   reference.offset,
			Sha256:   sha256Bytes(reference.digest),
			PackKey:  digestError.PackKey,
			Reason:   digestError.Reason,
		})
	}

	scoped.Log(ctx).Info("completed volume integrity verification",
		"volume", volumeID,
		"includeSnapshots", includeSnapshots,
		"filesChecked", summary.filesChecked,
		"chunksChecked", summary.chunksChecked,
		"bytesVerified", blobResult.BytesVerified,
		"snapshotsChecked", snapshotsChecked,
		"issues", len(issues),
	)

	return &pb.VerifyVolumeResponse{
		FilesChecked:     summary.filesChecked,
		ChunksChecked:    summary.chunksChecked,
		BytesVerified:    blobResult.BytesVerified,
		SnapshotsChecked: snapshotsChecked,
		Issues:           issues,
	}, nil
}

func verifyVolumeError(volumeID string, err error) error {
	if rpcErr := checkRPCErr(err); rpcErr != nil {
		return rpcErr
	}
	if _, ok := status.FromError(err); ok {
		return err
	}
	return status.Errorf(codes.Internal, "verify volume %s: %v", volumeID, err)
}

func (v *Volume) defaultVerifyChunkSize() int64 {
	v.mu.RLock()
	chunkSize := int64(v.chunkSize)
	v.mu.RUnlock()
	if chunkSize <= 0 {
		return 64 * 1024
	}
	return chunkSize
}

func (v *Volume) collectVerifyReferences(ctx context.Context) (verifyScanSummary, error) {
	v.mu.RLock()
	defer v.mu.RUnlock()

	if v.stream != nil {
		if lost := v.stream.LostLeadership(); lost != nil {
			return verifyScanSummary{}, lost
		}
	}
	if v.metadataView == nil {
		return verifyScanSummary{}, errors.New("volume metadata view is not initialized")
	}
	if v.metadataView.IsDegraded() {
		return verifyScanSummary{}, status.Errorf(codes.FailedPrecondition, "volume %s metadata view is degraded", v.volumeID)
	}
	var registry *record.Registry
	if index := v.metadataView.Index(); index != nil {
		registry = index.Registry()
	}
	defaultChunkSize := int64(v.chunkSize)
	if defaultChunkSize <= 0 {
		defaultChunkSize = 64 * 1024
	}
	return collectVerifyReferencesFromScanner(ctx, v.metadataView, registry, "", defaultChunkSize)
}

func (s *Server) listNamedSnapshotsForVerify(ctx context.Context, volumeID string) ([]verifySnapshotTarget, error) {
	catalogPrefix := fmt.Sprintf("volumes/%s/snapshots/", volumeID)
	var keys []string
	for object, err := range s.backend.ListObjects(ctx, "", catalogPrefix) {
		if err != nil {
			return nil, fmt.Errorf("list snapshot catalog for volume %s: %w", volumeID, err)
		}
		keys = append(keys, object.Key)
	}
	slices.Sort(keys)

	targets := make([]verifySnapshotTarget, 0, len(keys))
	for _, key := range keys {
		name := strings.TrimSuffix(strings.TrimPrefix(key, catalogPrefix), ".json")
		if !strings.HasSuffix(key, ".json") {
			targets = append(targets, verifySnapshotTarget{
				name: name,
				err:  fmt.Errorf("unexpected snapshot catalog object %q", key),
			})
			continue
		}
		var encoded bytes.Buffer
		if _, err := s.backend.GetObject(ctx, "", key, 0, 0, &encoded); err != nil {
			targets = append(targets, verifySnapshotTarget{
				name: name,
				err:  fmt.Errorf("read snapshot catalog entry %q: %w", key, err),
			})
			continue
		}
		pointer := &sdsv1.SnapshotPointer{}
		if err := (protojson.UnmarshalOptions{DiscardUnknown: true}).Unmarshal(encoded.Bytes(), pointer); err != nil {
			targets = append(targets, verifySnapshotTarget{
				name: name,
				err:  fmt.Errorf("decode snapshot catalog entry %q: %w", key, err),
			})
			continue
		}
		location := pointer.GetLocation()
		format := pointer.GetFormat()
		if format == "" {
			format = snapshotFormatFromKey(location)
		}
		if location == "" || format == "" {
			targets = append(targets, verifySnapshotTarget{
				name: name,
				err:  fmt.Errorf("snapshot catalog entry %q missing location or format", key),
			})
			continue
		}
		targets = append(targets, verifySnapshotTarget{
			name:     name,
			location: location,
			format:   format,
		})
	}
	return targets, nil
}

func (s *Server) scanNamedSnapshotForVerify(ctx context.Context, streamID string, snapshotBackend ObjectStorageBackend, target verifySnapshotTarget, defaultChunkSize int64) (verifyScanSummary, error) {
	factory, err := sds.GetIndexFactory(target.format)
	if err != nil {
		return verifyScanSummary{}, fmt.Errorf("resolve index factory for snapshot %q (format %q): %w", target.name, target.format, err)
	}
	temporaryDirectory, err := os.MkdirTemp("", "objectfs-verify-snapshot-*")
	if err != nil {
		return verifyScanSummary{}, fmt.Errorf("create temp directory for snapshot %q: %w", target.name, err)
	}
	defer func() {
		if removeErr := os.RemoveAll(temporaryDirectory); removeErr != nil {
			scoped.Log(ctx).Error(removeErr, "failed to remove temporary snapshot directory", "path", temporaryDirectory)
		}
	}()

	restoredIndex, _, err := factory.RestoreSnapshot(ctx, snapshotBackend, streamID, target.location, temporaryDirectory)
	if err != nil {
		return verifyScanSummary{}, fmt.Errorf("restore snapshot %q (%s): %w", target.name, target.location, err)
	}
	defer errutil.CloseAndLog(restoredIndex, "restored verify snapshot index")

	return collectVerifyReferencesFromScanner(ctx, restoredIndex, restoredIndex.Registry(), target.name, defaultChunkSize)
}

func collectVerifyReferencesFromScanner(ctx context.Context, scanner blobRowScanner, registry *record.Registry, snapshotName string, defaultChunkSize int64) (verifyScanSummary, error) {
	typeRegistered := func(typeName string) bool {
		if registry == nil {
			return true
		}
		_, _, ok := registry.LookupByName(typeName)
		return ok
	}

	var summary verifyScanSummary
	inodeChunkSize := make(map[uint64]int64)
	inodeContentSHA := make(map[uint64][]byte)

	if typeRegistered(InodeTypeName) {
		for message, err := range scanner.Scan(ctx, InodeTypeName, nil) {
			if err != nil {
				return verifyScanSummary{}, fmt.Errorf("scan %s: %w", InodeTypeName, err)
			}
			inode, ok := message.(*pb.Inode)
			if !ok {
				return verifyScanSummary{}, fmt.Errorf("unexpected %s row type %T", InodeTypeName, message)
			}
			fileType := inode.GetMode() & syscall.S_IFMT
			if inode.GetIsDir() || inode.GetSymlinkTarget() != "" || (fileType != 0 && fileType != syscall.S_IFREG) {
				continue
			}
			summary.filesChecked++
			inodeID := inode.GetIno()
			chunkSize := int64(inode.GetChunkSize())
			if chunkSize <= 0 {
				chunkSize = defaultChunkSize
			}
			inodeChunkSize[inodeID] = chunkSize
			if inode.GetSize() > 0 && len(inode.GetContentSha256()) > 0 {
				inodeContentSHA[inodeID] = append([]byte(nil), inode.GetContentSha256()...)
			}
		}
	}

	inodeHasChunkRow := make(map[uint64]bool)
	if typeRegistered(FileChunkTypeName) {
		for message, err := range scanner.Scan(ctx, FileChunkTypeName, nil) {
			if err != nil {
				return verifyScanSummary{}, fmt.Errorf("scan %s: %w", FileChunkTypeName, err)
			}
			chunk, ok := message.(*pb.FileChunk)
			if !ok {
				return verifyScanSummary{}, fmt.Errorf("unexpected %s row type %T", FileChunkTypeName, message)
			}
			inodeID := chunk.GetIno()
			chunkSize, liveFile := inodeChunkSize[inodeID]
			if !liveFile {
				continue
			}
			inodeHasChunkRow[inodeID] = true
			rawDigest := chunk.GetSha256()
			if len(rawDigest) == 0 {
				continue
			}
			summary.chunksChecked++
			offset := int64(chunk.GetIndex()) * chunkSize
			digest, hasDigest, err := sha256FromBytes(rawDigest)
			if err != nil {
				summary.issues = append(summary.issues, &pb.VerifyIssue{
					Snapshot: snapshotName,
					Inode:    inodeID,
					Offset:   offset,
					Sha256:   append([]byte(nil), rawDigest...),
					Reason:   err.Error(),
				})
				continue
			}
			if hasDigest {
				summary.references = append(summary.references, verifyChunkReference{
					snapshot: snapshotName,
					inode:    inodeID,
					offset:   offset,
					digest:   digest,
				})
			}
		}
	}

	for _, inodeID := range slices.Sorted(maps.Keys(inodeContentSHA)) {
		if inodeHasChunkRow[inodeID] {
			continue
		}
		rawDigest := inodeContentSHA[inodeID]
		summary.chunksChecked++
		digest, hasDigest, err := sha256FromBytes(rawDigest)
		if err != nil {
			summary.issues = append(summary.issues, &pb.VerifyIssue{
				Snapshot: snapshotName,
				Inode:    inodeID,
				Offset:   0,
				Sha256:   rawDigest,
				Reason:   err.Error(),
			})
			continue
		}
		if hasDigest {
			summary.references = append(summary.references, verifyChunkReference{
				snapshot: snapshotName,
				inode:    inodeID,
				offset:   0,
				digest:   digest,
			})
		}
	}

	return summary, nil
}
