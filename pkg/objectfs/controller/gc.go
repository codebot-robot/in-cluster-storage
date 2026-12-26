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
	"iter"
	"maps"
	"math"
	"os"
	"slices"
	"strings"
	"time"

	pb "github.com/gke-labs/in-cluster-storage/pkg/api/objectfs/v1alpha1"
	sdsv1 "github.com/gke-labs/in-cluster-storage/pkg/api/sds/v1"
	"github.com/gke-labs/in-cluster-storage/pkg/crypto/aead"
	"github.com/gke-labs/in-cluster-storage/pkg/errutil"
	"github.com/gke-labs/in-cluster-storage/pkg/objectfs/blob"
	"github.com/gke-labs/in-cluster-storage/pkg/objectfs/meta"
	"github.com/gke-labs/in-cluster-storage/pkg/scoped"
	"github.com/gke-labs/in-cluster-storage/pkg/sds"
	"github.com/gke-labs/in-cluster-storage/pkg/sds/record"
	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

const (
	// DefaultGarbageCollectGracePeriod is the default minimum age for packs
	// (and soft-deleted volumes) before unreferenced pack reclamation.
	DefaultGarbageCollectGracePeriod = 15 * time.Minute

	// DefaultGarbageCollectInterval is the default interval between background
	// unreferenced-pack garbage collection passes across served volumes (0 disables).
	DefaultGarbageCollectInterval = 1 * time.Hour

	// maxGarbageCollectResponsePackKeys bounds the number of pack keys included
	// in each repeated key slice of GarbageCollectVolumeResponse so large GC
	// passes stay well below gRPC's default 4 MiB max message size.
	maxGarbageCollectResponsePackKeys = 1000

	spanGarbageCollectVolume = "controller.GarbageCollectVolume"
	spanGarbageCollectPacks  = "objectfs.controller.garbage_collect_packs"

	attributeGarbageCollectApply              = "objectfs.gc.apply"
	attributeGarbageCollectGracePeriodSeconds = "objectfs.gc.grace_period_seconds"
	attributeGarbageCollectLiveBlobs          = "objectfs.gc.live_blobs"
	attributeGarbageCollectPacksScanned       = "objectfs.gc.packs_scanned"
	attributeGarbageCollectPacksSkippedGrace  = "objectfs.gc.packs_skipped_grace"
	attributeGarbageCollectPacksRetained      = "objectfs.gc.packs_retained"
	attributeGarbageCollectRewrittenPacks     = "objectfs.gc.rewritten_packs"
	attributeGarbageCollectCandidatePacks     = "objectfs.gc.candidate_packs"
	attributeGarbageCollectDeletedPacks       = "objectfs.gc.deleted_packs"
	attributeGarbageCollectReclaimableBytes   = "objectfs.gc.reclaimable_bytes"
	attributeGarbageCollectDeletedBytes       = "objectfs.gc.deleted_bytes"
)

type blobRowScanner interface {
	Scan(ctx context.Context, typeName string, keyPrefix []byte) iter.Seq2[proto.Message, error]
}

// GarbageCollectVolume identifies and optionally deletes unreferenced packs under
// packs/<volume_id>/. When apply is false (the default), no pack objects are deleted.
func (s *Server) GarbageCollectVolume(ctx context.Context, request *pb.GarbageCollectVolumeRequest) (*pb.GarbageCollectVolumeResponse, error) {
	volumeID := request.GetVolumeId()
	if !isValidVolumeID(volumeID) {
		return nil, status.Errorf(codes.InvalidArgument, "invalid volume ID %q (must match [A-Za-z0-9._-] and not be '.' or '..')", volumeID)
	}
	gracePeriod, err := resolveGarbageCollectGracePeriod(request)
	if err != nil {
		return nil, err
	}

	ctx, span := scoped.StartSpan(ctx, spanGarbageCollectVolume,
		scoped.VolumeID(volumeID),
		attribute.Bool(attributeGarbageCollectApply, request.GetApply()),
		attribute.Int64(attributeGarbageCollectGracePeriodSeconds, int64(gracePeriod/time.Second)),
	)
	response, liveBlobCount, err := s.garbageCollectVolume(ctx, volumeID, request.GetApply(), gracePeriod)
	if response != nil {
		span.SetAttributes(
			attribute.Int64(attributeGarbageCollectLiveBlobs, int64(liveBlobCount)),
			attribute.Int64(attributeGarbageCollectPacksScanned, response.GetPacksScanned()),
			attribute.Int64(attributeGarbageCollectPacksSkippedGrace, response.GetPacksSkippedGrace()),
			attribute.Int64(attributeGarbageCollectPacksRetained, response.GetPacksRetained()),
			attribute.Int64(attributeGarbageCollectRewrittenPacks, response.GetRewrittenPacks()),
			attribute.Int64(attributeGarbageCollectCandidatePacks, response.GetCandidatePackCount()),
			attribute.Int64(attributeGarbageCollectDeletedPacks, response.GetDeletedPackCount()),
			attribute.Int64(attributeGarbageCollectReclaimableBytes, response.GetReclaimableBytes()),
			attribute.Int64(attributeGarbageCollectDeletedBytes, response.GetDeletedBytes()),
		)
	}
	scoped.EndSpan(span, &err)
	return response, err
}

func (s *Server) garbageCollectPacksLoop(ctx context.Context) error {
	ticker := time.NewTicker(s.garbageCollectInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
		s.runGarbageCollectPacksPass(ctx)
	}
}

func (s *Server) runGarbageCollectPacksPass(ctx context.Context) {
	for _, volumeID := range s.servedVolumeIDs() {
		if ctx.Err() != nil {
			return
		}
		s.garbageCollectVolumePacks(ctx, volumeID)
	}
}

func (s *Server) garbageCollectVolumePacks(ctx context.Context, volumeID string) {
	if s.isRestoring(volumeID) {
		return
	}
	volume, release, ok := s.borrowLoadedVolume(volumeID, false)
	if !ok {
		return
	}
	defer release()
	if volume.BlobDurability() == pb.BlobDurability_BLOB_DURABILITY_NONE || volume.LostLeadership() != nil || s.isRestoring(volumeID) {
		return
	}

	gracePeriod := DefaultGarbageCollectGracePeriod
	ctx, span := scoped.StartSpan(ctx, spanGarbageCollectPacks,
		scoped.VolumeID(volumeID),
		attribute.Int64(attributeGarbageCollectGracePeriodSeconds, int64(gracePeriod/time.Second)),
	)
	var err error
	defer scoped.EndSpan(span, &err)

	scanStart := s.now()
	liveBlobs := make(map[[32]byte]struct{})
	var result blob.GarbageCollectPacksResult
	if err = s.collectLoadedVolumeLiveBlobs(ctx, volume, liveBlobs); err == nil {
		result, err = s.blobStore.GarbageCollectPacks(ctx, blob.GarbageCollectPacksOptions{
			VolumeID:          volumeID,
			LiveBlobs:         liveBlobs,
			GracePeriod:       gracePeriod,
			Now:               scanStart,
			RewriteThreshold:  blob.DefaultGarbageCollectRewriteThreshold,
			DeleteGracePeriod: s.compactDeleteGracePeriod,
		})
	}
	if err != nil {
		if ctx.Err() == nil {
			scoped.Log(ctx).Error(err, "background pack garbage collection failed", "volume", volumeID)
		}
		return
	}
	span.SetAttributes(
		attribute.Int64(attributeGarbageCollectLiveBlobs, int64(len(liveBlobs))),
		attribute.Int64(attributeGarbageCollectRewrittenPacks, result.RewrittenPacks),
		attribute.Int64(attributeGarbageCollectDeletedPacks, int64(len(result.DeletedPackKeys))),
		attribute.Int64(attributeGarbageCollectDeletedBytes, result.DeletedBytes),
	)
}

func (s *Server) garbageCollectVolume(ctx context.Context, volumeID string, apply bool, gracePeriod time.Duration) (*pb.GarbageCollectVolumeResponse, int, error) {
	metaController, err := s.getMetaController(ctx)
	if err != nil {
		return nil, 0, err
	}
	volumeResponse, err := metaController.GetVolume(ctx, &pb.GetVolumeRequest{
		VolumeId:       volumeID,
		IncludeDeleted: true,
	})
	if err != nil {
		return nil, 0, err
	}
	volumeInfo := volumeResponse.GetVolume()
	streamID, err := parseVolumeStreamID(volumeID, volumeInfo)
	if err != nil {
		return nil, 0, status.Errorf(codes.Internal, "invalid stream ID for volume %s: %v", volumeID, err)
	}

	// Capture the grace-period reference timestamp before scanning metadata so any
	// pack sealed during live or snapshot scanning is always spared.
	scanStart := s.now()
	gcCtx, liveBlobs, releaseVolume, err := s.collectVolumeLiveBlobs(ctx, volumeID, volumeInfo, streamID, gracePeriod, scanStart)
	if err != nil {
		return nil, 0, err
	}
	defer releaseVolume()

	rewriteThreshold := blob.DefaultGarbageCollectRewriteThreshold
	if volumeInfo.GetDeletedAt() != nil {
		// Soft-deleted volumes have no live WAL to persist a newly rotated DEK.
		rewriteThreshold = 0
	}

	result, err := s.blobStore.GarbageCollectPacks(gcCtx, blob.GarbageCollectPacksOptions{
		VolumeID:          volumeID,
		LiveBlobs:         liveBlobs,
		GracePeriod:       gracePeriod,
		Now:               scanStart,
		DryRun:            !apply,
		RewriteThreshold:  rewriteThreshold,
		DeleteGracePeriod: s.compactDeleteGracePeriod,
	})
	if err != nil {
		return nil, len(liveBlobs), garbageCollectError(volumeID, err)
	}

	scoped.Log(ctx).Info("completed volume pack garbage collection",
		"volume", volumeID,
		"apply", apply,
		"gracePeriod", gracePeriod,
		"liveBlobs", len(liveBlobs),
		"packsScanned", result.PacksScanned,
		"rewrittenPacks", result.RewrittenPacks,
		"candidatePacks", len(result.CandidatePackKeys),
		"deletedPacks", len(result.DeletedPackKeys),
		"reclaimableBytes", result.ReclaimableBytes,
		"deletedBytes", result.DeletedBytes,
	)

	return &pb.GarbageCollectVolumeResponse{
		Applied:            apply,
		PacksScanned:       result.PacksScanned,
		PacksSkippedGrace:  result.PacksSkippedGrace,
		PacksRetained:      result.PacksRetained,
		RewrittenPacks:     result.RewrittenPacks,
		CandidatePackKeys:  boundPackKeys(result.CandidatePackKeys, maxGarbageCollectResponsePackKeys),
		DeletedPackKeys:    boundPackKeys(result.DeletedPackKeys, maxGarbageCollectResponsePackKeys),
		CandidatePackCount: int64(len(result.CandidatePackKeys)),
		DeletedPackCount:   int64(len(result.DeletedPackKeys)),
		ReclaimableBytes:   result.ReclaimableBytes,
		DeletedBytes:       result.DeletedBytes,
	}, len(liveBlobs), nil
}

func boundPackKeys(packKeys []string, limit int) []string {
	if len(packKeys) <= limit {
		return packKeys
	}
	return slices.Clone(packKeys[:limit])
}

func (s *Server) collectVolumeLiveBlobs(ctx context.Context, volumeID string, volumeInfo *pb.VolumeInfo, streamID uuid.UUID, gracePeriod time.Duration, scanStart time.Time) (context.Context, map[[32]byte]struct{}, func(), error) {
	liveBlobs := make(map[[32]byte]struct{})
	if deletedAt := volumeInfo.GetDeletedAt(); deletedAt != nil {
		if scanStart.Sub(deletedAt.AsTime()) < gracePeriod {
			return ctx, nil, nil, status.Errorf(codes.FailedPrecondition, "deleted volume %s is still within grace period", volumeID)
		}
		snapshotBackend := s.backend
		volumeKey, encrypted, err := meta.UnwrapVolumeKey(s.keyProvider, volumeInfo)
		if err != nil {
			return ctx, nil, nil, garbageCollectError(volumeID, err)
		}
		var snapshotDEKs map[string][aead.KeySize]byte
		if encrypted {
			defer clear(volumeKey[:])
			snapshotDEKs = make(map[string][aead.KeySize]byte)
			snapshotBackend = sds.NewEncryptedSnapshotBackend(s.backend, volumeSnapshotKeyID, func() ([aead.KeySize]byte, error) {
				return volumeKey, nil
			})
		}
		snapshots, err := s.listRetainedSnapshots(ctx, volumeID, streamID)
		if err != nil {
			return ctx, nil, nil, garbageCollectError(volumeID, err)
		}
		if err := s.scanRetainedSnapshots(ctx, streamID, snapshotBackend, snapshots, liveBlobs, volumeKey, snapshotDEKs); err != nil {
			clearDEKMap(snapshotDEKs)
			return ctx, nil, nil, garbageCollectError(volumeID, err)
		}
		if len(liveBlobs) > 0 && len(snapshotDEKs) > 0 {
			pinnedCtx, clearDEKs := withPinnedReadDEKs(ctx, volumeID, snapshotDEKs)
			return pinnedCtx, liveBlobs, clearDEKs, nil
		}
		clearDEKMap(snapshotDEKs)
		return ctx, liveBlobs, func() {}, nil
	}

	volume, release, err := s.borrowVolume(ctx, volumeID)
	if err != nil {
		return ctx, nil, nil, volInitError(err)
	}
	if err := s.collectLoadedVolumeLiveBlobs(ctx, volume, liveBlobs); err != nil {
		release()
		return ctx, nil, nil, err
	}
	return ctx, liveBlobs, release, nil
}

func (s *Server) collectLoadedVolumeLiveBlobs(ctx context.Context, volume *Volume, liveBlobs map[[32]byte]struct{}) error {
	volumeID := volume.VolumeID()
	liveStreamID := volume.StreamID()
	snapshots, err := func() (map[string]string, error) {
		// Serialize live metadata scanning and snapshot listing against snapshot
		// create/restore/delete, then release snapshotMu before downloading snapshots.
		volume.snapshotMu.Lock()
		defer volume.snapshotMu.Unlock()

		if err := volume.collectLiveBlobs(ctx, liveBlobs); err != nil {
			return nil, err
		}
		return s.listRetainedSnapshots(ctx, volumeID, liveStreamID)
	}()
	if err != nil {
		return garbageCollectError(volumeID, err)
	}
	if err := s.scanRetainedSnapshots(ctx, liveStreamID, volume.snapshotBackend(), snapshots, liveBlobs, [aead.KeySize]byte{}, nil); err != nil {
		return garbageCollectError(volumeID, err)
	}
	return nil
}

func resolveGarbageCollectGracePeriod(request *pb.GarbageCollectVolumeRequest) (time.Duration, error) {
	if request.GracePeriodSeconds == nil {
		return DefaultGarbageCollectGracePeriod, nil
	}
	seconds := request.GetGracePeriodSeconds()
	if seconds < 0 || seconds > math.MaxInt64/int64(time.Second) {
		return 0, status.Errorf(codes.InvalidArgument, "invalid grace_period_seconds %d", seconds)
	}
	return time.Duration(seconds) * time.Second, nil
}

func garbageCollectError(volumeID string, err error) error {
	if errors.Is(err, blob.ErrInvalidGarbageCollectOptions) {
		return status.Errorf(codes.InvalidArgument, "%v", err)
	}
	if rpcErr := checkRPCErr(err); rpcErr != nil {
		return rpcErr
	}
	if _, ok := status.FromError(err); ok {
		return err
	}
	return status.Errorf(codes.Internal, "garbage collect volume %s: %v", volumeID, err)
}

func (v *Volume) withLiveMetadataScanner(ctx context.Context, visit func(blobRowScanner, *record.Registry) error) error {
	v.mu.RLock()
	defer v.mu.RUnlock()

	if v.stream != nil {
		if lost := v.stream.LostLeadership(); lost != nil {
			return lost
		}
	}
	if v.metadataView == nil {
		return errors.New("volume metadata view is not initialized")
	}
	if v.metadataView.IsDegraded() {
		return status.Errorf(codes.FailedPrecondition, "volume %s metadata view is degraded", v.volumeID)
	}
	var registry *record.Registry
	if index := v.metadataView.Index(); index != nil {
		registry = index.Registry()
	}
	return visit(v.metadataView, registry)
}

func (v *Volume) collectLiveBlobs(ctx context.Context, liveBlobs map[[32]byte]struct{}) error {
	return v.withLiveMetadataScanner(ctx, func(scanner blobRowScanner, registry *record.Registry) error {
		if err := collectBlobsFromScanner(ctx, scanner, registry, liveBlobs); err != nil {
			return err
		}
		v.unstable.collectLiveBlobsLocked(liveBlobs)
		return nil
	})
}

func (s *Server) listRetainedSnapshots(ctx context.Context, volumeID string, streamID uuid.UUID) (map[string]string, error) {
	snapshots := make(map[string]string)

	streamPrefix := fmt.Sprintf("streams/%s/snapshots/", streamID.String())
	for object, err := range s.backend.ListObjects(ctx, "", streamPrefix) {
		if err != nil {
			return nil, fmt.Errorf("list stream snapshots for volume %s: %w", volumeID, err)
		}
		format, _, ok := strings.Cut(strings.TrimPrefix(object.Key, streamPrefix), "/")
		if !ok || format == "" {
			return nil, fmt.Errorf("unexpected snapshot object key %q", object.Key)
		}
		snapshots[object.Key] = format
	}

	catalogPrefix := fmt.Sprintf("volumes/%s/snapshots/", volumeID)
	for object, err := range s.backend.ListObjects(ctx, "", catalogPrefix) {
		if err != nil {
			return nil, fmt.Errorf("list snapshot catalogue for volume %s: %w", volumeID, err)
		}
		if !strings.HasSuffix(object.Key, ".json") {
			return nil, fmt.Errorf("unexpected snapshot catalogue object %q", object.Key)
		}
		var encoded bytes.Buffer
		if _, err := s.backend.GetObject(ctx, "", object.Key, 0, 0, &encoded); err != nil {
			return nil, fmt.Errorf("read snapshot catalogue entry %q: %w", object.Key, err)
		}
		pointer := &sdsv1.SnapshotPointer{}
		if err := (protojson.UnmarshalOptions{DiscardUnknown: true}).Unmarshal(encoded.Bytes(), pointer); err != nil {
			return nil, fmt.Errorf("decode snapshot catalogue entry %q: %w", object.Key, err)
		}
		location := pointer.GetLocation()
		if location == "" {
			return nil, fmt.Errorf("snapshot catalogue entry %q missing location", object.Key)
		}
		format := pointer.GetFormat()
		if format == "" {
			format = snapshotFormatFromKey(location)
		}
		if format == "" {
			return nil, fmt.Errorf("snapshot catalogue entry %q missing format", object.Key)
		}
		snapshots[location] = format
	}
	return snapshots, nil
}

func (s *Server) scanRetainedSnapshots(ctx context.Context, streamID uuid.UUID, snapshotBackend ObjectStorageBackend, snapshots map[string]string, liveBlobs map[[32]byte]struct{}, volumeKey [aead.KeySize]byte, snapshotDEKs map[string][aead.KeySize]byte) error {
	for _, location := range slices.Sorted(maps.Keys(snapshots)) {
		if err := s.scanSnapshotBlobs(ctx, streamID.String(), snapshotBackend, location, snapshots[location], liveBlobs, volumeKey, snapshotDEKs); err != nil {
			return err
		}
	}
	return nil
}

func snapshotFormatFromKey(location string) string {
	parts := strings.Split(location, "/")
	if len(parts) == 5 && parts[0] == "streams" && parts[2] == "snapshots" {
		return parts[3]
	}
	return ""
}

func (s *Server) withRestoredSnapshot(ctx context.Context, streamID string, snapshotBackend ObjectStorageBackend, location, format string, visit func(blobRowScanner, *record.Registry) error) error {
	factory, err := sds.GetIndexFactory(format)
	if err != nil {
		return fmt.Errorf("resolve index factory for snapshot %q (format %q): %w", location, format, err)
	}
	temporaryDirectory, err := os.MkdirTemp("", "objectfs-snapshot-*")
	if err != nil {
		return fmt.Errorf("create temp directory for snapshot %q: %w", location, err)
	}
	defer func() {
		if removeErr := os.RemoveAll(temporaryDirectory); removeErr != nil {
			scoped.Log(ctx).Error(removeErr, "failed to remove temporary snapshot directory", "path", temporaryDirectory)
		}
	}()

	restoredIndex, _, err := factory.RestoreSnapshot(ctx, snapshotBackend, streamID, location, temporaryDirectory)
	if err != nil {
		return fmt.Errorf("restore snapshot %q: %w", location, err)
	}
	defer errutil.CloseAndLog(restoredIndex, "restored snapshot index")
	return visit(restoredIndex, restoredIndex.Registry())
}

func (s *Server) scanSnapshotBlobs(ctx context.Context, streamID string, snapshotBackend ObjectStorageBackend, location, format string, liveBlobs map[[32]byte]struct{}, volumeKey [aead.KeySize]byte, snapshotDEKs map[string][aead.KeySize]byte) error {
	return s.withRestoredSnapshot(ctx, streamID, snapshotBackend, location, format, func(scanner blobRowScanner, registry *record.Registry) error {
		if err := collectBlobsFromScanner(ctx, scanner, registry, liveBlobs); err != nil {
			return err
		}
		if snapshotDEKs != nil {
			return collectSnapshotDEKs(ctx, scanner, registry, volumeKey, snapshotDEKs)
		}
		return nil
	})
}

func collectSnapshotDEKs(ctx context.Context, scanner blobRowScanner, registry *record.Registry, volumeKey [aead.KeySize]byte, snapshotDEKs map[string][aead.KeySize]byte) error {
	if registry != nil {
		if _, _, ok := registry.LookupByName(EncryptionKeyTypeName); !ok {
			return nil
		}
	}
	for message, err := range scanner.Scan(ctx, EncryptionKeyTypeName, nil) {
		if err != nil {
			return fmt.Errorf("scan %s: %w", EncryptionKeyTypeName, err)
		}
		keyRow, ok := message.(*pb.EncryptionKey)
		if !ok {
			return fmt.Errorf("unexpected %s row type %T", EncryptionKeyTypeName, message)
		}
		dek, err := unwrapDEK(volumeKey, keyRow.GetKeyId(), keyRow.GetWrappedDek())
		if err != nil {
			return err
		}
		snapshotDEKs[keyRow.GetKeyId()] = dek
	}
	return nil
}

func scanBlobRows(ctx context.Context, scanner blobRowScanner, registry *record.Registry, onInode func(*pb.Inode) error, onChunk func(*pb.FileChunk) error) error {
	typeRegistered := func(typeName string) bool {
		if registry == nil {
			return true
		}
		_, _, ok := registry.LookupByName(typeName)
		return ok
	}

	if typeRegistered(InodeTypeName) {
		for message, err := range scanner.Scan(ctx, InodeTypeName, nil) {
			if err != nil {
				return fmt.Errorf("scan %s: %w", InodeTypeName, err)
			}
			inode, ok := message.(*pb.Inode)
			if !ok {
				return fmt.Errorf("unexpected %s row type %T", InodeTypeName, message)
			}
			if err := onInode(inode); err != nil {
				return err
			}
		}
	}

	if typeRegistered(FileChunkTypeName) {
		for message, err := range scanner.Scan(ctx, FileChunkTypeName, nil) {
			if err != nil {
				return fmt.Errorf("scan %s: %w", FileChunkTypeName, err)
			}
			chunk, ok := message.(*pb.FileChunk)
			if !ok {
				return fmt.Errorf("unexpected %s row type %T", FileChunkTypeName, message)
			}
			if err := onChunk(chunk); err != nil {
				return err
			}
		}
	}
	return nil
}

func collectBlobsFromScanner(ctx context.Context, scanner blobRowScanner, registry *record.Registry, liveBlobs map[[32]byte]struct{}) error {
	return scanBlobRows(ctx, scanner, registry,
		func(inode *pb.Inode) error {
			if err := recordLiveBlobDigest(inode.GetContentSha256(), liveBlobs); err != nil {
				return fmt.Errorf("inode %d: %w", inode.GetIno(), err)
			}
			return nil
		},
		func(chunk *pb.FileChunk) error {
			if err := recordLiveBlobDigest(chunk.GetSha256(), liveBlobs); err != nil {
				return fmt.Errorf("file chunk inode %d index %d: %w", chunk.GetIno(), chunk.GetIndex(), err)
			}
			return nil
		},
	)
}

func recordLiveBlobDigest(raw []byte, liveBlobs map[[32]byte]struct{}) error {
	if len(raw) == 0 {
		return nil
	}
	digest, ok, err := sha256FromBytes(raw)
	if err != nil {
		return err
	}
	if ok {
		liveBlobs[digest] = struct{}{}
	}
	return nil
}
