// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package meta

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"path"
	"slices"
	"sync"
	"time"

	pb "github.com/gke-labs/in-cluster-storage/pkg/api/objectfs/v1alpha1"
	sdsv1 "github.com/gke-labs/in-cluster-storage/pkg/api/sds/v1"
	"github.com/gke-labs/in-cluster-storage/pkg/crypto/aead"
	"github.com/gke-labs/in-cluster-storage/pkg/errutil"
	"github.com/gke-labs/in-cluster-storage/pkg/objectfs/blob"
	"github.com/gke-labs/in-cluster-storage/pkg/objectstore"
	"github.com/gke-labs/in-cluster-storage/pkg/scoped"
	"github.com/gke-labs/in-cluster-storage/pkg/sds"
	"github.com/gke-labs/in-cluster-storage/pkg/sds/memtable"
	"github.com/gke-labs/in-cluster-storage/pkg/sds/record"
	walclient "github.com/gke-labs/in-cluster-storage/pkg/wal/client"
	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	// DefaultLeaseTTL is the default in-memory lease duration, also granted on startup
	// to any active lease replayed from the meta stream.
	DefaultLeaseTTL = 30 * time.Second

	// ExclusiveLeaseName is the lease name used for exclusive-local volume holds.
	ExclusiveLeaseName = "exclusive"

	// CSIAttachLeaseName is the name used to persist CSI controller-side node attachments.
	// Unlike timed leases, CSI attachments do not expire in memory and remain until DetachVolume.
	CSIAttachLeaseName = "csi-attach"

	// MetaEncryptionKeyObjectKey is the object store key persisting the wrapped meta stream root key (K_meta).
	MetaEncryptionKeyObjectKey = "meta/encryption-key.json"
	metaSnapshotKeyID          = "meta-v1"

	volumeInfoTableName       = "objectfs.v1alpha1.VolumeInfo"
	volumeLeaseTableName      = "objectfs.v1alpha1.VolumeLease"
	volumeAssignmentTableName = "objectfs.v1alpha1.VolumeAssignment"
)

// MetaStreamID is the deterministic UUID of the shared meta SDS stream.
var MetaStreamID = uuid.NewSHA1(uuid.NameSpaceDNS, []byte("objectfs.meta"))

// VolumeControllerInfo describes a live volume controller and its capacity.
type VolumeControllerInfo struct {
	ControllerID string
	Endpoint     string
	NodeID       string
	MaxVolumes   int
}

// ControllerStarter starts a volume controller on demand when no registered controller has capacity.
type ControllerStarter interface {
	StartController(ctx context.Context, volumeID string) (VolumeControllerInfo, error)
}

// Clock provides the current time.
type Clock interface {
	Now() time.Time
}

type realClock struct{}

func (realClock) Now() time.Time { return time.Now() }

// Config configures a Volume Meta Controller.
type Config struct {
	Stream                walclient.Stream
	StreamID              uuid.UUID
	Backend               objectstore.Backend
	LeaseTTL              time.Duration
	Clock                 Clock
	ControllerStarter     ControllerStarter
	DisableWALHistoryTrim bool
	// KeyProvider wraps and unwraps per-volume root keys (K_vol); nil disables encryption.
	KeyProvider aead.KeyProvider
	// MetaKey enables AES-256-GCM encryption for meta MemStore snapshots when non-nil.
	MetaKey *[aead.KeySize]byte
}

type wrappedMetaKeyDocument struct {
	KEKID      string `json:"kek_id"`
	WrappedKey []byte `json:"wrapped_key"`
}

var errMetaKeyClosed = errors.New("meta encryption key is closed")

type metaKeyHolder struct {
	mu     sync.Mutex
	key    [aead.KeySize]byte
	closed bool
}

func (h *metaKeyHolder) copyKey() ([aead.KeySize]byte, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return [aead.KeySize]byte{}, errMetaKeyClosed
	}
	return h.key, nil
}

func (h *metaKeyHolder) close() {
	h.mu.Lock()
	clear(h.key[:])
	h.closed = true
	h.mu.Unlock()
}

// LoadOrCreateMetaKey loads and unwraps the cluster meta stream root key (K_meta)
// from backend, or generates, wraps, and persists a new key when keyProvider is set
// and no key exists yet. Returns (zero, false, nil) for plaintext clusters when both
// the object is absent and keyProvider is nil. Fails clearly if the meta stream is
// encrypted and keyProvider is nil or cannot unwrap the key, or if plaintext meta
// stream objects already exist.
func LoadOrCreateMetaKey(ctx context.Context, backend objectstore.Backend, keyProvider aead.KeyProvider) ([aead.KeySize]byte, bool, error) {
	if backend == nil {
		if keyProvider == nil {
			return [aead.KeySize]byte{}, false, nil
		}
		return [aead.KeySize]byte{}, false, errors.New("meta encryption requires an object storage backend")
	}
	metaKey, found, err := readWrappedMetaKey(ctx, backend, keyProvider)
	if err != nil || found || keyProvider == nil {
		return metaKey, found, err
	}
	return createWrappedMetaKey(ctx, backend, keyProvider)
}

func readWrappedMetaKey(ctx context.Context, backend objectstore.Backend, keyProvider aead.KeyProvider) ([aead.KeySize]byte, bool, error) {
	var metaKey [aead.KeySize]byte
	if keyProvider == nil {
		found := false
		for entry, listErr := range backend.ListObjects(ctx, "", MetaEncryptionKeyObjectKey) {
			if listErr != nil {
				return metaKey, false, fmt.Errorf("check meta encryption key %q: %w", MetaEncryptionKeyObjectKey, listErr)
			}
			if entry.Key == MetaEncryptionKeyObjectKey {
				found = true
				break
			}
		}
		if !found {
			return metaKey, false, nil
		}
	}

	var rawDocument bytes.Buffer
	_, err := backend.GetObject(ctx, "", MetaEncryptionKeyObjectKey, 0, 0, &rawDocument)
	if errors.Is(err, objectstore.ErrNotFound) {
		return metaKey, false, nil
	}
	if err != nil {
		return metaKey, false, fmt.Errorf("read meta encryption key %q: %w", MetaEncryptionKeyObjectKey, err)
	}

	decoder := json.NewDecoder(bytes.NewReader(rawDocument.Bytes()))
	decoder.DisallowUnknownFields()
	var document wrappedMetaKeyDocument
	if err := decoder.Decode(&document); err != nil {
		return metaKey, false, fmt.Errorf("parse meta encryption key %q: %w", MetaEncryptionKeyObjectKey, err)
	}
	if err := decoder.Decode(&struct{}{}); err != io.EOF {
		return metaKey, false, fmt.Errorf("parse meta encryption key %q: unexpected trailing content", MetaEncryptionKeyObjectKey)
	}
	if document.KEKID == "" || len(document.WrappedKey) == 0 {
		return metaKey, false, fmt.Errorf("meta encryption key %q has incomplete metadata", MetaEncryptionKeyObjectKey)
	}
	if keyProvider == nil {
		return metaKey, false, fmt.Errorf("meta stream is encrypted (kek_id=%q) but no KeyProvider is configured", document.KEKID)
	}
	unwrapped, err := keyProvider.Unwrap(document.KEKID, document.WrappedKey)
	if err != nil {
		return metaKey, false, fmt.Errorf("unwrap meta encryption key: %w", err)
	}
	defer clear(unwrapped)
	if len(unwrapped) != aead.KeySize {
		return metaKey, false, fmt.Errorf("unwrapped meta encryption key has length %d, want %d", len(unwrapped), aead.KeySize)
	}
	copy(metaKey[:], unwrapped)
	return metaKey, true, nil
}

func createWrappedMetaKey(ctx context.Context, backend objectstore.Backend, keyProvider aead.KeyProvider) ([aead.KeySize]byte, bool, error) {
	metaStreamPrefix := "streams/" + MetaStreamID.String() + "/"
	for entry, listErr := range backend.ListObjects(ctx, "", metaStreamPrefix) {
		if listErr != nil {
			return [aead.KeySize]byte{}, false, fmt.Errorf("check existing meta stream objects %q: %w", metaStreamPrefix, listErr)
		}
		if entry.Key != "" {
			return [aead.KeySize]byte{}, false, fmt.Errorf("refusing to initialize meta encryption over existing plaintext meta stream object %q", entry.Key)
		}
	}

	var metaKey [aead.KeySize]byte
	if _, err := rand.Read(metaKey[:]); err != nil {
		return [aead.KeySize]byte{}, false, fmt.Errorf("generate meta encryption key: %w", err)
	}
	kekID, wrappedKey, err := keyProvider.Wrap(metaKey[:])
	if err != nil {
		clear(metaKey[:])
		return [aead.KeySize]byte{}, false, fmt.Errorf("wrap meta encryption key: %w", err)
	}
	encoded, err := json.Marshal(wrappedMetaKeyDocument{KEKID: kekID, WrappedKey: wrappedKey})
	if err != nil {
		clear(metaKey[:])
		return [aead.KeySize]byte{}, false, fmt.Errorf("marshal meta encryption key: %w", err)
	}
	stream := blob.NewByteStreamFromBytes(encoded)
	defer errutil.CloseAndLog(stream, "meta encryption key stream")
	if _, err := backend.PutObject(ctx, "", MetaEncryptionKeyObjectKey, stream); err != nil {
		clear(metaKey[:])
		return [aead.KeySize]byte{}, false, fmt.Errorf("persist meta encryption key %q: %w", MetaEncryptionKeyObjectKey, err)
	}
	return metaKey, true, nil
}

type leaseKey struct {
	volumeID string
	name     string
}

// Controller implements pb.ObjectFSMetaServer backed by a shared meta SDS stream.
type Controller struct {
	pb.UnimplementedObjectFSMetaServer

	leaseLocksMu sync.Mutex
	leaseLocks   map[string]*sync.RWMutex

	snapshotMu           sync.Mutex
	lastSnapshotPosition uint64

	mu                    sync.Mutex
	stream                walclient.Stream
	backend               objectstore.Backend
	writer                *sds.Writer
	store                 *memtable.MemStore
	leaseTTL              time.Duration
	clock                 Clock
	starter               ControllerStarter
	disableWALHistoryTrim bool
	keyProvider           aead.KeyProvider
	metaKey               *metaKeyHolder
	controllers           map[string]VolumeControllerInfo
	leaseExpiries         map[leaseKey]time.Time
}

var _ pb.ObjectFSMetaServer = (*Controller)(nil)

// Close zeroes cached encryption key material held by the meta controller.
func (c *Controller) Close() {
	if c.metaKey != nil {
		c.metaKey.close()
	}
}

// New creates a Volume Meta Controller, restores the latest snapshot when configured,
// replays remaining meta stream records into MemStore, and rebuilds live in-memory lease expiries.
func New(ctx context.Context, config Config) (*Controller, error) {
	if config.Stream == nil {
		return nil, fmt.Errorf("meta controller requires a non-nil WAL stream")
	}
	streamID := config.StreamID
	if streamID == uuid.Nil {
		streamID = MetaStreamID
	}
	leaseTTL := config.LeaseTTL
	if leaseTTL <= 0 {
		leaseTTL = DefaultLeaseTTL
	}
	clock := config.Clock
	if clock == nil {
		clock = realClock{}
	}

	var metaKey *metaKeyHolder
	snapshotBackend := config.Backend
	if snapshotBackend != nil && config.MetaKey != nil {
		metaKey = &metaKeyHolder{key: *config.MetaKey}
		snapshotBackend = sds.NewEncryptedSnapshotBackend(snapshotBackend, metaSnapshotKeyID, metaKey.copyKey)
	}

	store, snapshotPosition, err := restoreLatestSnapshot(ctx, config.Stream, snapshotBackend, streamID)
	if err != nil {
		if metaKey != nil {
			metaKey.close()
		}
		return nil, err
	}
	writer, replayedSequence, err := replayAndInitWriter(ctx, config.Stream, store, snapshotPosition)
	if err != nil {
		if metaKey != nil {
			metaKey.close()
		}
		return nil, err
	}

	controller := &Controller{
		leaseLocks:            make(map[string]*sync.RWMutex),
		lastSnapshotPosition:  snapshotPosition,
		stream:                config.Stream,
		backend:               snapshotBackend,
		writer:                writer,
		store:                 store,
		leaseTTL:              leaseTTL,
		clock:                 clock,
		starter:               config.ControllerStarter,
		disableWALHistoryTrim: config.DisableWALHistoryTrim,
		keyProvider:           config.KeyProvider,
		metaKey:               metaKey,
		controllers:           make(map[string]VolumeControllerInfo),
		leaseExpiries:         make(map[leaseKey]time.Time),
	}

	startupExpiry := clock.Now().Add(leaseTTL)
	if leaseTable := store.Table(volumeLeaseTableName); leaseTable != nil {
		for _, row := range leaseTable.Rows() {
			lease := row.(*pb.VolumeLease)
			if lease.GetName() == CSIAttachLeaseName {
				continue
			}
			controller.leaseExpiries[leaseKey{volumeID: lease.GetVolumeId(), name: lease.GetName()}] = startupExpiry
		}
	}

	scoped.Log(ctx).Info("started volume meta controller",
		"stream", streamID,
		"snapshotPosition", snapshotPosition,
		"replayedSequence", replayedSequence,
		"volumes", store.Count(volumeInfoTableName),
		"assignments", store.Count(volumeAssignmentTableName),
		"activeLeases", len(controller.leaseExpiries),
	)
	return controller, nil
}

func restoreLatestSnapshot(ctx context.Context, stream walclient.Stream, backend objectstore.Backend, streamID uuid.UUID) (*memtable.MemStore, uint64, error) {
	localHead, witnessHead, _ := stream.Watermarks()
	maxSnapshotPosition := witnessHead
	if maxSnapshotPosition == 0 && stream.ReplicationLevel() < walclient.Witness {
		maxSnapshotPosition = localHead
	}
	if backend != nil && maxSnapshotPosition > 0 {
		snapshotKey, _, err := memtable.FindLatestSnapshot(ctx, backend, streamID.String(), maxSnapshotPosition)
		if err != nil && !errors.Is(err, memtable.ErrSnapshotNotFound) {
			return nil, 0, fmt.Errorf("find latest meta snapshot: %w", err)
		}
		if snapshotKey != "" {
			store, position, err := memtable.RestoreSnapshotKey(ctx, backend, streamID.String(), snapshotKey, "")
			if err != nil {
				return nil, 0, fmt.Errorf("restore meta snapshot %q: %w", snapshotKey, err)
			}
			return store, position, nil
		}
	}
	return memtable.New(memtable.WithStreamID(streamID.String())), 0, nil
}

// Snapshot publishes a MemStore snapshot to the configured object store backend
// and appends a SnapshotPointer record to the meta stream. It is a no-op when
// no backend is configured or no mutations have occurred since the last snapshot.
func (c *Controller) Snapshot(ctx context.Context) (string, uint64, error) {
	if err := c.checkLeadership(); err != nil {
		return "", 0, err
	}
	if c.backend == nil {
		return "", 0, nil
	}

	location, position, err := c.publishSnapshot(ctx)
	if err != nil || location == "" {
		return location, position, err
	}

	scoped.Log(ctx).Info("published meta snapshot",
		"stream", c.store.StreamID(),
		"location", location,
		"position", position,
	)
	if !c.disableWALHistoryTrim && position > 0 {
		if trimErr := c.stream.TrimHistory(ctx, position, position); trimErr != nil {
			scoped.Log(ctx).Error(trimErr, "failed to trim meta WAL stream history",
				"stream", c.store.StreamID(),
				"position", position,
			)
		}
	}
	return location, position, nil
}

func (c *Controller) publishSnapshot(ctx context.Context) (string, uint64, error) {
	c.snapshotMu.Lock()
	defer c.snapshotMu.Unlock()
	if err := c.checkLeadership(); err != nil {
		return "", 0, err
	}
	if c.store.Position() <= c.lastSnapshotPosition {
		return "", 0, nil
	}

	location, position, err := c.store.PublishSnapshot(ctx, c.backend)
	if err != nil {
		return "", 0, fmt.Errorf("publish meta snapshot: %w", err)
	}
	if err := c.checkLeadership(); err != nil {
		return "", 0, err
	}
	pointer := &sdsv1.SnapshotPointer{
		Position:  position,
		Format:    (&memtable.Factory{}).Format(),
		Location:  location,
		Name:      path.Base(location),
		CreatedAt: timestamppb.New(c.clock.Now().UTC()),
	}
	if _, err := c.writer.AppendSnapshotPointer(ctx, pointer); err != nil {
		return "", 0, c.writeError("appending meta snapshot pointer", err)
	}
	c.lastSnapshotPosition = position
	return location, position, nil
}

// LostLeadership reports whether this controller has been superseded as leader of the meta stream.
func (c *Controller) LostLeadership() bool {
	return c.stream.LostLeadership() != nil
}

func (c *Controller) checkLeadership() error {
	if lostError := c.stream.LostLeadership(); lostError != nil {
		return status.Errorf(codes.Unavailable, "meta controller lost leadership: %v", lostError)
	}
	return nil
}

func (c *Controller) writeError(action string, err error) error {
	if lostError := c.stream.LostLeadership(); lostError != nil {
		return status.Errorf(codes.Unavailable, "meta controller lost leadership while %s: %v", action, lostError)
	}
	if errors.Is(err, walclient.ErrNotLeader) {
		return status.Errorf(codes.Unavailable, "meta controller lost leadership while %s: %v", action, err)
	}
	return status.Errorf(codes.Internal, "%s: %v", action, err)
}

func replayAndInitWriter(ctx context.Context, stream walclient.Stream, store *memtable.MemStore, snapshotPosition uint64) (*sds.Writer, uint64, error) {
	registry := record.NewRegistry()
	if store.Registry() != nil {
		if err := registry.Import(store.Registry().Export()); err != nil {
			return nil, 0, fmt.Errorf("import restored meta registry: %w", err)
		}
	}
	changeReader := sds.NewChangeReader(record.WithDecoderRegistry(registry))
	_, witnessHead, _ := stream.Watermarks()
	highestSequence := snapshotPosition

	applyPayload := func(sequence uint64, payload []byte) error {
		if sequence <= highestSequence {
			return nil
		}
		changes, err := changeReader.Feed(sequence, payload)
		if err != nil {
			return fmt.Errorf("decode meta stream record at sequence %d: %w", sequence, err)
		}
		if err := store.ApplyBatch(ctx, changes); err != nil {
			return fmt.Errorf("apply meta stream changes at sequence %d: %w", sequence, err)
		}
		highestSequence = sequence
		return nil
	}

	if witnessHead > highestSequence {
		tailIterator, err := stream.Tail(ctx, highestSequence)
		if err != nil {
			return nil, 0, fmt.Errorf("tail meta stream: %w", err)
		}
		for sequence, payload := range tailIterator {
			if err := applyPayload(sequence, payload); err != nil {
				return nil, 0, err
			}
			if sequence >= witnessHead {
				break
			}
		}
		if highestSequence < witnessHead {
			return nil, 0, fmt.Errorf("meta stream replay reached sequence %d, expected witness head %d", highestSequence, witnessHead)
		}
	}
	for _, recoveredRecord := range stream.RecoveredRecords() {
		if err := applyPayload(recoveredRecord.StreamSeq, recoveredRecord.Payload); err != nil {
			return nil, 0, err
		}
	}
	changeReader.DiscardPending()

	durability := walclient.Witness
	if stream.ReplicationLevel() < walclient.Witness {
		durability = walclient.Local
	}
	writerOptions := []record.WriterOption{record.WithRegistry(changeReader.Registry())}
	if highestSequence > 0 {
		writerOptions = append(writerOptions, sds.WithStreamHeaderEmitted(true))
	}
	writer := sds.NewWriter(sds.NewWALAppender(stream, durability), writerOptions...)

	for _, registration := range []struct {
		message   proto.Message
		keyFields []int32
	}{
		{&pb.VolumeInfo{}, pb.VolumeInfoPrimaryKey.FieldNumbers()},
		{&pb.VolumeLease{}, pb.VolumeLeasePrimaryKey.FieldNumbers()},
		{&pb.VolumeAssignment{}, pb.VolumeAssignmentPrimaryKey.FieldNumbers()},
	} {
		if _, err := writer.RegisterType(registration.message, registration.keyFields...); err != nil {
			return nil, 0, fmt.Errorf("register meta table %s: %w", registration.message.ProtoReflect().Descriptor().FullName(), err)
		}
	}
	if err := store.SyncRegistry(ctx, writer.Registry()); err != nil {
		return nil, 0, fmt.Errorf("sync meta store registry: %w", err)
	}
	return writer, highestSequence, nil
}

// ValidateSnapshotPolicy validates that policy has a non-negative interval and
// tiers with a supported calendar period, non-negative multiple, and positive keep_count when set.
func ValidateSnapshotPolicy(policy *pb.SnapshotPolicy) error {
	if policy == nil {
		return nil
	}
	if interval := policy.GetInterval(); interval != nil {
		if err := interval.CheckValid(); err != nil {
			return fmt.Errorf("invalid interval: %w", err)
		}
		if interval.AsDuration() < 0 {
			return fmt.Errorf("interval must be non-negative, got %v", interval.AsDuration())
		}
	}
	for index, tier := range policy.GetTiers() {
		if tier == nil {
			return fmt.Errorf("tier %d must not be nil", index)
		}
		switch tier.GetPeriod() {
		case pb.SnapshotRetentionPeriod_HOURLY,
			pb.SnapshotRetentionPeriod_DAILY,
			pb.SnapshotRetentionPeriod_WEEKLY,
			pb.SnapshotRetentionPeriod_MONTHLY,
			pb.SnapshotRetentionPeriod_YEARLY:
		case pb.SnapshotRetentionPeriod_SNAPSHOT_RETENTION_PERIOD_UNSPECIFIED:
			return fmt.Errorf("tier %d period is required", index)
		default:
			return fmt.Errorf("tier %d unsupported period %v", index, tier.GetPeriod())
		}
		if tier.GetMultiple() < 0 {
			return fmt.Errorf("tier %d multiple must be non-negative, got %d", index, tier.GetMultiple())
		}
		if tier.KeepCount != nil && tier.GetKeepCount() <= 0 {
			return fmt.Errorf("tier %d keep_count must be positive when set, got %d", index, tier.GetKeepCount())
		}
	}
	return nil
}

// CreateVolume creates a volume record durably in the meta stream.
func (c *Controller) CreateVolume(ctx context.Context, request *pb.CreateVolumeRequest) (*pb.CreateVolumeResponse, error) {
	if err := c.checkLeadership(); err != nil {
		return nil, err
	}
	volumeID := request.GetVolumeId()
	if volumeID == "" {
		return nil, status.Error(codes.InvalidArgument, "volume_id is required")
	}
	streamID := request.GetStreamId()
	if streamID == "" {
		streamID = uuid.NewString()
	} else if _, err := uuid.Parse(streamID); err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "invalid stream_id %q: %v", streamID, err)
	}
	if err := ValidateSnapshotPolicy(request.GetSnapshotPolicy()); err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "invalid snapshot_policy: %v", err)
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.checkLeadership(); err != nil {
		return nil, err
	}

	if existing := getRow[*pb.VolumeInfo](c.store, volumeInfoTableName, pb.VolumeInfoKey(volumeID)); existing != nil {
		if existing.GetDeletedAt() != nil {
			return nil, status.Errorf(codes.FailedPrecondition, "volume %q was deleted", volumeID)
		}
		return nil, status.Errorf(codes.AlreadyExists, "volume %q already exists", volumeID)
	}

	// RPC-only Degraded is intentionally left nil and never persisted to the meta stream.
	volumeInfo := &pb.VolumeInfo{
		VolumeId:           volumeID,
		StreamId:           streamID,
		BlobDurability:     request.GetBlobDurability(),
		MetadataDurability: request.GetMetadataDurability(),
		WalDurability:      request.GetWalDurability(),
		ConsistencyMode:    request.GetConsistencyMode(),
		SnapshotPolicy:     proto.CloneOf(request.GetSnapshotPolicy()),
		CreatedAt:          timestamppb.New(c.clock.Now().UTC()),
	}
	if err := c.populateVolumeKeyLocked(volumeInfo); err != nil {
		return nil, status.Errorf(codes.Internal, "%v", err)
	}
	if err := c.persistRowLocked(ctx, volumeInfoTableName, pb.VolumeInfoKey(volumeID), volumeInfo, false); err != nil {
		return nil, c.writeError("persisting volume info", err)
	}
	return &pb.CreateVolumeResponse{Volume: proto.CloneOf(volumeInfo)}, nil
}

// UnwrapVolumeKey unwraps the per-volume root key (K_vol) from volumeInfo using keyProvider.
// Returns (zero, false, nil) when volumeInfo is unencrypted.
func UnwrapVolumeKey(keyProvider aead.KeyProvider, volumeInfo *pb.VolumeInfo) ([aead.KeySize]byte, bool, error) {
	var volumeKey [aead.KeySize]byte
	if volumeInfo == nil {
		return volumeKey, false, nil
	}
	wrapped := volumeInfo.GetWrappedVolumeKey()
	kekID := volumeInfo.GetKekId()
	if len(wrapped) == 0 && kekID == "" {
		return volumeKey, false, nil
	}
	if len(wrapped) == 0 || kekID == "" {
		return volumeKey, false, fmt.Errorf("volume %q has incomplete encryption metadata (kek_id=%q, wrapped_volume_key=%d bytes)",
			volumeInfo.GetVolumeId(), kekID, len(wrapped))
	}
	if keyProvider == nil {
		return volumeKey, false, fmt.Errorf("volume %q is encrypted (kek_id=%q) but no KeyProvider is configured",
			volumeInfo.GetVolumeId(), kekID)
	}
	raw, err := keyProvider.Unwrap(kekID, wrapped)
	if err != nil {
		return volumeKey, false, fmt.Errorf("unwrap volume key for %q: %w", volumeInfo.GetVolumeId(), err)
	}
	defer clear(raw)
	if len(raw) != aead.KeySize {
		return volumeKey, false, fmt.Errorf("unwrapped volume key for %q has length %d, want %d",
			volumeInfo.GetVolumeId(), len(raw), aead.KeySize)
	}
	copy(volumeKey[:], raw)
	return volumeKey, true, nil
}

func (c *Controller) populateVolumeKeyLocked(volumeInfo *pb.VolumeInfo) error {
	if c.keyProvider == nil || len(volumeInfo.GetWrappedVolumeKey()) > 0 {
		return nil
	}
	var volumeKey [aead.KeySize]byte
	defer clear(volumeKey[:])
	if _, err := rand.Read(volumeKey[:]); err != nil {
		return fmt.Errorf("generate volume key for %q: %w", volumeInfo.GetVolumeId(), err)
	}
	kekID, wrappedKey, err := c.keyProvider.Wrap(volumeKey[:])
	if err != nil {
		return fmt.Errorf("wrap volume key for %q: %w", volumeInfo.GetVolumeId(), err)
	}
	volumeInfo.KekId = kekID
	volumeInfo.WrappedVolumeKey = wrappedKey
	return nil
}

// GetVolume returns a volume record by ID, skipping deleted volumes unless include_deleted is set.
func (c *Controller) GetVolume(ctx context.Context, request *pb.GetVolumeRequest) (*pb.GetVolumeResponse, error) {
	if err := c.checkLeadership(); err != nil {
		return nil, err
	}
	if request.GetVolumeId() == "" {
		return nil, status.Error(codes.InvalidArgument, "volume_id is required")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.checkLeadership(); err != nil {
		return nil, err
	}

	volumeInfo := getRow[*pb.VolumeInfo](c.store, volumeInfoTableName, pb.VolumeInfoKey(request.GetVolumeId()))
	if volumeInfo == nil || (volumeInfo.GetDeletedAt() != nil && !request.GetIncludeDeleted()) {
		return nil, status.Errorf(codes.NotFound, "volume %q not found", request.GetVolumeId())
	}
	return &pb.GetVolumeResponse{Volume: proto.CloneOf(volumeInfo)}, nil
}

// ListVolumes returns all volume records, skipping deleted volumes unless include_deleted is set.
func (c *Controller) ListVolumes(ctx context.Context, request *pb.MetaListVolumesRequest) (*pb.MetaListVolumesResponse, error) {
	if err := c.checkLeadership(); err != nil {
		return nil, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.checkLeadership(); err != nil {
		return nil, err
	}

	var volumes []*pb.VolumeInfo
	if table := c.store.Table(volumeInfoTableName); table != nil {
		for _, row := range table.Rows() {
			volumeInfo := row.(*pb.VolumeInfo)
			if volumeInfo.GetDeletedAt() == nil || request.GetIncludeDeleted() {
				volumes = append(volumes, proto.CloneOf(volumeInfo))
			}
		}
	}
	return &pb.MetaListVolumesResponse{Volumes: volumes}, nil
}

// DeleteVolume durably marks a volume record with deleted_at.
func (c *Controller) DeleteVolume(ctx context.Context, request *pb.MetaDeleteVolumeRequest) (*pb.MetaDeleteVolumeResponse, error) {
	if err := c.checkLeadership(); err != nil {
		return nil, err
	}
	volumeID := request.GetVolumeId()
	if volumeID == "" {
		return nil, status.Error(codes.InvalidArgument, "volume_id is required")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.checkLeadership(); err != nil {
		return nil, err
	}

	existing := getRow[*pb.VolumeInfo](c.store, volumeInfoTableName, pb.VolumeInfoKey(volumeID))
	if existing == nil {
		return nil, status.Errorf(codes.NotFound, "volume %q not found", volumeID)
	}
	if existing.GetDeletedAt() != nil {
		return &pb.MetaDeleteVolumeResponse{}, nil
	}
	updated := proto.CloneOf(existing)
	updated.Degraded = nil
	updated.DeletedAt = timestamppb.New(c.clock.Now().UTC())
	if err := c.persistRowLocked(ctx, volumeInfoTableName, pb.VolumeInfoKey(volumeID), updated, true); err != nil {
		return nil, c.writeError("persisting volume deletion", err)
	}
	return &pb.MetaDeleteVolumeResponse{}, nil
}

// UpdateVolume reads or initializes the VolumeInfo for volumeID, runs mutate under c.mu,
// strips the RPC-only Degraded field, and durably persists the record when created or changed.
func (c *Controller) UpdateVolume(ctx context.Context, volumeID string, mutate func(*pb.VolumeInfo) (bool, error)) (*pb.VolumeInfo, error) {
	if err := c.checkLeadership(); err != nil {
		return nil, err
	}
	if volumeID == "" {
		return nil, status.Error(codes.InvalidArgument, "volume_id is required")
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.checkLeadership(); err != nil {
		return nil, err
	}

	existing := getRow[*pb.VolumeInfo](c.store, volumeInfoTableName, pb.VolumeInfoKey(volumeID))
	var volumeInfo *pb.VolumeInfo
	if existing != nil {
		volumeInfo = proto.CloneOf(existing)
	} else {
		volumeInfo = &pb.VolumeInfo{
			VolumeId:  volumeID,
			StreamId:  uuid.NewString(),
			CreatedAt: timestamppb.New(c.clock.Now().UTC()),
		}
	}

	changed := false
	if mutate != nil {
		var err error
		changed, err = mutate(volumeInfo)
		if err != nil {
			return nil, err
		}
	}
	if err := ValidateSnapshotPolicy(volumeInfo.GetSnapshotPolicy()); err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "invalid snapshot_policy: %v", err)
	}

	volumeInfo.VolumeId = volumeID
	volumeInfo.Degraded = nil
	if existing == nil {
		if err := c.populateVolumeKeyLocked(volumeInfo); err != nil {
			return nil, status.Errorf(codes.Internal, "%v", err)
		}
	}
	if existing == nil || changed {
		if err := c.persistRowLocked(ctx, volumeInfoTableName, pb.VolumeInfoKey(volumeID), volumeInfo, existing != nil); err != nil {
			return nil, c.writeError("persisting volume info", err)
		}
	}
	return proto.CloneOf(volumeInfo), nil
}

// RegisterVolumeController registers a live volume controller and its volume capacity.
func (c *Controller) RegisterVolumeController(ctx context.Context, request *pb.RegisterVolumeControllerRequest) (*pb.RegisterVolumeControllerResponse, error) {
	if err := c.checkLeadership(); err != nil {
		return nil, err
	}
	if request.GetControllerId() == "" || request.GetEndpoint() == "" {
		return nil, status.Error(codes.InvalidArgument, "controller_id and endpoint are required")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.checkLeadership(); err != nil {
		return nil, err
	}
	c.controllers[request.GetControllerId()] = VolumeControllerInfo{
		ControllerID: request.GetControllerId(),
		Endpoint:     request.GetEndpoint(),
		NodeID:       request.GetNodeId(),
		MaxVolumes:   max(int(request.GetMaxVolumes()), 1),
	}
	return &pb.RegisterVolumeControllerResponse{}, nil
}

// HasRegisteredControllers reports whether any volume controllers have registered.
func (c *Controller) HasRegisteredControllers() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.controllers) > 0
}

// ResolveVolume returns the volume info and its active controller assignment, assigning or
// starting a controller and picking a replication buddy if needed.
func (c *Controller) ResolveVolume(ctx context.Context, request *pb.ResolveVolumeRequest) (*pb.ResolveVolumeResponse, error) {
	if err := c.checkLeadership(); err != nil {
		return nil, err
	}
	volumeID := request.GetVolumeId()
	if volumeID == "" {
		return nil, status.Error(codes.InvalidArgument, "volume_id is required")
	}

	c.mu.Lock()
	if err := c.checkLeadership(); err != nil {
		c.mu.Unlock()
		return nil, err
	}
	volumeInfo, existing, live, err := c.lookupResolvableLocked(volumeID)
	if err != nil || live {
		c.mu.Unlock()
		if err != nil {
			return nil, err
		}
		return &pb.ResolveVolumeResponse{Volume: proto.CloneOf(volumeInfo), Assignment: proto.CloneOf(existing)}, nil
	}

	chosen, found := c.selectAvailableControllerLocked()
	if !found {
		starter := c.starter
		c.mu.Unlock()
		if starter == nil {
			return nil, status.Error(codes.ResourceExhausted, "no available volume controller and no controller starter configured")
		}
		started, startErr := starter.StartController(ctx, volumeID)
		if startErr != nil {
			return nil, status.Errorf(codes.Internal, "start volume controller: %v", startErr)
		}
		if started.ControllerID == "" || started.Endpoint == "" {
			return nil, status.Error(codes.Internal, "started volume controller missing controller_id or endpoint")
		}
		started.MaxVolumes = max(started.MaxVolumes, 1)

		c.mu.Lock()
		if err := c.checkLeadership(); err != nil {
			c.mu.Unlock()
			return nil, err
		}
		c.controllers[started.ControllerID] = started
		chosen = started
		volumeInfo, existing, live, err = c.lookupResolvableLocked(volumeID)
		if err != nil || live {
			c.mu.Unlock()
			if err != nil {
				return nil, err
			}
			return &pb.ResolveVolumeResponse{Volume: proto.CloneOf(volumeInfo), Assignment: proto.CloneOf(existing)}, nil
		}
	}
	defer c.mu.Unlock()

	assignment := &pb.VolumeAssignment{
		VolumeId:           volumeID,
		ControllerId:       chosen.ControllerID,
		ControllerEndpoint: chosen.Endpoint,
		ReplicationBuddies: c.selectReplicationBuddiesLocked(chosen),
		AssignedAt:         timestamppb.New(c.clock.Now().UTC()),
	}
	if err := c.persistRowLocked(ctx, volumeAssignmentTableName, pb.VolumeAssignmentKey(volumeID), assignment, existing != nil); err != nil {
		return nil, c.writeError("persisting volume assignment", err)
	}
	return &pb.ResolveVolumeResponse{Volume: proto.CloneOf(volumeInfo), Assignment: proto.CloneOf(assignment)}, nil
}

func (c *Controller) leaseLock(volumeID string) *sync.RWMutex {
	c.leaseLocksMu.Lock()
	defer c.leaseLocksMu.Unlock()
	lock, ok := c.leaseLocks[volumeID]
	if !ok {
		lock = &sync.RWMutex{}
		c.leaseLocks[volumeID] = lock
	}
	return lock
}

func leaseLostStatus(volumeID, presentedLeaseID, currentLeaseID, holderNodeID, message string) error {
	statusObject := status.New(codes.FailedPrecondition, message)
	statusWithDetails, err := statusObject.WithDetails(&pb.LeaseLost{
		VolumeId:         volumeID,
		PresentedLeaseId: presentedLeaseID,
		CurrentLeaseId:   currentLeaseID,
		HolderNodeId:     holderNodeID,
	})
	if err != nil {
		return status.Errorf(codes.Internal, "failed to attach LeaseLost detail to status: %v", err)
	}
	return statusWithDetails.Err()
}

// WithExclusiveLeaseCheck validates presentedLeaseID against the volume's exclusive lease
// while holding the volume's shared lease lock, then invokes action with that shared lock
// still held so no exclusive lease acquire/takeover or release can complete concurrently.
func (c *Controller) WithExclusiveLeaseCheck(ctx context.Context, volumeID, presentedLeaseID string, action func() error) error {
	if err := ctx.Err(); err != nil {
		return status.FromContextError(err).Err()
	}
	if err := c.checkLeadership(); err != nil {
		return err
	}
	if volumeID == "" {
		return status.Error(codes.InvalidArgument, "volume_id is required")
	}

	volumeLock := c.leaseLock(volumeID)
	volumeLock.RLock()
	defer volumeLock.RUnlock()

	c.mu.Lock()
	if err := c.checkLeadership(); err != nil {
		c.mu.Unlock()
		return err
	}
	existing := getRow[*pb.VolumeLease](c.store, volumeLeaseTableName, pb.VolumeLeaseKey(volumeID, ExclusiveLeaseName))
	if existing != nil {
		if presentedLeaseID != existing.GetLeaseId() {
			currentLeaseID := existing.GetLeaseId()
			holderNodeID := existing.GetHolderNodeId()
			c.mu.Unlock()
			return leaseLostStatus(volumeID, presentedLeaseID, currentLeaseID, holderNodeID,
				fmt.Sprintf("exclusive lease on volume %q is held by node %q with lease_id %q, got %q",
					volumeID, holderNodeID, currentLeaseID, presentedLeaseID))
		}
	} else if presentedLeaseID != "" {
		c.mu.Unlock()
		return leaseLostStatus(volumeID, presentedLeaseID, "", "",
			fmt.Sprintf("exclusive lease on volume %q is not active, got lease_id %q",
				volumeID, presentedLeaseID))
	}
	c.mu.Unlock()

	return action()
}

// AcquireLease acquires a named volume lease, generating and persisting a fresh opaque lease_id
// on initial acquire, re-acquire after release, or takeover after expiry. Re-acquire by the active
// holder extends TTL in memory while preserving its existing lease_id.
func (c *Controller) AcquireLease(ctx context.Context, request *pb.AcquireLeaseRequest) (*pb.AcquireLeaseResponse, error) {
	if err := c.checkLeadership(); err != nil {
		return nil, err
	}
	if err := validateLeaseIdentity(request.GetVolumeId(), request.GetName(), request.GetHolderNodeId(), request.GetHolderMountId()); err != nil {
		return nil, err
	}
	if request.GetName() == ExclusiveLeaseName {
		volumeLock := c.leaseLock(request.GetVolumeId())
		volumeLock.Lock()
		defer volumeLock.Unlock()
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.checkLeadership(); err != nil {
		return nil, err
	}

	key := leaseKey{volumeID: request.GetVolumeId(), name: request.GetName()}
	existing := getRow[*pb.VolumeLease](c.store, volumeLeaseTableName, pb.VolumeLeaseKey(key.volumeID, key.name))
	now := c.clock.Now()
	expiry := c.leaseExpiries[key]
	if existing != nil && now.Before(expiry) {
		if existing.GetHolderNodeId() == request.GetHolderNodeId() && existing.GetHolderMountId() == request.GetHolderMountId() {
			newExpiry := now.Add(c.leaseTTL)
			c.leaseExpiries[key] = newExpiry
			return &pb.AcquireLeaseResponse{Lease: cloneLeaseWithExpiry(existing, newExpiry)}, nil
		}
		return nil, status.Errorf(codes.Aborted, "lease %q on volume %q is held by node %q (mount %q) until %s",
			key.name, key.volumeID, existing.GetHolderNodeId(), existing.GetHolderMountId(), expiry.UTC().Format(time.RFC3339))
	}

	lease := &pb.VolumeLease{
		VolumeId:      key.volumeID,
		Name:          key.name,
		HolderNodeId:  request.GetHolderNodeId(),
		HolderMountId: request.GetHolderMountId(),
		LeaseId:       uuid.NewString(),
		AcquiredAt:    timestamppb.New(now.UTC()),
	}
	if err := c.persistRowLocked(ctx, volumeLeaseTableName, pb.VolumeLeaseKey(key.volumeID, key.name), lease, existing != nil); err != nil {
		return nil, c.writeError("persisting volume lease", err)
	}
	newExpiry := now.Add(c.leaseTTL)
	c.leaseExpiries[key] = newExpiry
	return &pb.AcquireLeaseResponse{Lease: cloneLeaseWithExpiry(lease, newExpiry)}, nil
}

// RenewLease extends an active lease in memory when held by the caller with the matching lease_id.
// Lease expiry only makes the volume acquirable by another holder; until another holder acquires or
// the holder releases the lease, the current holder may still extend it with the same lease_id.
func (c *Controller) RenewLease(ctx context.Context, request *pb.RenewLeaseRequest) (*pb.RenewLeaseResponse, error) {
	if err := c.checkLeadership(); err != nil {
		return nil, err
	}
	if err := validateLeaseIdentity(request.GetVolumeId(), request.GetName(), request.GetHolderNodeId(), request.GetHolderMountId()); err != nil {
		return nil, err
	}
	if request.GetLeaseId() == "" {
		return nil, status.Error(codes.InvalidArgument, "lease_id is required")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.checkLeadership(); err != nil {
		return nil, err
	}

	key := leaseKey{volumeID: request.GetVolumeId(), name: request.GetName()}
	existing := getRow[*pb.VolumeLease](c.store, volumeLeaseTableName, pb.VolumeLeaseKey(key.volumeID, key.name))
	now := c.clock.Now()
	if existing == nil {
		return nil, leaseLostStatus(key.volumeID, request.GetLeaseId(), "", "",
			fmt.Sprintf("lease %q on volume %q is not active", key.name, key.volumeID))
	}
	if existing.GetHolderNodeId() != request.GetHolderNodeId() || existing.GetHolderMountId() != request.GetHolderMountId() || existing.GetLeaseId() != request.GetLeaseId() {
		return nil, leaseLostStatus(key.volumeID, request.GetLeaseId(), existing.GetLeaseId(), existing.GetHolderNodeId(),
			fmt.Sprintf("lease %q on volume %q is held by node %q (mount %q) with lease_id %q",
				key.name, key.volumeID, existing.GetHolderNodeId(), existing.GetHolderMountId(), existing.GetLeaseId()))
	}
	newExpiry := now.Add(c.leaseTTL)
	c.leaseExpiries[key] = newExpiry
	return &pb.RenewLeaseResponse{Lease: cloneLeaseWithExpiry(existing, newExpiry)}, nil
}

// ReleaseLease durably deletes a lease row when held by the caller with the matching lease_id.
func (c *Controller) ReleaseLease(ctx context.Context, request *pb.ReleaseLeaseRequest) (*pb.ReleaseLeaseResponse, error) {
	if err := c.checkLeadership(); err != nil {
		return nil, err
	}
	if err := validateLeaseIdentity(request.GetVolumeId(), request.GetName(), request.GetHolderNodeId(), request.GetHolderMountId()); err != nil {
		return nil, err
	}
	if request.GetLeaseId() == "" {
		return nil, status.Error(codes.InvalidArgument, "lease_id is required")
	}
	if request.GetName() == ExclusiveLeaseName {
		volumeLock := c.leaseLock(request.GetVolumeId())
		volumeLock.Lock()
		defer volumeLock.Unlock()
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.checkLeadership(); err != nil {
		return nil, err
	}

	key := leaseKey{volumeID: request.GetVolumeId(), name: request.GetName()}
	leaseKeyBytes := pb.VolumeLeaseKey(key.volumeID, key.name)
	existing := getRow[*pb.VolumeLease](c.store, volumeLeaseTableName, leaseKeyBytes)
	if existing == nil {
		return nil, leaseLostStatus(key.volumeID, request.GetLeaseId(), "", "",
			fmt.Sprintf("lease %q on volume %q is not active", key.name, key.volumeID))
	}
	if existing.GetHolderNodeId() != request.GetHolderNodeId() || existing.GetHolderMountId() != request.GetHolderMountId() || existing.GetLeaseId() != request.GetLeaseId() {
		return nil, leaseLostStatus(key.volumeID, request.GetLeaseId(), existing.GetLeaseId(), existing.GetHolderNodeId(),
			fmt.Sprintf("lease %q on volume %q does not match holder or lease_id", key.name, key.volumeID))
	}
	sequence, err := c.writer.Delete(ctx, &pb.VolumeLease{VolumeId: key.volumeID, Name: key.name})
	if err != nil {
		return nil, c.writeError("deleting volume lease", err)
	}
	if err := c.store.Apply(sds.Change{Seq: sequence, TypeName: volumeLeaseTableName, Op: sds.OpDelete, Key: leaseKeyBytes}); err != nil {
		return nil, c.writeError("applying volume lease delete", err)
	}
	delete(c.leaseExpiries, key)
	return &pb.ReleaseLeaseResponse{}, nil
}

// GetLease returns the currently active lease, or an empty response if no live lease exists.
func (c *Controller) GetLease(ctx context.Context, request *pb.GetLeaseRequest) (*pb.GetLeaseResponse, error) {
	if err := c.checkLeadership(); err != nil {
		return nil, err
	}
	if request.GetVolumeId() == "" || request.GetName() == "" {
		return nil, status.Error(codes.InvalidArgument, "volume_id and name are required")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.checkLeadership(); err != nil {
		return nil, err
	}

	key := leaseKey{volumeID: request.GetVolumeId(), name: request.GetName()}
	existing := getRow[*pb.VolumeLease](c.store, volumeLeaseTableName, pb.VolumeLeaseKey(key.volumeID, key.name))
	expiry := c.leaseExpiries[key]
	if existing == nil || !c.clock.Now().Before(expiry) {
		return &pb.GetLeaseResponse{}, nil
	}
	return &pb.GetLeaseResponse{Lease: cloneLeaseWithExpiry(existing, expiry)}, nil
}

// AttachVolume records an exclusive CSI controller-side attachment of volumeID to nodeID.
// Attachments persist without TTL expiry until explicitly removed by DetachVolume.
// Re-attaching the same node is idempotent; attaching a different node while attached or
// while another node holds a live exclusive lease returns codes.FailedPrecondition.
func (c *Controller) AttachVolume(ctx context.Context, volumeID string, nodeID string) error {
	if err := c.checkLeadership(); err != nil {
		return err
	}
	if volumeID == "" || nodeID == "" {
		return status.Error(codes.InvalidArgument, "volume_id and node_id are required")
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.checkLeadership(); err != nil {
		return err
	}

	exclusiveKey := leaseKey{volumeID: volumeID, name: ExclusiveLeaseName}
	exclusiveLease := getRow[*pb.VolumeLease](c.store, volumeLeaseTableName, pb.VolumeLeaseKey(volumeID, ExclusiveLeaseName))
	if exclusiveLease != nil && exclusiveLease.GetHolderNodeId() != nodeID {
		if expiry := c.leaseExpiries[exclusiveKey]; c.clock.Now().Before(expiry) {
			return status.Errorf(codes.FailedPrecondition, "volume %q has active exclusive lease held by node %q until %s",
				volumeID, exclusiveLease.GetHolderNodeId(), expiry.UTC().Format(time.RFC3339))
		}
	}

	attachKeyBytes := pb.VolumeLeaseKey(volumeID, CSIAttachLeaseName)
	existing := getRow[*pb.VolumeLease](c.store, volumeLeaseTableName, attachKeyBytes)
	if existing != nil {
		if existing.GetHolderNodeId() == nodeID {
			return nil
		}
		return status.Errorf(codes.FailedPrecondition, "volume %q is already attached to node %q",
			volumeID, existing.GetHolderNodeId())
	}

	attachment := &pb.VolumeLease{
		VolumeId:      volumeID,
		Name:          CSIAttachLeaseName,
		HolderNodeId:  nodeID,
		HolderMountId: CSIAttachLeaseName,
		LeaseId:       uuid.NewString(),
		AcquiredAt:    timestamppb.New(c.clock.Now().UTC()),
	}
	if err := c.persistRowLocked(ctx, volumeLeaseTableName, attachKeyBytes, attachment, false); err != nil {
		return c.writeError("persisting volume attachment", err)
	}
	return nil
}

// DetachVolume idempotently deletes the CSI controller-side attachment row for volumeID.
// When nodeID is non-empty, only an attachment held by nodeID is removed.
func (c *Controller) DetachVolume(ctx context.Context, volumeID string, nodeID string) error {
	if err := c.checkLeadership(); err != nil {
		return err
	}
	if volumeID == "" {
		return status.Error(codes.InvalidArgument, "volume_id is required")
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.checkLeadership(); err != nil {
		return err
	}

	attachKeyBytes := pb.VolumeLeaseKey(volumeID, CSIAttachLeaseName)
	existing := getRow[*pb.VolumeLease](c.store, volumeLeaseTableName, attachKeyBytes)
	if existing == nil || (nodeID != "" && existing.GetHolderNodeId() != nodeID) {
		return nil
	}

	sequence, err := c.writer.Delete(ctx, &pb.VolumeLease{VolumeId: volumeID, Name: CSIAttachLeaseName})
	if err != nil {
		return c.writeError("deleting volume attachment", err)
	}
	if err := c.store.Apply(sds.Change{Seq: sequence, TypeName: volumeLeaseTableName, Op: sds.OpDelete, Key: attachKeyBytes}); err != nil {
		return c.writeError("applying volume attachment delete", err)
	}
	return nil
}

func (c *Controller) persistRowLocked(ctx context.Context, tableName string, key sds.Key, row proto.Message, exists bool) error {
	op, writeFunc := sds.OpCreate, c.writer.Create
	if exists {
		op, writeFunc = sds.OpUpdate, c.writer.Update
	}
	sequence, err := writeFunc(ctx, row)
	if err != nil {
		return err
	}
	return c.store.Apply(sds.Change{Seq: sequence, TypeName: tableName, Op: op, Key: key, Row: proto.CloneOf(row)})
}

func getRow[T proto.Message](store *memtable.MemStore, tableName string, key sds.Key) T {
	var zero T
	if table := store.Table(tableName); table != nil {
		if row, ok := table.Get(key); ok {
			return row.(T)
		}
	}
	return zero
}

func (c *Controller) lookupResolvableLocked(volumeID string) (*pb.VolumeInfo, *pb.VolumeAssignment, bool, error) {
	volumeInfo := getRow[*pb.VolumeInfo](c.store, volumeInfoTableName, pb.VolumeInfoKey(volumeID))
	if volumeInfo == nil || volumeInfo.GetDeletedAt() != nil {
		return nil, nil, false, status.Errorf(codes.NotFound, "volume %q not found", volumeID)
	}
	existing := getRow[*pb.VolumeAssignment](c.store, volumeAssignmentTableName, pb.VolumeAssignmentKey(volumeID))
	_, live := c.controllers[existing.GetControllerId()]
	return volumeInfo, existing, existing != nil && live, nil
}

func (c *Controller) selectAvailableControllerLocked() (VolumeControllerInfo, bool) {
	assignedCounts := make(map[string]int, len(c.controllers))
	if table := c.store.Table(volumeAssignmentTableName); table != nil {
		for _, row := range table.Rows() {
			assignment := row.(*pb.VolumeAssignment)
			if volumeInfo := getRow[*pb.VolumeInfo](c.store, volumeInfoTableName, pb.VolumeInfoKey(assignment.GetVolumeId())); volumeInfo != nil && volumeInfo.GetDeletedAt() == nil {
				assignedCounts[assignment.GetControllerId()]++
			}
		}
	}
	var best VolumeControllerInfo
	bestLoad := 0
	found := false
	for _, id := range slices.Sorted(maps.Keys(c.controllers)) {
		candidate := c.controllers[id]
		load := assignedCounts[id]
		if load < candidate.MaxVolumes && (!found || load < bestLoad) {
			best, bestLoad, found = candidate, load, true
		}
	}
	return best, found
}

func (c *Controller) selectReplicationBuddiesLocked(primary VolumeControllerInfo) []string {
	var fallback string
	for _, id := range slices.Sorted(maps.Keys(c.controllers)) {
		if id == primary.ControllerID {
			continue
		}
		candidate := c.controllers[id]
		if primary.NodeID != "" && candidate.NodeID != "" && candidate.NodeID != primary.NodeID {
			return []string{candidate.Endpoint}
		}
		if fallback == "" {
			fallback = candidate.Endpoint
		}
	}
	if fallback != "" {
		return []string{fallback}
	}
	return nil
}

func validateLeaseIdentity(volumeID string, name string, holderNodeID string, holderMountID string) error {
	if volumeID == "" || name == "" || holderNodeID == "" || holderMountID == "" {
		return status.Error(codes.InvalidArgument, "volume_id, name, holder_node_id, and holder_mount_id are required")
	}
	return nil
}

func cloneLeaseWithExpiry(lease *pb.VolumeLease, expiry time.Time) *pb.VolumeLease {
	cloned := proto.CloneOf(lease)
	cloned.LeaseExpiry = timestamppb.New(expiry.UTC())
	return cloned
}
