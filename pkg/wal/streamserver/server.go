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

package streamserver

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	pb "github.com/gke-labs/in-cluster-storage/pkg/api/wal/v1alpha1"
	"github.com/gke-labs/in-cluster-storage/pkg/errutil"
	"github.com/gke-labs/in-cluster-storage/pkg/grpcutil"
	"github.com/gke-labs/in-cluster-storage/pkg/lifecycle"
	"github.com/gke-labs/in-cluster-storage/pkg/objectfs/blob"
	"github.com/gke-labs/in-cluster-storage/pkg/objectstore"
	"github.com/gke-labs/in-cluster-storage/pkg/scoped"
	"github.com/gke-labs/in-cluster-storage/pkg/wal"
	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"
	otelcodes "go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	DefaultFlushInterval   = 60 * time.Second
	DefaultFlushBytes      = 64 * 1024 * 1024
	DefaultBatchDelay      = 5 * time.Millisecond
	DefaultBatchSize       = 1024 * 1024
	DefaultWriterLockGrace = 15 * time.Second

	defaultStartupRetryInitialBackoff = 1 * time.Second
	defaultStartupRetryMaxBackoff     = 15 * time.Second

	defaultFlushRetryInterval = 5 * time.Second

	readBackendSegmentsConcurrency = 16

	spanFlush                                = "wal.buffer.flush"
	spanStartupRecover                       = "wal.buffer.startup.recover"
	spanStartupLock                          = "wal.buffer.startup.lock"
	spanStartupListSegments                  = "wal.buffer.startup.list_segments"
	spanStartupDownloadSegments              = "wal.buffer.startup.download_segments"
	spanStartupScanLocalSegments             = "wal.buffer.startup.scan_local_segments"
	spanStartupStreamRecover                 = "wal.buffer.startup.stream_recover"
	spanStartupGCSegments                    = "wal.buffer.startup.gc_segments"
	attributeFlushRecords                    = "wal.flush.records"
	attributeFlushBytes                      = "wal.flush.bytes"
	attributeFlushTrigger                    = "wal.flush.trigger"
	attributeDownloadSegmentsDownloaded      = "wal.startup.download_segments.segments_downloaded"
	attributeDownloadSegmentsSkipped         = "wal.startup.download_segments.segments_skipped"
	attributeDownloadSegmentsBytesDownloaded = "wal.startup.download_segments.bytes_downloaded"
	attributeScanLocalFiles                  = "wal.startup.scan_local_segments.files"
	attributeScanLocalBytesRead              = "wal.startup.scan_local_segments.bytes_read"
	attributeScanLocalRecords                = "wal.startup.scan_local_segments.records"
	attributeGCSegmentsChecked               = "wal.startup.gc_segments.segments_checked"
	attributeGCSegmentsDeleted               = "wal.startup.gc_segments.segments_deleted"
)

type flushTrigger string

const (
	flushTriggerStartup       flushTrigger = "startup"
	flushTriggerShutdown      flushTrigger = "shutdown"
	flushTriggerSizeThreshold flushTrigger = "size_threshold"
	flushTriggerExplicit      flushTrigger = "explicit"
	flushTriggerPeriodic      flushTrigger = "periodic"
	flushTriggerRetry         flushTrigger = "retry"
)

// Clock provides time operations for Server.
type Clock interface {
	Now() time.Time
}

// realClock implements Clock using the standard time package.
type realClock struct{}

func (realClock) Now() time.Time {
	return time.Now()
}

// ServerConfig configures the WAL Buffer service.
type ServerConfig struct {
	Backend                   objectstore.Backend `options:"-"`
	DataDir                   string              `desc:"Local directory for caching WAL segments"`
	DataDirLockTimeout        time.Duration       `desc:"How long to wait for data directory lock before failing (0 fails immediately)"`
	FlushInterval             time.Duration       `desc:"Periodic flush interval to backend object storage"`
	FlushBytes                int64               `desc:"Unflushed bytes threshold to trigger S3 flush"`
	BatchMaxDelay             time.Duration       `desc:"Maximum delay for group commit batching"`
	BatchMaxSize              int64               `desc:"Maximum byte size for group commit batching"`
	StreamSealInterval        time.Duration       `options:"-"`
	StreamSealBytes           int64               `options:"-"`
	AcceptUnversionedSegments bool                `desc:"Accept unversioned WAL segments and streams for one-time upgrade"`
	NoFsync                   bool                `options:"-"`
	WriterLockGrace           time.Duration       `desc:"Grace period for stream writer lock reservation after holder disconnects"`
	Clock                     Clock               `options:"-"`
}

// InitDefaults sets default values for ServerConfig.
func (c *ServerConfig) InitDefaults() {
	c.DataDir = "/data"
	c.DataDirLockTimeout = 30 * time.Second
	c.FlushInterval = DefaultFlushInterval
	c.FlushBytes = DefaultFlushBytes
	c.BatchMaxDelay = DefaultBatchDelay
	c.BatchMaxSize = DefaultBatchSize
	c.WriterLockGrace = DefaultWriterLockGrace
}

type incomingItem struct {
	streamID  uuid.UUID
	streamSeq uint64
	payload   []byte
	// epoch is the writer epoch presented by the session that submitted this item.
	epoch uint64
	// sessionError, when non-nil, receives the first protocol error refusing an item from that session.
	sessionError *atomic.Pointer[error]
}

type streamState struct {
	// holderFile tracks the stream's writer lock holder file on disk.
	holderFile holderFile

	// mu guards all mutable fields below.
	mu sync.Mutex

	// cond coordinates waiters on stream watermark advances and state changes.
	cond *sync.Cond

	// witnessSeq is the highest sequence number committed to local storage for this stream. Guarded by mu.
	witnessSeq uint64

	// s3Seq is the highest sequence number flushed to object storage for this stream. Guarded by mu.
	s3Seq uint64

	// inFlight is the number of append requests currently queued or committing for this stream. Guarded by mu.
	inFlight int

	// ackNeeded indicates an acknowledgement must be sent to attached sessions even if watermarks have not advanced. Guarded by mu.
	ackNeeded bool

	// attachments is the number of active client sessions attached to this stream. Guarded by mu.
	attachments int

	// waiters is the number of goroutines currently waiting on cond. Guarded by mu.
	waiters int

	// epoch is the highest accepted writer epoch for this stream. Guarded by mu.
	epoch uint64

	// holder is the client ID holding the writer lock for this stream. Guarded by mu.
	holder string

	// holderSessions is the number of active sessions for holder attached to this stream. Guarded by mu.
	holderSessions int

	// lastSessionEnd records when the holder's last session ended. Guarded by mu.
	lastSessionEnd time.Time
}

// grantDecisionInputs holds the stream writer lock state evaluated by decideGrant.
type grantDecisionInputs struct {
	// holder is the clientID currently holding the stream writer lock.
	holder string

	// attachedSessions is the number of active sessions for holder attached to this stream.
	attachedSessions int

	// inFlight is the number of records currently queued or committing for this stream.
	inFlight int

	// lastSessionEnd records when the holder's last session ended.
	lastSessionEnd time.Time

	// gracePeriod is the duration the writer lock stays reserved for holder after disconnect.
	gracePeriod time.Duration
}

// grantDecision represents the outcome of evaluating a stream writer lock grant.
type grantDecision int

const (
	// grantDecisionLockGranted indicates that the writer lock is granted to the requester.
	grantDecisionLockGranted grantDecision = iota

	// grantDecisionRefusedLockAlreadyHeld indicates the lock is currently held by active sessions of another client.
	grantDecisionRefusedLockAlreadyHeld

	// grantDecisionRefusedRecordsInFlight indicates records of the previous holder are still queued or committing.
	grantDecisionRefusedRecordsInFlight

	// grantDecisionRefusedGracePeriod indicates the lock is reserved for its previous holder for the grace duration.
	grantDecisionRefusedGracePeriod
)

// decideGrant determines whether a fresh writer claim can be granted to
// requester. When refused, it returns the refusal decision and when the grant
// decision can next change by time alone.
func decideGrant(inputs grantDecisionInputs, requester string, now time.Time) (decision grantDecision, nextWake time.Time) {
	if inputs.holder == "" {
		return grantDecisionLockGranted, time.Time{}
	}
	if inputs.holder == requester {
		return grantDecisionLockGranted, time.Time{}
	}
	if inputs.attachedSessions != 0 {
		return grantDecisionRefusedLockAlreadyHeld, time.Time{}
	}
	if inputs.inFlight != 0 {
		return grantDecisionRefusedRecordsInFlight, time.Time{}
	}
	if inputs.gracePeriod > 0 && !inputs.lastSessionEnd.IsZero() && now.Before(inputs.lastSessionEnd.Add(inputs.gracePeriod)) {
		return grantDecisionRefusedGracePeriod, inputs.lastSessionEnd.Add(inputs.gracePeriod)
	}
	return grantDecisionLockGranted, time.Time{}
}

// nextWriterEpoch returns the next durable writer epoch for a fresh claim.
// When an epoch was previously persisted it increments monotonically; otherwise
// it seeds from now.UnixNano() so a wiped data directory cannot collide with
// epochs issued before the wipe.
func nextWriterEpoch(current uint64, now time.Time) uint64 {
	if current != 0 {
		return current + 1
	}
	if nanos := now.UnixNano(); nanos > 0 {
		return uint64(nanos)
	}
	return 1
}

// writerLockResendDelay is the retry delay advertised when a writer lock
// refusal does not have a known expiry time (lock held by another client
// or previous holder's records still in flight).
const writerLockResendDelay = 1 * time.Second

// grantDecisionStatus converts a refused grant decision to an Unavailable gRPC status
// carrying a resend detail and delay.
func grantDecisionStatus(decision grantDecision, remaining time.Duration) error {
	switch decision {
	case grantDecisionRefusedLockAlreadyHeld:
		return grpcutil.ResendStatus("stream writer lock is held by another client", writerLockResendDelay)
	case grantDecisionRefusedRecordsInFlight:
		return grpcutil.ResendStatus("stream writer lock is waiting for records of its previous holder to be committed", writerLockResendDelay)
	case grantDecisionRefusedGracePeriod:
		if remaining < 0 {
			remaining = 0
		}
		return grpcutil.ResendStatus(fmt.Sprintf("stream writer lock is reserved for its previous holder for %v", remaining), remaining)
	default:
		return status.Errorf(codes.Unavailable, "stream writer lock is unavailable")
	}
}

// newStreamState creates a new streamState initialized with watermarks.
func newStreamState(witnessSeq, s3Seq uint64) *streamState {
	st := &streamState{
		witnessSeq: witnessSeq,
		s3Seq:      s3Seq,
	}
	st.cond = sync.NewCond(&st.mu)
	return st
}

// raiseWatermarksLocked advances witnessSeq and s3Seq to uploadedTo if uploadedTo is higher.
// Requires streamState.mu to be held.
func (st *streamState) raiseWatermarksLocked(uploadedTo uint64) {
	if uploadedTo > st.witnessSeq {
		st.witnessSeq = uploadedTo
	}
	if uploadedTo > st.s3Seq {
		st.s3Seq = uploadedTo
	}
}

// notLeaderStatus creates a gRPC status error with code FailedPrecondition carrying pb.NotLeader details.
// Attaching the details must not fail silently.
func notLeaderStatus(streamID uuid.UUID, writerEpoch, acceptedEpoch uint64) error {
	statusObject := status.New(codes.FailedPrecondition, fmt.Sprintf("stream %s writer epoch %d does not match accepted epoch %d", streamID, writerEpoch, acceptedEpoch))
	statusWithDetails, err := statusObject.WithDetails(&pb.NotLeader{
		StreamId:      streamID[:],
		WriterEpoch:   writerEpoch,
		AcceptedEpoch: acceptedEpoch,
	})
	if err != nil {
		return status.Errorf(codes.Internal, "failed to attach NotLeader detail to status: %v", err)
	}
	return statusWithDetails.Err()
}

// Server implements the StreamServer gRPC service.
type Server struct {
	// UnimplementedStreamServerServer provides forward-compatible gRPC server stubs.
	pb.UnimplementedStreamServerServer

	// Immutable fields (never change after construction).

	// cfg holds the buffer server configuration options.
	cfg ServerConfig

	// writerLockGrace is the duration a writer lock stays reserved for its holder after disconnect.
	writerLockGrace time.Duration

	// clock provides time operations for lock grace periods.
	clock Clock

	// startedAt records when this server became ready to serve sessions.
	// A holder loaded from disk after a restart gets one grace period counted from startedAt.
	startedAt time.Time

	// holderStore persists and loads stream writer lock holders.
	holderStore writerLockStore

	// backend is the object storage backend used for flushing segments and stream discovery.
	backend objectstore.Backend

	// streamStore manages per-stream file storage, sealing, and object storage uploads.
	streamStore *StreamStore

	// localStore is the node-local append-only log segment store for micro-batched commits.
	localStore *wal.LogSegmentStore

	// dataDirectoryLock holds the exclusive advisory lock on cfg.DataDir.
	dataDirectoryLock *directoryLock

	// incomingChan buffers incoming append items from client sessions for group commit batching.
	incomingChan chan incomingItem

	// mu guards global log sequencing, flushed position tracking, and active stream state mappings.
	mu sync.RWMutex

	// lastPosition is the highest global position assigned to any committed log record. Guarded by mu.
	lastPosition uint64

	// lastFlushedPosition is the highest global position successfully flushed to object storage. Guarded by mu.
	lastFlushedPosition uint64

	// streams maps stream ID strings to active streamState instances. Guarded by mu.
	streams map[string]*streamState

	// tailMu guards tail wait channels registered by streaming readers.
	tailMu sync.RWMutex

	// tailWaiters tracks notification channels signaled when new records are committed. Guarded by tailMu.
	tailWaiters map[chan struct{}]struct{}

	// flushMu coordinates flushes of closed local segment files to object storage.
	flushMu sync.Mutex

	// flushCond coordinates goroutines waiting for an in-progress flush to complete.
	flushCond *sync.Cond

	// isFlushing indicates whether a flush to object storage is currently in progress. Guarded by flushMu.
	isFlushing bool

	// pendingUpload holds closed local segments awaiting upload to object storage in ascending position order. Guarded by flushMu.
	pendingUpload []wal.SegmentMeta

	// flushSeq is incremented on each successful flush. Guarded by flushMu.
	flushSeq uint64

	// Lifecycle and background worker coordination (self-synchronized; not guarded by a mutex).

	// flushRetry schedules a retry flush after a failed flush and is stopped on success.
	flushRetry *time.Timer

	// flushNotify wakes periodicFlushLoop when the active local segment size reaches cfg.FlushBytes.
	flushNotify chan struct{}

	// stopCtx is cancelled when Run exits cleanly or fail stops the server with a fatal error.
	stopCtx context.Context

	// stopCancel cancels stopCtx; a fatalError cause indicates an internal fatal stop.
	stopCancel context.CancelCauseFunc
}

var _ lifecycle.Runnable = (*Server)(nil)

// fatalError wraps an internal fatal error passed to stopCancel so Run and
// groupCommitLoop can distinguish a fatal stop from clean context cancellation.
type fatalError struct {
	err error
}

func (e fatalError) Error() string { return e.err.Error() }
func (e fatalError) Unwrap() error { return e.err }

// NewServer creates and initializes a new WAL buffer Server.
func NewServer(ctx context.Context, cfg ServerConfig) (server *Server, err error) {
	ctx, span := scoped.StartSpan(ctx, spanStartupRecover)
	defer scoped.EndSpan(span, &err)

	if cfg.Backend == nil {
		return nil, errors.New("backend cannot be nil")
	}
	if cfg.DataDir == "" {
		return nil, errors.New("DataDir is required")
	}
	if cfg.FlushInterval <= 0 {
		cfg.FlushInterval = DefaultFlushInterval
	}
	if cfg.FlushBytes <= 0 {
		cfg.FlushBytes = DefaultFlushBytes
	}
	if cfg.BatchMaxDelay <= 0 {
		cfg.BatchMaxDelay = DefaultBatchDelay
	}
	if cfg.BatchMaxSize <= 0 {
		cfg.BatchMaxSize = DefaultBatchSize
	}
	if cfg.StreamSealInterval <= 0 {
		cfg.StreamSealInterval = DefaultStreamSealInterval
	}
	if cfg.StreamSealBytes <= 0 {
		cfg.StreamSealBytes = DefaultStreamSealBytes
	}

	dataDirectoryLock, err := acquireDirectoryLock(ctx, cfg.DataDir, cfg.DataDirLockTimeout)
	if err != nil {
		return nil, err
	}
	defer func() {
		if dataDirectoryLock != nil {
			errutil.CloseAndLog(dataDirectoryLock, "directory lock")
		}
	}()

	if cfg.Clock == nil {
		cfg.Clock = realClock{}
	}

	holderStore := newDiskWriterLockStore(filepath.Join(cfg.DataDir, "writer-locks"))

	log := scoped.Log(ctx)
	dataDirectory := cfg.DataDir

	// 1. List backend segments with sizes, load coverage, and prune covered local files.
	listedSegments, lastFlushedPosition, err := listBackendSegments(ctx, cfg.Backend)
	if err != nil {
		return nil, fmt.Errorf("failed to list segments from backend: %w", err)
	}

	listedSet := make(map[string]struct{}, len(listedSegments))
	for _, segment := range listedSegments {
		listedSet[segment.key] = struct{}{}
	}

	streamStore := NewStreamStore(dataDirectory, cfg.Backend, cfg.StreamSealInterval, cfg.StreamSealBytes)
	if cfg.AcceptUnversionedSegments {
		streamStore.SetAcceptUnversioned(true)
	}

	minCoveredPosition, err := streamStore.LoadCoverage()
	if err != nil {
		return nil, fmt.Errorf("failed to load stream coverage: %w", err)
	}

	if minCoveredPosition > 0 {
		for _, segment := range listedSegments {
			if segment.lastPosition <= minCoveredPosition {
				streamStore.TrackCoveredSegment(segment.key)
			}
		}
	}

	segmentsDirectory := filepath.Join(dataDirectory, "segments")
	if err := deleteCoveredLocalSegments(segmentsDirectory, minCoveredPosition); err != nil {
		return nil, err
	}

	// 2. Download any uncovered listed segments that are missing locally or have a mismatched size.
	uncoveredListed, downloadedKeys, err := downloadMissingSegments(ctx, cfg.Backend, segmentsDirectory, listedSegments, minCoveredPosition)
	if err != nil {
		return nil, err
	}

	// 3. Scan local segments once, re-downloading any same-size corrupt copy of an uncovered listed segment once.
	var scanOptions []wal.ScanOption
	if cfg.AcceptUnversionedSegments {
		scanOptions = append(scanOptions, wal.WithAcceptUnversioned(true))
	}
	if cfg.NoFsync {
		scanOptions = append(scanOptions, wal.WithNoFsync(true))
	}
	repairClosed := func(name, path string) (bool, error) {
		segmentKey := SegmentsPrefix + name
		if _, isUncovered := uncoveredListed[segmentKey]; !isUncovered {
			return false, nil
		}
		if _, downloaded := downloadedKeys[segmentKey]; downloaded {
			return false, nil
		}
		log.Info("re-downloading corrupt local segment from backend", "segment", segmentKey, "path", path)
		if _, downloadErr := downloadSegmentToFile(ctx, cfg.Backend, segmentKey, path); downloadErr != nil {
			return false, downloadErr
		}
		return true, nil
	}
	localStore, scannedSegments, err := scanLocalSegments(ctx, segmentsDirectory, repairClosed, scanOptions)
	if err != nil {
		return nil, err
	}
	streamStore.SetLocalStore(localStore)

	var totalRecords int
	for _, scanned := range scannedSegments {
		totalRecords += len(scanned.Records)
	}
	var allRecords []*wal.LogRecord
	if totalRecords > 0 {
		allRecords = make([]*wal.LogRecord, 0, totalRecords)
	}

	witnessWatermarks := make(map[string]uint64)
	backendWatermarks := make(map[string]uint64)
	localMaxPosition := lastFlushedPosition
	var pendingUpload []wal.SegmentMeta

	for _, scanned := range scannedSegments {
		segmentKey := SegmentsPrefix + filepath.Base(scanned.Meta.Path)
		_, isListed := listedSet[segmentKey]
		if isListed {
			streamStore.TrackSegmentCoverage(segmentKey, scanned.Records)
		} else if scanned.Meta.LastSeq > lastFlushedPosition {
			pendingUpload = append(pendingUpload, scanned.Meta)
		}

		allRecords = append(allRecords, scanned.Records...)
		for _, record := range scanned.Records {
			streamID := record.StreamID.String()
			if record.StreamSeq > witnessWatermarks[streamID] {
				witnessWatermarks[streamID] = record.StreamSeq
			}
			if isListed && record.StreamSeq > backendWatermarks[streamID] {
				backendWatermarks[streamID] = record.StreamSeq
			}
			if record.Position > localMaxPosition {
				localMaxPosition = record.Position
			}
		}
	}

	for streamID, watermark := range witnessWatermarks {
		log.Info("recovered stream watermarks",
			"stream", streamID,
			"witnessSeq", watermark,
			"flushedSeq", backendWatermarks[streamID],
		)
	}

	if err := streamStore.Recover(ctx, allRecords); err != nil {
		log.Error(err, "stream store recovery failed")
	}

	nextPosition := localMaxPosition + 1
	log.Info("WAL buffer initialized",
		"nextPosition", nextPosition,
		"lastFlushedPosition", lastFlushedPosition,
		"localMaxPosition", localMaxPosition,
		"segments", len(listedSegments),
		"streams", len(witnessWatermarks),
	)

	stopCtx, stopCancel := context.WithCancelCause(context.Background())

	s := &Server{
		cfg:                 cfg,
		backend:             cfg.Backend,
		writerLockGrace:     cfg.WriterLockGrace,
		clock:               cfg.Clock,
		holderStore:         holderStore,
		lastPosition:        localMaxPosition,
		lastFlushedPosition: lastFlushedPosition,
		streams:             make(map[string]*streamState),
		streamStore:         streamStore,
		localStore:          localStore,
		pendingUpload:       pendingUpload,
		incomingChan:        make(chan incomingItem, 1024),
		tailWaiters:         make(map[chan struct{}]struct{}),
		flushRetry:          time.NewTimer(defaultFlushRetryInterval),
		flushNotify:         make(chan struct{}, 1),
		stopCtx:             stopCtx,
		stopCancel:          stopCancel,
	}
	s.flushRetry.Stop()
	s.flushCond = sync.NewCond(&s.flushMu)

	// Populate initial streams state
	for streamID, watermark := range witnessWatermarks {
		s.streams[streamID] = newStreamState(watermark, backendWatermarks[streamID])
	}
	s.streamStore.SetEvictHook(s.evictIdleStreams)

	// Flush the local-only tail before serving
	if len(pendingUpload) > 0 {
		if _, err := s.flushInternal(ctx, flushTriggerStartup); err != nil {
			log.Error(err, "failed to flush local-only tail during startup recovery")
		}
	}

	s.startupGCSegments(ctx)

	s.startedAt = s.clock.Now()

	s.dataDirectoryLock = dataDirectoryLock
	dataDirectoryLock = nil

	return s, nil
}

func deleteCoveredLocalSegments(segmentsDirectory string, minCoveredPosition uint64) error {
	if minCoveredPosition == 0 {
		return nil
	}
	entries, err := os.ReadDir(segmentsDirectory)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return fmt.Errorf("failed to read segments directory %s: %w", segmentsDirectory, err)
	}
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".wal") {
			continue
		}
		_, lastPosition, parseErr := wal.ParseSegmentPath(entry.Name())
		if parseErr != nil {
			continue
		}
		if lastPosition <= minCoveredPosition {
			segmentPath := filepath.Join(segmentsDirectory, entry.Name())
			if err := os.Remove(segmentPath); err != nil && !os.IsNotExist(err) {
				return fmt.Errorf("failed to delete covered local segment %s: %w", segmentPath, err)
			}
		}
	}
	return nil
}

type countingWriter struct {
	writer  io.Writer
	written int64
}

func (w *countingWriter) Write(data []byte) (int, error) {
	written, err := w.writer.Write(data)
	w.written += int64(written)
	return written, err
}

func downloadSegmentToFile(ctx context.Context, backend objectstore.Backend, segmentKey, localPath string) (bytesWritten int64, err error) {
	file, err := os.OpenFile(localPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0644)
	if err != nil {
		return 0, fmt.Errorf("failed to open local segment file %s for download: %w", localPath, err)
	}
	defer errutil.CloseWithErr(file, &err)

	counting := &countingWriter{writer: file}
	if _, getErr := backend.GetObject(ctx, "", segmentKey, 0, 0, counting); getErr != nil {
		return counting.written, fmt.Errorf("failed to download segment %s: %w", segmentKey, getErr)
	}
	return counting.written, nil
}

func downloadMissingSegments(
	ctx context.Context,
	backend objectstore.Backend,
	segmentsDirectory string,
	listedSegments []backendSegment,
	minCoveredPosition uint64,
) (uncoveredListed map[string]backendSegment, downloadedKeys map[string]struct{}, err error) {
	ctx, span := scoped.StartSpan(ctx, spanStartupDownloadSegments)
	var segmentsDownloaded atomic.Int64
	var segmentsSkipped int64
	var bytesDownloaded atomic.Int64
	defer func() {
		span.SetAttributes(
			attribute.Int64(attributeDownloadSegmentsDownloaded, segmentsDownloaded.Load()),
			attribute.Int64(attributeDownloadSegmentsSkipped, segmentsSkipped),
			attribute.Int64(attributeDownloadSegmentsBytesDownloaded, bytesDownloaded.Load()),
		)
		scoped.EndSpan(span, &err)
	}()

	uncoveredListed = make(map[string]backendSegment)
	var segmentsToDownload []backendSegment
	for _, segment := range listedSegments {
		if minCoveredPosition > 0 && segment.lastPosition <= minCoveredPosition {
			segmentsSkipped++
			continue
		}
		uncoveredListed[segment.key] = segment
		localPath := filepath.Join(segmentsDirectory, filepath.Base(segment.key))
		info, statErr := os.Stat(localPath)
		if statErr == nil && info.Size() == segment.size {
			segmentsSkipped++
			continue
		}
		if statErr != nil && !os.IsNotExist(statErr) {
			return nil, nil, fmt.Errorf("failed to stat local segment %s: %w", localPath, statErr)
		}
		segmentsToDownload = append(segmentsToDownload, segment)
	}

	downloadedKeys = make(map[string]struct{}, len(segmentsToDownload))
	if len(segmentsToDownload) == 0 {
		return uncoveredListed, downloadedKeys, nil
	}

	if err := os.MkdirAll(segmentsDirectory, 0755); err != nil {
		return nil, nil, fmt.Errorf("failed to create segments directory %s: %w", segmentsDirectory, err)
	}

	group, groupContext := errgroup.WithContext(ctx)
	group.SetLimit(readBackendSegmentsConcurrency)
	var cancelErr error

	for _, segment := range segmentsToDownload {
		if err := groupContext.Err(); err != nil {
			cancelErr = fmt.Errorf("failed to download segment %s: %w", segment.key, err)
			break
		}
		localPath := filepath.Join(segmentsDirectory, filepath.Base(segment.key))
		group.Go(func() error {
			if err := groupContext.Err(); err != nil {
				return fmt.Errorf("failed to download segment %s: %w", segment.key, err)
			}
			written, downloadErr := downloadSegmentToFile(groupContext, backend, segment.key, localPath)
			bytesDownloaded.Add(written)
			if downloadErr != nil {
				return downloadErr
			}
			segmentsDownloaded.Add(1)
			return nil
		})
	}

	if waitErr := group.Wait(); waitErr != nil {
		return nil, nil, waitErr
	}
	if cancelErr != nil {
		return nil, nil, cancelErr
	}

	for _, segment := range segmentsToDownload {
		downloadedKeys[segment.key] = struct{}{}
	}
	return uncoveredListed, downloadedKeys, nil
}

func scanLocalSegments(
	ctx context.Context,
	segmentsDirectory string,
	repairClosed func(name, path string) (bool, error),
	scanOptions []wal.ScanOption,
) (localStore *wal.LogSegmentStore, scannedSegments []wal.ScannedLogSegment, err error) {
	_, span := scoped.StartSpan(ctx, spanStartupScanLocalSegments)
	var filesScanned int64
	var bytesRead int64
	var recordCount int64
	defer func() {
		span.SetAttributes(
			attribute.Int64(attributeScanLocalFiles, filesScanned),
			attribute.Int64(attributeScanLocalBytesRead, bytesRead),
			attribute.Int64(attributeScanLocalRecords, recordCount),
		)
		scoped.EndSpan(span, &err)
	}()

	localStore, scannedSegments, err = wal.OpenLogSegmentStore(segmentsDirectory, repairClosed, scanOptions...)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to initialize local segment store: %w", err)
	}
	files, scannedBytes := localStore.ScanStats()
	filesScanned = int64(files)
	bytesRead = scannedBytes
	for _, scanned := range scannedSegments {
		recordCount += int64(len(scanned.Records))
	}

	return localStore, scannedSegments, nil
}

// NewServerWithRetry calls NewServer, retrying with exponential back-off (1s doubling to 15s)
// while the error is objectstore.ErrUnavailable, until initialization succeeds or ctx ends.
// Any other error is returned immediately.
func NewServerWithRetry(ctx context.Context, config ServerConfig) (*Server, error) {
	return newServerWithRetry(ctx, config, defaultStartupRetryInitialBackoff, defaultStartupRetryMaxBackoff)
}

// newServerWithRetry retries NewServer on objectstore.ErrUnavailable with exponential back-off
// from initialBackoff up to maxBackoff until startup succeeds or ctx is cancelled.
func newServerWithRetry(ctx context.Context, config ServerConfig, initialBackoff, maxBackoff time.Duration) (*Server, error) {
	backoff := initialBackoff
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		server, err := NewServer(ctx, config)
		if err == nil || !errors.Is(err, objectstore.ErrUnavailable) {
			return server, err
		}
		scoped.Log(ctx).Error(err, "object store unavailable during WAL buffer startup; retrying", "backoff", backoff)
		timer := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, ctx.Err()
		case <-timer.C:
		}
		backoff = min(backoff*2, maxBackoff)
	}
}

// fail stops the server with a fatal error so Run returns err after stopping
// background loops and releasing local resources. Only the first error wins.
func (s *Server) fail(err error) {
	if err == nil {
		return
	}
	s.stopCancel(fatalError{err: err})
}

func (s *Server) broadcastStreams() {
	s.mu.RLock()
	for _, st := range s.streams {
		st.mu.Lock()
		st.cond.Broadcast()
		st.mu.Unlock()
	}
	s.mu.RUnlock()
}

// runSessions is added last to the loop group so reverse-order stop signals
// active RPC handlers and wakes waiters before groupCommit drains.
func (s *Server) runSessions(ctx context.Context, loops *lifecycle.Group) error {
	select {
	case <-ctx.Done():
	case <-s.stopCtx.Done():
	}
	defer s.broadcastStreams()
	if loopErr := loops.Err(); loopErr != nil {
		s.fail(loopErr)
		return nil
	}
	s.stopCancel(nil)
	var fatal fatalError
	if errors.As(context.Cause(s.stopCtx), &fatal) {
		return fatal.err
	}
	return nil
}

// Run implements lifecycle.Runnable. It runs the server's background loops
// until ctx is cancelled (clean stop: drains buffered commits, flushes to
// permanent storage, and releases local resources) or fail(err) stops the server
// with a fatal error (returns that error after stopping loops and releasing
// local resources).
func (s *Server) Run(ctx context.Context) error {
	runCtx := trace.ContextWithSpanContext(ctx, trace.SpanContext{})

	var loops lifecycle.Group
	loops.Add("streamStore", s.streamStore)
	loops.Add("periodicFlush", lifecycle.RunnableFunc(s.periodicFlushLoop))
	loops.Add("groupCommit", lifecycle.RunnableFunc(s.groupCommitLoop))
	loops.Add("sessions", lifecycle.RunnableFunc(func(ctx context.Context) error {
		return s.runSessions(ctx, &loops)
	}))

	errs := []error{loops.Run(runCtx)}
	if errs[0] == nil {
		flushCtx, cancelFlush := context.WithTimeout(context.WithoutCancel(runCtx), 10*time.Second)
		_, flushErr := s.flushInternal(flushCtx, flushTriggerShutdown)
		cancelFlush()
		errs = append(errs, flushErr, s.streamStore.flushPending())
	}

	if s.localStore != nil {
		if err := s.localStore.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	if s.dataDirectoryLock != nil {
		if err := s.dataDirectoryLock.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// LastPosition returns current lastPosition assigned by this buffer server.
func (s *Server) LastPosition() uint64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.lastPosition
}

// LastFlushedPosition returns the latest position flushed to permanent storage.
func (s *Server) LastFlushedPosition() uint64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.lastFlushedPosition
}

// StreamCount returns the current number of streams tracked in s.streams.
func (s *Server) StreamCount() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.streams)
}

func (s *Server) evictIdleStreams(ctx context.Context) {
	type streamEntry struct {
		id    string
		state *streamState
	}

	s.mu.RLock()
	entries := make([]streamEntry, 0, len(s.streams))
	for streamIDString, state := range s.streams {
		entries = append(entries, streamEntry{id: streamIDString, state: state})
	}
	s.mu.RUnlock()

	for _, entry := range entries {
		s.evictOrExpireStream(ctx, entry.id, entry.state)
	}
}

// evictOrExpireStream forgets an expired writer-lock holder and evicts stream state if idle.
// It acquires state.holderFile.mu with TryLock (returning immediately if holder file I/O is
// already in progress so eviction never blocks attach or Server.Close), preserving the lock
// order holderFile.mu -> Server.mu -> streamState.mu. When the holder has expired, it clears
// the holder in the writer-lock file on disk (keeping its recorded epoch intact) before clearing
// state.holder and state.lastSessionEnd in memory. If clearing fails, the error is logged,
// memory is left unchanged, and the stream state stays in s.streams so a later pass retries.
func (s *Server) evictOrExpireStream(ctx context.Context, streamIDString string, state *streamState) {
	if !state.holderFile.mu.TryLock() {
		return
	}
	defer state.holderFile.mu.Unlock()

	streamID, err := uuid.Parse(streamIDString)
	if err != nil {
		scoped.Log(ctx).Error(err, "failed to parse stream ID during idle stream eviction", "stream", streamIDString)
		return
	}

	s.mu.Lock()
	if s.streams[streamIDString] != state {
		s.mu.Unlock()
		return
	}

	state.mu.Lock()
	now := s.clock.Now()
	inGrace := state.holder != "" && s.writerLockGrace > 0 && !state.lastSessionEnd.IsZero() && now.Before(state.lastSessionEnd.Add(s.writerLockGrace))
	expired := state.holder != "" && state.holderSessions == 0 && state.inFlight == 0 && !inGrace
	if expired {
		// Unlock Server.mu and streamState.mu for file I/O; holderFile.mu stays held so
		// no session can attach to this stream and this state cannot be evicted meanwhile.
		state.mu.Unlock()
		s.mu.Unlock()

		if err := state.holderFile.clearLocked(s.holderStore, streamID); err != nil {
			scoped.Log(ctx).Error(err, "failed to clear expired stream writer lock holder", "stream", streamID)
			return
		}

		s.mu.Lock()
		state.mu.Lock()
		state.holder = ""
		state.lastSessionEnd = time.Time{}
		inGrace = false
	}

	// The state must not be evicted if the holder file's last save failed or still names a
	// holder: that knowledge lives only in memory, so the state must outlive it.
	active := state.attachments > 0 || state.waiters > 0 || state.inFlight > 0 || inGrace || state.holderFile.saveFailed || state.holderFile.contents.holder != ""
	witnessSeq := state.witnessSeq
	s3Seq := state.s3Seq
	state.mu.Unlock()

	if !active && (s.streamStore == nil || s.streamStore.canEvictStream(streamID, witnessSeq, s3Seq)) {
		delete(s.streams, streamIDString)
	}
	s.mu.Unlock()
}

// getOrCreateStreamLocked finds or creates the stream state for streamID in s.streams.
// A new state is initialized with the discovered uploadedTo watermark.
// Requires s.mu to be held. Returns the streamState unlocked without modifying its fields.
func (s *Server) getOrCreateStreamLocked(streamID uuid.UUID, uploadedTo uint64) *streamState {
	streamKey := streamID.String()
	state, exists := s.streams[streamKey]
	if !exists {
		state = newStreamState(uploadedTo, uploadedTo)
		s.streams[streamKey] = state
	}
	return state
}

// objectStoreUnavailableResendDelay is the delay advertised to a caller whose
// stream could not be listed because the object store is unavailable.
const objectStoreUnavailableResendDelay = 1 * time.Second

// streamListingStatus converts a failure to load a stream's sealed files into
// a gRPC status. An unavailable object store asks the caller to send the call
// again; the stream is not treated as empty. Details stay in the log.
func streamListingStatus(ctx context.Context, streamID uuid.UUID, err error) error {
	scoped.Log(ctx).Error(err, "failed to load sealed files for stream", "stream", streamID)
	if errors.Is(err, objectstore.ErrUnavailable) {
		return grpcutil.ResendStatus("object store unavailable", objectStoreUnavailableResendDelay)
	}
	return status.Error(codes.Internal, "failed to load stream state")
}

// ensureStream discovers the stream's sealed files and ensures its state in
// s.streams has watermarks at least as high as the discovered remote state.
// It fails if the stream has never been listed in this process and the listing fails.
func (s *Server) ensureStream(ctx context.Context, streamID uuid.UUID) error {
	var uploadedTo uint64
	if s.streamStore != nil {
		var err error
		uploadedTo, err = s.streamStore.EnsureDiscovered(ctx, streamID)
		if err != nil {
			return streamListingStatus(ctx, streamID, err)
		}
	}

	s.mu.Lock()
	state := s.getOrCreateStreamLocked(streamID, uploadedTo)
	state.mu.Lock()
	state.raiseWatermarksLocked(uploadedTo)
	state.mu.Unlock()
	s.mu.Unlock()

	return nil
}

// attachSession attaches an Append session to its stream state after enforcing
// the stream's writer-lock and server-issued epoch protocol.
//
// Remote discovery (EnsureDiscovered) performs backend I/O and must happen before
// acquiring s.mu.
//
// When requestedEpoch is 0 (a fresh writer claim), the lock/grace rules
// (decideGrant) govern admission; on grant, the stream's durable epoch advances
// (incrementing the persisted epoch or seeding from the clock when none was
// persisted), {epoch, holder} is persisted before acknowledging, and any older
// attached sessions are superseded via streamState.cond.Broadcast.
//
// When requestedEpoch is non-zero (confirmation of an existing handle's epoch),
// the presented epoch is checked against the stream's persisted epoch before
// decideGrant so a replaced writer is immediately refused with NotLeader even while
// the new writer is attached. Matching confirmations do not advance the epoch or
// wait on grace checks.
//
// Lock order: holderFile.mu, then Server.mu, then streamState.mu.
func (s *Server) attachSession(ctx context.Context, streamID uuid.UUID, requestedEpoch uint64, clientID string) (retState *streamState, retWitnessSeq uint64, retS3Seq uint64, retEpoch uint64, retErr error) {
	if clientID == "" {
		return nil, 0, 0, 0, status.Errorf(codes.InvalidArgument, "client_id must be non-empty")
	}

	var uploadedTo uint64
	if s.streamStore != nil {
		var err error
		uploadedTo, err = s.streamStore.EnsureDiscovered(ctx, streamID)
		if err != nil {
			return nil, 0, 0, 0, streamListingStatus(ctx, streamID, err)
		}
	}

	s.mu.Lock()
	state := s.getOrCreateStreamLocked(streamID, uploadedTo)

	state.mu.Lock()
	// raiseWatermarksLocked runs before the epoch check because uploadedTo comes
	// from what EnsureDiscovered found in object storage for the stream, not from
	// the connecting writer. It only moves the watermarks up, so applying it even
	// for a session that is then refused as not the leader changes nothing a stale writer
	// controls. A refused session must not change anything else.
	state.raiseWatermarksLocked(uploadedTo)
	state.attachments++
	state.mu.Unlock()
	s.mu.Unlock()

	defer func() {
		if retErr != nil {
			state.mu.Lock()
			state.attachments--
			state.mu.Unlock()
		}
	}()

	state.holderFile.mu.Lock()
	defer state.holderFile.mu.Unlock()

	recorded, firstLoad, err := state.holderFile.loadLocked(s.holderStore, streamID)
	if err != nil {
		scoped.Log(ctx).Error(err, "failed to load stream writer lock holder", "stream", streamID)
		return nil, 0, 0, 0, status.Errorf(codes.Internal, "failed to load stream writer lock holder")
	}

	s.mu.Lock()
	state.mu.Lock()

	if firstLoad {
		state.epoch = recorded.epoch
		if recorded.holder != "" {
			state.holder = recorded.holder
			state.holderSessions = 0
			state.lastSessionEnd = s.startedAt
		}
	}

	select {
	case <-ctx.Done():
		state.mu.Unlock()
		s.mu.Unlock()
		return nil, 0, 0, 0, ctx.Err()
	case <-s.stopCtx.Done():
		state.mu.Unlock()
		s.mu.Unlock()
		return nil, 0, 0, 0, status.Errorf(codes.Unavailable, "server shutting down")
	default:
	}

	var issuedEpoch uint64
	isClaim := requestedEpoch == 0
	if isClaim {
		inputs := grantDecisionInputs{
			holder:           state.holder,
			attachedSessions: state.holderSessions,
			inFlight:         state.inFlight,
			lastSessionEnd:   state.lastSessionEnd,
			gracePeriod:      s.writerLockGrace,
		}
		now := s.clock.Now()
		decision, nextWake := decideGrant(inputs, clientID, now)
		if decision != grantDecisionLockGranted {
			state.mu.Unlock()
			s.mu.Unlock()
			var remaining time.Duration
			if !nextWake.IsZero() {
				remaining = nextWake.Sub(now)
				if remaining < 0 {
					remaining = 0
				}
			}
			return nil, 0, 0, 0, grantDecisionStatus(decision, remaining)
		}
		issuedEpoch = nextWriterEpoch(state.epoch, now)
	} else {
		if requestedEpoch != state.epoch {
			acceptedEpoch := state.epoch
			state.mu.Unlock()
			s.mu.Unlock()
			return nil, 0, 0, 0, notLeaderStatus(streamID, requestedEpoch, acceptedEpoch)
		}
		issuedEpoch = state.epoch
	}

	record := writerLockRecord{
		epoch:  issuedEpoch,
		holder: clientID,
	}
	if state.holderFile.needsSaveLocked(record) {
		// Unlock Server.mu and streamState.mu to perform file I/O.
		// No re-checks are needed after the save: every attaching session of
		// this stream is waiting on holderFile.mu, so no session attaches and
		// the epoch cannot change.
		state.mu.Unlock()
		s.mu.Unlock()

		if err := state.holderFile.saveLocked(s.holderStore, streamID, record); err != nil {
			scoped.Log(ctx).Error(err, "failed to save stream writer lock holder", "stream", streamID)
			return nil, 0, 0, 0, status.Errorf(codes.Unavailable, "failed to save stream writer lock holder")
		}

		s.mu.Lock()
		state.mu.Lock()
	}

	if isClaim {
		state.epoch = issuedEpoch
		state.holder = clientID
		state.holderSessions = 1
		state.lastSessionEnd = time.Time{}
		state.cond.Broadcast()
	} else {
		if state.holder == clientID {
			state.holderSessions++
		} else {
			state.holder = clientID
			state.holderSessions = 1
		}
		state.lastSessionEnd = time.Time{}
	}
	witnessSeq, s3Seq := state.witnessSeq, state.s3Seq
	state.mu.Unlock()
	s.mu.Unlock()
	return state, witnessSeq, s3Seq, issuedEpoch, nil
}

// detachSession detaches an Append session from its stream state.
//
// released reports whether the session ended cleanly (the client half-closed the
// stream, all in-flight records were committed, and Append returned nil). Only a
// clean end-of-stream path sets released to true to release the writer lock
// immediately, clearing the holder in memory and in the writer-lock file on disk
// (while preserving its recorded epoch) so the release survives idle eviction and
// server restarts. Any other termination (context cancellation, severed connection,
// server shutdown, lost leadership, or commit errors) leaves released false so the lock
// remains reserved for the previous holder for the grace period. Only sessions
// belonging to the stream's current epoch update holder state.
//
// Lock order: holderFile.mu, then Server.mu, then streamState.mu.
// Taking holderFile.mu here cannot deadlock against an attach in progress:
// attachSession takes the same locks in the same order and never waits for a
// session to end.
func (s *Server) detachSession(ctx context.Context, streamID uuid.UUID, state *streamState, sessionEpoch uint64, clientID string, released bool) {
	if released {
		state.holderFile.mu.Lock()
		defer state.holderFile.mu.Unlock()
	}

	var clearHolder bool
	state.mu.Lock()
	state.attachments--
	if state.epoch == sessionEpoch && state.holder == clientID && state.holderSessions > 0 {
		state.holderSessions--
		if state.holderSessions == 0 {
			if released {
				state.holder = ""
				state.lastSessionEnd = time.Time{}
				clearHolder = true
			} else {
				state.lastSessionEnd = s.clock.Now()
			}
		}
	}
	state.mu.Unlock()

	if clearHolder {
		if err := state.holderFile.clearLocked(s.holderStore, streamID); err != nil {
			scoped.Log(ctx).Error(err, "failed to clear stream writer lock holder", "stream", streamID)
		}
	}
}

type appendServerWithContext struct {
	pb.StreamServer_AppendServer
	ctx context.Context
}

func (s *appendServerWithContext) Context() context.Context {
	return s.ctx
}

// Append handles the bidirectional client append stream.
func (s *Server) Append(stream pb.StreamServer_AppendServer) error {
	ctx, cancel := context.WithCancel(stream.Context())
	defer cancel()

	// 1. First message MUST be Hello
	firstReq, err := stream.Recv()
	if err != nil {
		return err
	}
	hello := firstReq.GetHello()
	if hello == nil {
		return status.Errorf(codes.InvalidArgument, "first message must be Hello")
	}

	if len(hello.StreamId) != 16 {
		return status.Errorf(codes.InvalidArgument, "stream_id must be exactly 16 bytes")
	}
	if len(hello.GetClientId()) == 0 {
		return status.Errorf(codes.InvalidArgument, "client_id must be non-empty")
	}
	var streamID uuid.UUID
	copy(streamID[:], hello.StreamId)
	requestedEpoch := hello.GetEpoch()
	clientID := string(hello.GetClientId())

	logger := scoped.Log(ctx).WithValues("stream", streamID.String())
	ctx = scoped.WithLog(ctx, logger)

	st, witnessSeq, s3Seq, sessionEpoch, err := s.attachSession(ctx, streamID, requestedEpoch, clientID)
	if err != nil {
		return err
	}

	logger = logger.WithValues("epoch", sessionEpoch)
	ctx = scoped.WithLog(ctx, logger)
	stream = &appendServerWithContext{
		StreamServer_AppendServer: stream,
		ctx:                       ctx,
	}

	var released bool
	defer func() {
		s.detachSession(ctx, streamID, st, sessionEpoch, clientID, released)
	}()

	scoped.Log(ctx).Info("WAL buffer: Hello received", "witnessWatermark", witnessSeq, "s3Watermark", s3Seq)

	// Deduped / single sender channel to prevent concurrent stream.Send calls
	outCh := make(chan *pb.AppendResponse, 64)
	sendErrCh := make(chan error, 1)

	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case <-s.stopCtx.Done():
				return
			case resp, ok := <-outCh:
				if !ok {
					return
				}
				if err := stream.Send(resp); err != nil {
					select {
					case sendErrCh <- err:
					default:
					}
					return
				}
			}
		}
	}()

	// Send initial HelloAck
	select {
	case outCh <- &pb.AppendResponse{
		Msg: &pb.AppendResponse_HelloAck{
			HelloAck: &pb.HelloAck{
				WitnessAckedStreamSeq: witnessSeq,
				S3AckedStreamSeq:      s3Seq,
				Epoch:                 sessionEpoch,
			},
		},
	}:
	case <-ctx.Done():
		return ctx.Err()
	case <-s.stopCtx.Done():
		return status.Errorf(codes.Unavailable, "server shutting down")
	}

	// Wake the condition variable on context cancellation or stream return so it can exit.
	stopCtxWatcher := context.AfterFunc(ctx, func() {
		st.mu.Lock()
		st.cond.Broadcast()
		st.mu.Unlock()
	})
	defer stopCtxWatcher()
	// Defers run LIFO: cancelling ctx here, while the watcher is still registered,
	// guarantees the watcher's function starts; stopCtxWatcher cannot recall a
	// function that has started; and the forwarder checks ctx.Done() under the stream
	// lock before each wait, so it cannot miss the wake-up.
	defer cancel()

	// Forward watermark acks (witness and S3) to outCh
	var sessionError atomic.Pointer[error]
	forwarderErrChan := make(chan error, 1)
	go func() {
		lastAckedWitness := witnessSeq
		lastAckedS3 := s3Seq
		for {
			st.mu.Lock()
			for st.witnessSeq <= lastAckedWitness && st.s3Seq <= lastAckedS3 && !st.ackNeeded && sessionEpoch >= st.epoch && sessionError.Load() == nil {
				select {
				case <-ctx.Done():
					st.mu.Unlock()
					return
				case <-s.stopCtx.Done():
					st.mu.Unlock()
					return
				default:
				}
				st.waiters++
				st.cond.Wait()
				st.waiters--
			}

			if sessionEpoch < st.epoch {
				acceptedEpoch := st.epoch
				st.mu.Unlock()
				select {
				case forwarderErrChan <- notLeaderStatus(streamID, sessionEpoch, acceptedEpoch):
				default:
				}
				return
			}

			if rejectedError := sessionError.Load(); rejectedError != nil {
				st.mu.Unlock()
				select {
				case forwarderErrChan <- *rejectedError:
				default:
				}
				return
			}

			currentWitness := st.witnessSeq
			currentS3 := st.s3Seq
			lastAckedWitness = currentWitness
			lastAckedS3 = currentS3
			st.ackNeeded = false
			st.mu.Unlock()

			select {
			case <-ctx.Done():
				return
			case <-s.stopCtx.Done():
				return
			case outCh <- &pb.AppendResponse{
				Msg: &pb.AppendResponse_Ack{
					Ack: &pb.Ack{
						WitnessAckedStreamSeq: currentWitness,
						S3AckedStreamSeq:      currentS3,
					},
				},
			}:
			}
		}
	}()

	type receiveResult struct {
		request *pb.AppendRequest
		err     error
	}

	// This receive goroutine exists solely so the handler can return Internal
	// promptly when a commit fails while the client is idle waiting for
	// acknowledgements, because gRPC provides no server-side mechanism to
	// interrupt stream.Recv().
	receiveChan := make(chan receiveResult)
	go func() {
		for {
			request, err := stream.Recv()
			select {
			case receiveChan <- receiveResult{request: request, err: err}:
				if err != nil {
					return
				}
			case <-ctx.Done():
				return
			case <-s.stopCtx.Done():
				return
			}
		}
	}()

	decInFlight := func() {
		st.mu.Lock()
		st.inFlight--
		st.cond.Broadcast()
		st.mu.Unlock()
	}

	// Read loop for AppendRequest records
	for {
		var result receiveResult
		select {
		case result = <-receiveChan:
		case <-ctx.Done():
			return ctx.Err()
		case <-s.stopCtx.Done():
			return status.Errorf(codes.Unavailable, "server shutting down")
		case err := <-forwarderErrChan:
			return err
		case err := <-sendErrCh:
			return err
		}

		if result.err != nil {
			if errors.Is(result.err, io.EOF) {
				st.mu.Lock()
				for st.inFlight > 0 && sessionEpoch >= st.epoch && sessionError.Load() == nil {
					select {
					case <-ctx.Done():
						st.mu.Unlock()
						return ctx.Err()
					case <-s.stopCtx.Done():
						st.mu.Unlock()
						return status.Errorf(codes.Unavailable, "server shutting down")
					case err := <-sendErrCh:
						st.mu.Unlock()
						return err
					default:
					}
					st.cond.Wait()
				}
				if sessionEpoch < st.epoch {
					acceptedEpoch := st.epoch
					st.mu.Unlock()
					return notLeaderStatus(streamID, sessionEpoch, acceptedEpoch)
				}
				if rejectedError := sessionError.Load(); rejectedError != nil {
					st.mu.Unlock()
					return *rejectedError
				}
				st.mu.Unlock()
				released = true
				return nil
			}
			return result.err
		}

		pbRec := result.request.GetRecord()
		if pbRec == nil {
			continue
		}
		if pbRec.StreamSeq == 0 {
			return status.Errorf(codes.InvalidArgument, "stream_seq must be at least 1")
		}

		st.mu.Lock()

		if sessionEpoch < st.epoch {
			acceptedEpoch := st.epoch
			st.mu.Unlock()
			return notLeaderStatus(streamID, sessionEpoch, acceptedEpoch)
		}

		// Idempotency: duplicate records at or below witness watermark trigger an Ack from the forwarder
		if pbRec.StreamSeq <= st.witnessSeq {
			st.ackNeeded = true
			st.cond.Broadcast()
			st.mu.Unlock()
			continue
		}

		// Backpressure: wait while inFlight >= 1024
		for st.inFlight >= 1024 {
			select {
			case <-ctx.Done():
				st.mu.Unlock()
				return ctx.Err()
			case <-s.stopCtx.Done():
				st.mu.Unlock()
				return status.Errorf(codes.Unavailable, "server shutting down")
			case err := <-forwarderErrChan:
				st.mu.Unlock()
				return err
			case err := <-sendErrCh:
				st.mu.Unlock()
				return err
			default:
			}
			st.cond.Wait()
		}

		st.inFlight++
		st.mu.Unlock()

		select {
		case s.incomingChan <- incomingItem{
			streamID:     streamID,
			streamSeq:    pbRec.StreamSeq,
			payload:      pbRec.Payload,
			epoch:        sessionEpoch,
			sessionError: &sessionError,
		}:
		case <-ctx.Done():
			decInFlight()
			return ctx.Err()
		case <-s.stopCtx.Done():
			decInFlight()
			return status.Errorf(codes.Unavailable, "server shutting down")
		case err := <-forwarderErrChan:
			decInFlight()
			return err
		case err := <-sendErrCh:
			decInFlight()
			return err
		}
	}
}

func (s *Server) groupCommitLoop(ctx context.Context) error {
	ticker := time.NewTicker(s.cfg.BatchMaxDelay)
	defer ticker.Stop()

	var batch []incomingItem
	var batchBytes int64

	commitBatch := func() {
		if len(batch) == 0 {
			return
		}
		s.commitItems(ctx, batch)
		batch = nil
		batchBytes = 0
	}

	for {
		select {
		case <-ctx.Done():
			var fatal fatalError
			if !errors.As(context.Cause(s.stopCtx), &fatal) {
				commitBatch()
			}
			return nil
		case item := <-s.incomingChan:
			itemBytes := int64(wal.LogHeaderSize + len(item.payload))
			batch = append(batch, item)
			batchBytes += itemBytes

			if batchBytes >= s.cfg.BatchMaxSize {
				commitBatch()
			}
		case <-ticker.C:
			commitBatch()
		}
	}
}

func sequenceGapStatus(streamID uuid.UUID, expectedSequence, actualSequence uint64) error {
	return status.Errorf(codes.InvalidArgument, "stream %s sequence gap: expected %d, got %d", streamID, expectedSequence, actualSequence)
}

// batchRejection records a protocol error for a session whose record left a sequence gap.
type batchRejection struct {
	streamID     uuid.UUID
	sessionError *atomic.Pointer[error]
	err          error
}

// batchStream tracks per-stream planning and progress within a single commit batch.
type batchStream struct {
	// count is the total number of items submitted for this stream in the batch (including duplicates and refused gaps).
	count int
	// firstSeq is the stream sequence of the first record accepted in this batch.
	firstSeq uint64
	// lastSeq is the stream sequence of the last record accepted in this batch.
	lastSeq uint64
	// accepted is the highest sequence accepted for the stream so far in this batch, starting from the witness watermark.
	accepted uint64
	// written indicates whether any record of this stream was accepted in this batch.
	written bool
	// hadDuplicate indicates whether any duplicate record (at or below accepted) was dropped for this stream in this batch.
	hadDuplicate bool
}

// batchPlan holds the per-stream planning state and the log records to be written for a commit batch.
type batchPlan struct {
	// streams maps stream ID strings to their per-stream batch planning state.
	streams map[string]*batchStream
	// records contains the contiguous, deduplicated log records to append to storage.
	records []*wal.LogRecord
	// rejections records protocol errors for sessions that left a sequence gap.
	rejections []batchRejection
}

func (p *batchPlan) isRejected(sessionError *atomic.Pointer[error]) bool {
	for _, rejection := range p.rejections {
		if rejection.sessionError == sessionError {
			return true
		}
	}
	return false
}

// planBatchLocked builds the per-stream batch planning state and constructs contiguous,
// deduplicated log records. It must be called with s.mu held. planBatchLocked assigns log
// positions (it advances s.lastPosition) and creates the stream state in s.streams if missing.
// Records at or below accepted are dropped as duplicates; a record above accepted+1 is refused
// along with any subsequent records from that session.
func (s *Server) planBatchLocked(items []incomingItem) *batchPlan {
	plan := &batchPlan{
		streams: make(map[string]*batchStream),
	}

	for _, item := range items {
		streamID := item.streamID.String()
		stream := plan.streams[streamID]
		if stream == nil {
			streamState := s.streams[streamID]
			if streamState == nil {
				streamState = newStreamState(0, 0)
				s.streams[streamID] = streamState
			}
			streamState.mu.Lock()
			witnessSeq := streamState.witnessSeq
			streamState.mu.Unlock()

			stream = &batchStream{
				accepted: witnessSeq,
			}
			plan.streams[streamID] = stream
		}
		stream.count++

		if item.sessionError != nil && (item.sessionError.Load() != nil || plan.isRejected(item.sessionError)) {
			continue
		}

		if item.streamSeq <= stream.accepted {
			stream.hadDuplicate = true
			continue
		}

		expectedSequence := stream.accepted + 1
		if item.streamSeq != expectedSequence {
			plan.rejections = append(plan.rejections, batchRejection{
				streamID:     item.streamID,
				sessionError: item.sessionError,
				err:          sequenceGapStatus(item.streamID, expectedSequence, item.streamSeq),
			})
			continue
		}

		stream.accepted = item.streamSeq
		if !stream.written {
			stream.firstSeq = item.streamSeq
			stream.written = true
		}
		stream.lastSeq = item.streamSeq

		s.lastPosition++
		record := &wal.LogRecord{
			Position:  s.lastPosition,
			StreamID:  item.streamID,
			StreamSeq: item.streamSeq,
			Payload:   item.payload,
		}
		record.CRC32C = record.ComputeCRC32C()
		plan.records = append(plan.records, record)
	}

	return plan
}

// applyBatchLocked updates the per-stream state after writing records.
// It must be called with s.mu held. It publishes any per-session gap rejections before
// broadcasting, advances witnessSeq to lastSeq if records were written, sets ackNeeded if
// a stream had only duplicate records, decrements inFlight by count, broadcasts on the
// stream condition variable, and logs accepted records.
func (s *Server) applyBatchLocked(ctx context.Context, plan *batchPlan) {
	for _, rejection := range plan.rejections {
		if rejection.sessionError != nil {
			rejection.sessionError.CompareAndSwap(nil, &rejection.err)
		}
		scoped.Log(ctx).Info("WAL buffer: refused out-of-sequence record",
			"stream", rejection.streamID.String(), "err", rejection.err)
	}

	for streamID, stream := range plan.streams {
		streamState := s.streams[streamID]
		streamState.mu.Lock()
		if stream.written && stream.lastSeq > streamState.witnessSeq {
			streamState.witnessSeq = stream.lastSeq
		}
		if !stream.written && stream.hadDuplicate {
			streamState.ackNeeded = true
		}
		streamState.inFlight -= stream.count
		if streamState.inFlight < 0 {
			// A negative inFlight count indicates counter imbalance.
			scoped.Log(ctx).Error(nil, "WAL buffer: negative inFlight count after committing items",
				"stream", streamID, "inFlight", streamState.inFlight, "items", stream.count)
		}
		streamState.cond.Broadcast()
		witnessSeq := streamState.witnessSeq
		streamState.mu.Unlock()

		if stream.written {
			scoped.Log(ctx).Info("WAL buffer: accepted records",
				"stream", streamID,
				"records", stream.count,
				"firstSeq", stream.firstSeq,
				"lastSeq", stream.lastSeq,
				"witnessWatermark", witnessSeq,
			)
		}
	}
}

func (s *Server) commitItems(ctx context.Context, items []incomingItem) {
	if len(items) == 0 {
		return
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	var fatal fatalError
	if errors.As(context.Cause(s.stopCtx), &fatal) {
		return
	}

	// We check the writer epoch again at commit under s.mu and discard
	// in-flight records from superseded sessions whose epoch is lower than
	// the stream's highest accepted epoch.
	//
	// Why nothing can slip between:
	// s.mu is held across the entirety of commitItems and is also held
	// during the Hello handshake when validating and updating st.epoch.
	// Therefore, batch commit and epoch acceptance are mutually exclusive.
	// Any in-flight record already queued by an earlier session was either
	// fully committed before the higher epoch was accepted, or st.epoch
	// was updated first, in which case this check discards the record before
	// it can be appended to localStore or advance st.witnessSeq. Thus, no
	// record from a superseded session is ever committed after the new
	// session's HelloAck, and the new session will never receive an
	// acknowledgement for a record it did not send.
	var validItems []incomingItem
	for _, item := range items {
		streamKey := item.streamID.String()
		stream := s.streams[streamKey]
		var acceptedEpoch uint64
		if stream != nil {
			stream.mu.Lock()
			acceptedEpoch = stream.epoch
			stream.mu.Unlock()
		}
		if item.epoch < acceptedEpoch {
			if stream != nil {
				stream.mu.Lock()
				stream.inFlight--
				stream.cond.Broadcast()
				stream.mu.Unlock()
			}
			scoped.Log(ctx).Info("WAL buffer: discarded in-flight record from superseded session",
				"stream", streamKey, "recordEpoch", item.epoch, "acceptedEpoch", acceptedEpoch, "streamSeq", item.streamSeq)
			// The discarded item is dropped without sending a per-record error.
			// The session that submitted it learns it lost leadership at session level:
			// the Hello handshake that accepted the higher epoch broadcast the
			// stream's condition, causing the superseded session's forwarder to
			// terminate the session with the NotLeader status. If the stream state
			// was evicted, no session remains attached.
			// Asserted by TestAppend_InFlightRecordFromSupersededSessionDiscarded.
			continue
		}
		validItems = append(validItems, item)
	}

	if len(validItems) == 0 {
		return
	}
	items = validItems

	// De-duplicate replayed in-flight records and require contiguous sequences:
	// accept a record only if its sequence is accepted+1 (starting at the
	// stream's witness watermark).
	plan := s.planBatchLocked(items)

	// 1. Write batch to local log segment store and fsync
	if err := s.localStore.AppendBatch(plan.records); err != nil {
		scoped.Log(ctx).Error(err, "failed writing batch to local log segment store; stopping server")
		s.fail(err)
		return
	}

	s.streamStore.AppendRecords(plan.records)

	// 2. Check size threshold and notify tail waiters
	triggerFlush := s.localStore.ActiveSize() >= s.cfg.FlushBytes

	s.tailMu.Lock()
	for waiter := range s.tailWaiters {
		select {
		case waiter <- struct{}{}:
		default:
		}
	}
	s.tailMu.Unlock()

	// 3. Update stream witness watermarks, decrement inFlight, and broadcast
	s.applyBatchLocked(ctx, plan)

	if triggerFlush {
		select {
		case s.flushNotify <- struct{}{}:
		default:
		}
	}
}

// Flush RPC forces an S3 flush and returns once the segment is durable.
func (s *Server) Flush(ctx context.Context, req *pb.FlushRequest) (*pb.FlushResponse, error) {
	return s.flushInternal(ctx, flushTriggerExplicit)
}

// periodicFlushLoop flushes buffered WAL segments on the configured interval,
// on size-threshold notifications, and retries after defaultFlushRetryInterval
// whenever a flush fails. s.flushRetry is created stopped, reset on flush
// failure, and stopped on flush success, so a healthy server only wakes on the
// periodic ticker or size threshold.
func (s *Server) periodicFlushLoop(ctx context.Context) error {
	ticker := time.NewTicker(s.cfg.FlushInterval)
	defer ticker.Stop()
	defer s.flushRetry.Stop()

	runFlush := func(trigger flushTrigger) {
		flushCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		defer cancel()
		if _, err := s.flushInternal(flushCtx, trigger); err != nil {
			scoped.Log(flushCtx).Error(err, "background flush failed", "trigger", string(trigger))
		}
	}

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-s.flushNotify:
			runFlush(flushTriggerSizeThreshold)
		case <-s.flushRetry.C:
			runFlush(flushTriggerRetry)
		case <-ticker.C:
			runFlush(flushTriggerPeriodic)
		}
	}
}

func (s *Server) flushInternal(ctx context.Context, trigger flushTrigger) (*pb.FlushResponse, error) {
	s.flushMu.Lock()
	for {
		if s.isFlushing {
			s.flushCond.Wait()
			continue
		}

		if len(s.pendingUpload) == 0 {
			rolled, err := s.localStore.Roll()
			if err != nil {
				s.flushRetry.Reset(defaultFlushRetryInterval)
				s.flushMu.Unlock()
				return nil, err
			}
			if rolled == nil {
				s.flushMu.Unlock()
				s.mu.RLock()
				resp := &pb.FlushResponse{
					LastPosition: s.lastPosition,
				}
				s.mu.RUnlock()
				return resp, nil
			}
			s.pendingUpload = append(s.pendingUpload, *rolled)
		}

		seg := s.pendingUpload[0]
		s.isFlushing = true
		s.flushMu.Unlock()

		err := s.doFlush(ctx, seg, trigger)

		s.flushMu.Lock()
		s.isFlushing = false
		if err == nil {
			s.pendingUpload = s.pendingUpload[1:]
			s.flushSeq++
			if len(s.pendingUpload) == 0 {
				s.flushRetry.Stop()
			}
		} else {
			s.flushRetry.Reset(defaultFlushRetryInterval)
		}
		s.flushCond.Broadcast()

		if err != nil {
			s.flushMu.Unlock()
			return nil, err
		}

		// Check if additional closed segments remain or new records arrived while doFlush was executing
		if len(s.pendingUpload) == 0 && s.localStore.ActiveSize() == 0 {
			s.flushMu.Unlock()
			s.mu.RLock()
			resp := &pb.FlushResponse{
				LastPosition: s.lastPosition,
			}
			s.mu.RUnlock()
			return resp, nil
		}
	}
}

func (s *Server) doFlush(ctx context.Context, seg wal.SegmentMeta, trigger flushTrigger) (err error) {
	ctx, span := scoped.StartSpan(ctx, spanFlush)
	recordCount := int64(seg.RecordCount)
	flushedBytes := seg.Size
	defer func() {
		span.SetAttributes(
			attribute.Int64(attributeFlushRecords, recordCount),
			attribute.Int64(attributeFlushBytes, flushedBytes),
			attribute.String(attributeFlushTrigger, string(trigger)),
		)
		if err != nil {
			span.SetStatus(otelcodes.Error, err.Error())
		}
		span.End()
	}()

	// 1. Read closed local segment file directly and decode its records
	data, err := os.ReadFile(seg.Path)
	if err != nil {
		return fmt.Errorf("failed to read closed segment %s: %w", seg.Path, err)
	}
	flushedBytes = int64(len(data))

	records, err := decodeSegmentBytes(data, seg.Path, s.cfg.AcceptUnversionedSegments)
	if err != nil {
		return fmt.Errorf("failed to decode closed segment %s: %w", seg.Path, err)
	}
	if len(records) == 0 {
		return fmt.Errorf("closed segment %s contains no records", seg.Path)
	}
	recordCount = int64(len(records))

	firstPos := records[0].Position
	lastPos := records[len(records)-1].Position
	if firstPos != seg.FirstSeq || lastPos != seg.LastSeq {
		return fmt.Errorf("closed segment %s yielded position range %d..%d, expected %d..%d",
			seg.Path, firstPos, lastPos, seg.FirstSeq, seg.LastSeq)
	}

	streamMaxSeq := make(map[string]uint64)
	for _, rec := range records {
		sid := rec.StreamID.String()
		if rec.StreamSeq > streamMaxSeq[sid] {
			streamMaxSeq[sid] = rec.StreamSeq
		}
	}

	segPath := SegmentsPrefix + filepath.Base(seg.Path)
	segStream := blob.NewByteStreamFromBytes(data)
	defer errutil.CloseAndLog(segStream, fmt.Sprintf("segment stream %s", segPath))

	// 2. Put segment object to object storage directly from the closed file bytes
	if _, err := s.backend.PutObject(ctx, "", segPath, segStream); err != nil {
		return fmt.Errorf("failed to upload segment %s: %w", segPath, err)
	}

	// 3. Update flushed position and stream watermarks
	s.mu.Lock()
	if lastPos > s.lastFlushedPosition {
		s.lastFlushedPosition = lastPos
	}

	var notifiedStreams []*streamState
	for sid, maxSeq := range streamMaxSeq {
		if st, exists := s.streams[sid]; exists {
			st.mu.Lock()
			if maxSeq > st.s3Seq {
				st.s3Seq = maxSeq
				notifiedStreams = append(notifiedStreams, st)
			}
			st.mu.Unlock()
		}
	}
	s.mu.Unlock()

	s.streamStore.TrackSegmentCoverage(segPath, records)
	s.checkAggregatedSegmentGC(ctx)

	// 4. Notify streams whose S3 acks advanced
	for _, st := range notifiedStreams {
		// Calling Broadcast without holding st.mu is allowed for sync.Cond; safe because the watermark was changed under the lock just before.
		st.cond.Broadcast()
	}

	scoped.Log(ctx).Info("flushed WAL segment to permanent storage",
		"segment", segPath,
		"records", len(records),
		"bytes", len(data),
	)
	return nil
}

var errStopTailScan = errors.New("stop tail scan")

// Tail streams records in order.
// When stream_id is set in req, Tail delegates directly to tailPerStream, streaming only that stream's
// records from per-stream files.
// When stream_id is unset, Tail serves as an unfiltered, position-ordered tooling and debug path
// streaming across local aggregated segment files and live incoming commits.
func (s *Server) Tail(req *pb.TailRequest, stream pb.StreamServer_TailServer) error {
	ctx := stream.Context()

	if len(req.StreamId) > 0 {
		if len(req.StreamId) != 16 {
			return status.Errorf(codes.InvalidArgument, "stream_id must be exactly 16 bytes")
		}
		var filterStreamID uuid.UUID
		copy(filterStreamID[:], req.StreamId)
		return s.tailPerStream(ctx, filterStreamID, req, stream)
	}

	fromPos := req.FromPosition
	if fromPos == 0 {
		fromPos = 1
	}

	s.mu.RLock()
	lastFlushedPos := s.lastFlushedPosition
	s.mu.RUnlock()

	maxAllowedFromPos := lastFlushedPos + 1
	if fromPos > maxAllowedFromPos {
		fromPos = maxAllowedFromPos
	}

	currentPos := fromPos
	firstSent := false

	sendRecord := func(record *wal.LogRecord) error {
		response := &pb.TailResponse{Record: record.ToProto()}
		if !firstSent {
			response.ResumedFrom = fromPos
			firstSent = true
		}
		return stream.Send(response)
	}

	waitChan := make(chan struct{}, 10)
	s.tailMu.Lock()
	s.tailWaiters[waitChan] = struct{}{}
	s.tailMu.Unlock()
	defer func() {
		s.tailMu.Lock()
		delete(s.tailWaiters, waitChan)
		s.tailMu.Unlock()
	}()

	for {
		// 1. Snapshot lastPosition under s.mu.RLock
		s.mu.RLock()
		serverLastPosition := s.lastPosition
		s.mu.RUnlock()

		// 2. Read committed records from local LogSegmentStore up to serverLastPosition
		if currentPos <= serverLastPosition {
			err := s.localStore.ReadFrom(currentPos, func(record *wal.LogRecord) error {
				if record.Position > serverLastPosition {
					return errStopTailScan
				}
				if record.Position >= currentPos {
					if err := sendRecord(record); err != nil {
						return err
					}
					currentPos = record.Position + 1
				}
				return nil
			})
			if err != nil && !errors.Is(err, errStopTailScan) {
				return err
			}
		}

		// 3. Re-snapshot to check if new records committed while reading
		s.mu.RLock()
		latestServerLastPosition := s.lastPosition
		s.mu.RUnlock()

		if latestServerLastPosition > serverLastPosition && currentPos <= latestServerLastPosition {
			// New records committed locally; continue reading without blocking
			continue
		}

		// 4. Block on new commits, cancellation, or shutdown
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-s.stopCtx.Done():
			return nil
		case <-waitChan:
		}
	}
}

func (s *Server) startupGCSegments(ctx context.Context) {
	ctx, span := scoped.StartSpan(ctx, spanStartupGCSegments)
	checked, deleted, err := s.streamStore.checkSegmentGC(ctx)
	if err != nil {
		scoped.Log(ctx).Error(err, "aggregated segment GC failed")
	}
	span.SetAttributes(
		attribute.Int64(attributeGCSegmentsChecked, int64(checked)),
		attribute.Int64(attributeGCSegmentsDeleted, int64(len(deleted))),
	)
	scoped.EndSpan(span, &err)
}

func (s *Server) checkAggregatedSegmentGC(ctx context.Context) {
	if _, err := s.streamStore.CheckSegmentGC(ctx); err != nil {
		scoped.Log(ctx).Error(err, "aggregated segment GC failed")
	}
}

// SealStreams flushes, seals, and uploads all active streams with records.
func (s *Server) SealStreams(ctx context.Context) error {
	_, err := s.streamStore.SealAll(ctx)
	s.checkAggregatedSegmentGC(ctx)
	return err
}

// SealStream seals and uploads a specific stream with records.
func (s *Server) SealStream(ctx context.Context, streamID uuid.UUID) error {
	if err := s.ensureStream(ctx, streamID); err != nil {
		return err
	}
	_, err := s.streamStore.SealStream(ctx, streamID)
	s.checkAggregatedSegmentGC(ctx)
	return err
}

// pinAndVerifyWriterEpoch pins the stream state (preventing idle eviction while
// the caller holds it), loads the writer lock file if needed, and verifies that
// writerEpoch matches the stream's current durable epoch. The caller must call
// the returned unpin function when done.
// Lock order: holderFile.mu, then Server.mu, then streamState.mu.
func (s *Server) pinAndVerifyWriterEpoch(ctx context.Context, streamID uuid.UUID, writerEpoch uint64) (*streamState, func(), error) {
	if writerEpoch == 0 {
		return nil, nil, status.Errorf(codes.InvalidArgument, "writer_epoch must be non-zero")
	}

	s.mu.Lock()
	state := s.getOrCreateStreamLocked(streamID, 0)
	state.mu.Lock()
	state.attachments++
	state.mu.Unlock()
	s.mu.Unlock()

	unpin := func() {
		state.mu.Lock()
		state.attachments--
		state.mu.Unlock()
	}

	state.holderFile.mu.Lock()
	recorded, firstLoad, err := state.holderFile.loadLocked(s.holderStore, streamID)
	if err != nil {
		state.holderFile.mu.Unlock()
		unpin()
		scoped.Log(ctx).Error(err, "failed to load stream writer lock holder", "stream", streamID)
		return nil, nil, status.Errorf(codes.Internal, "failed to load stream writer lock holder")
	}

	s.mu.Lock()
	state.mu.Lock()
	if firstLoad {
		state.epoch = recorded.epoch
		if recorded.holder != "" {
			state.holder = recorded.holder
			state.holderSessions = 0
			state.lastSessionEnd = s.startedAt
		}
	}
	acceptedEpoch := state.epoch
	state.mu.Unlock()
	s.mu.Unlock()
	state.holderFile.mu.Unlock()

	if writerEpoch != acceptedEpoch {
		unpin()
		return nil, nil, notLeaderStatus(streamID, writerEpoch, acceptedEpoch)
	}
	return state, unpin, nil
}

// TrimStreamHistory deletes sealed per-stream files whose records are all <= min(trim_seq, snapshot_seq),
// enforcing writer_epoch against the stream's active writer lock.
func (s *Server) TrimStreamHistory(ctx context.Context, request *pb.TrimStreamHistoryRequest) (*pb.TrimStreamHistoryResponse, error) {
	select {
	case <-ctx.Done():
		return nil, status.FromContextError(ctx.Err()).Err()
	case <-s.stopCtx.Done():
		return nil, status.Errorf(codes.Unavailable, "server shutting down")
	default:
	}

	if len(request.GetStreamId()) != 16 {
		return nil, status.Errorf(codes.InvalidArgument, "stream_id must be exactly 16 bytes")
	}
	var streamID uuid.UUID
	copy(streamID[:], request.GetStreamId())

	writerEpoch := request.GetWriterEpoch()
	state, unpin, err := s.pinAndVerifyWriterEpoch(ctx, streamID, writerEpoch)
	if err != nil {
		return nil, err
	}
	defer unpin()

	if s.streamStore == nil {
		return &pb.TrimStreamHistoryResponse{}, nil
	}

	checkEpoch := func() error {
		state.mu.Lock()
		acceptedEpoch := state.epoch
		state.mu.Unlock()
		if writerEpoch != acceptedEpoch {
			return notLeaderStatus(streamID, writerEpoch, acceptedEpoch)
		}
		return nil
	}

	deletedKeys, err := s.streamStore.trimStreamHistory(ctx, streamID, request.GetTrimSeq(), request.GetSnapshotSeq(), checkEpoch)
	if err != nil {
		if _, ok := status.FromError(err); ok {
			return nil, err
		}
		if errors.Is(err, objectstore.ErrUnavailable) {
			return nil, grpcutil.ResendStatus("object store unavailable", objectStoreUnavailableResendDelay)
		}
		scoped.Log(ctx).Error(err, "failed to trim stream history", "stream", streamID)
		return nil, status.Error(codes.Internal, "failed to trim stream history")
	}
	return &pb.TrimStreamHistoryResponse{
		DeletedKeys:  deletedKeys,
		DeletedCount: uint64(len(deletedKeys)),
	}, nil
}

func (s *Server) tailPerStream(ctx context.Context, streamID uuid.UUID, req *pb.TailRequest, stream pb.StreamServer_TailServer) error {
	if err := s.ensureStream(ctx, streamID); err != nil {
		return err
	}
	fromSeq := req.FromStreamSeq
	fromPos := req.FromPosition
	firstSent := false

	resumedFrom := fromPos
	if resumedFrom == 0 {
		resumedFrom = 1
	}

	sendRecord := func(rec *wal.LogRecord) error {
		if rec.StreamID != streamID || rec.StreamSeq <= fromSeq {
			return nil
		}
		if fromPos > 0 && rec.Position < fromPos {
			return nil
		}
		resp := &pb.TailResponse{Record: rec.ToProto()}
		if !firstSent {
			resp.ResumedFrom = resumedFrom
			firstSent = true
		}
		if err := stream.Send(resp); err != nil {
			return err
		}
		fromSeq = rec.StreamSeq
		return nil
	}

	waitChan := make(chan struct{}, 10)
	s.tailMu.Lock()
	s.tailWaiters[waitChan] = struct{}{}
	s.tailMu.Unlock()
	defer func() {
		s.tailMu.Lock()
		delete(s.tailWaiters, waitChan)
		s.tailMu.Unlock()
	}()

	var curOpenFrom uint64
	var openOffset int64
	var openDir string

	for {
		w := s.streamStore.getOrCreateStream(streamID)
		if err := w.flushPending(); err != nil {
			return fmt.Errorf("failed to flush pending stream records for tail: %w", err)
		}

		// 1. Stream records from sealed files
		sealedList, err := w.getSealedMetas(ctx, s.streamStore)
		if err != nil {
			return streamListingStatus(ctx, streamID, err)
		}
		for _, sm := range sealedList {
			if sm.ToSeq <= fromSeq {
				continue
			}
			var records []*wal.LogRecord
			if sm.Path != "" {
				if recs, _, err := ReadRecordsFromOffset(sm.Path, 0, wal.WithAcceptUnversioned(s.cfg.AcceptUnversionedSegments)); err == nil && len(recs) > 0 {
					records = recs
				} else if err != nil {
					scoped.Log(ctx).Info("failed to read local sealed file, falling back to backend", "path", sm.Path, "err", err)
				}
			}
			if records == nil && sm.Key != "" && s.backend != nil {
				recs, err := ReadSegmentFromBackend(ctx, s.backend, sm.Key, wal.WithAcceptUnversioned(s.cfg.AcceptUnversionedSegments))
				if err != nil {
					return fmt.Errorf("failed to read sealed segment %s from backend: %w", sm.Key, err)
				}
				records = recs
			}
			for _, rec := range records {
				if err := sendRecord(rec); err != nil {
					return err
				}
			}
		}

		// 2. Track open file state and read newly appended bytes
		w.mu.Lock()
		latestOpenFrom := w.openFrom
		openDir = w.dir
		w.mu.Unlock()

		if latestOpenFrom != curOpenFrom {
			curOpenFrom = latestOpenFrom
			openOffset = 0
		}

		if curOpenFrom > 0 {
			openPath := filepath.Join(openDir, wal.FormatStreamFileName(curOpenFrom, 0, false))
			recs, nextOffset, err := ReadRecordsFromOffset(openPath, openOffset, wal.WithAcceptUnversioned(s.cfg.AcceptUnversionedSegments))
			if err != nil {
				return fmt.Errorf("failed to read open stream file %s: %w", openPath, err)
			}
			openOffset = nextOffset
			for _, rec := range recs {
				if err := sendRecord(rec); err != nil {
					return err
				}
			}
		}

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-s.stopCtx.Done():
			return nil
		case <-waitChan:
		}
	}
}
