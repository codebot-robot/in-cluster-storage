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

package e2e

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	pb "github.com/gke-labs/in-cluster-storage/pkg/api/wal/v1alpha1"
	"github.com/gke-labs/in-cluster-storage/pkg/errutil"
	"github.com/gke-labs/in-cluster-storage/pkg/wal"
	"github.com/gke-labs/in-cluster-storage/pkg/wal/client"
	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

const (
	walTortureDefaultDuration    = 30 * time.Second
	walTortureDefaultStreamCount = 4
	walTortureClientSegmentBytes = 32 * 1024
	walTortureBufferFlushBytes   = 256 * 1024
	walTortureWriterLockGrace    = 1 * time.Second
)

type walTortureConfig struct {
	seed        int64
	duration    time.Duration
	streamCount int
}

func loadWALTortureConfig(t *testing.T) walTortureConfig {
	t.Helper()

	configuration := walTortureConfig{
		seed:        time.Now().UnixNano(),
		duration:    walTortureDefaultDuration,
		streamCount: walTortureDefaultStreamCount,
	}

	if rawSeed := os.Getenv("WAL_TORTURE_SEED"); rawSeed != "" {
		parsed, err := strconv.ParseInt(rawSeed, 10, 64)
		if err != nil {
			t.Fatalf("invalid WAL_TORTURE_SEED %q: %v", rawSeed, err)
		}
		configuration.seed = parsed
	}

	if rawDuration := os.Getenv("WAL_TORTURE_DURATION"); rawDuration != "" {
		parsed, err := time.ParseDuration(rawDuration)
		if err != nil || parsed <= 0 {
			t.Fatalf("invalid WAL_TORTURE_DURATION %q: %v", rawDuration, err)
		}
		configuration.duration = parsed
	}

	if rawStreams := os.Getenv("WAL_TORTURE_STREAMS"); rawStreams != "" {
		parsed, err := strconv.Atoi(rawStreams)
		if err != nil || parsed < 2 {
			t.Fatalf("invalid WAL_TORTURE_STREAMS %q (must be >= 2): %v", rawStreams, err)
		}
		configuration.streamCount = parsed
	}

	return configuration
}

func reserveLocalTCPPorts(t *testing.T, count int) []int {
	t.Helper()
	listeners := make([]net.Listener, 0, count)
	ports := make([]int, 0, count)
	for i := 0; i < count; i++ {
		listener, err := net.Listen("tcp", ":0")
		if err != nil {
			for _, openListener := range listeners {
				errutil.CloseAndLog(openListener, "reserved TCP listener")
			}
			t.Fatalf("failed to reserve local TCP port #%d: %v", i, err)
		}
		tcpAddress, ok := listener.Addr().(*net.TCPAddr)
		if !ok {
			listeners = append(listeners, listener)
			for _, openListener := range listeners {
				errutil.CloseAndLog(openListener, "reserved TCP listener")
			}
			t.Fatalf("unexpected listener address type %T", listener.Addr())
		}
		listeners = append(listeners, listener)
		ports = append(ports, tcpAddress.Port)
	}
	for i, listener := range listeners {
		if err := listener.Close(); err != nil {
			t.Fatalf("failed to release reserved TCP port %d: %v", ports[i], err)
		}
	}
	return ports
}

func buildWALBufferBinary(t *testing.T) string {
	t.Helper()

	goBinary, err := exec.LookPath("go")
	if err != nil {
		t.Fatalf("go binary not found on PATH: %v", err)
	}

	_, thisFile, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("runtime.Caller failed")
	}
	repositoryRoot := filepath.Join(filepath.Dir(thisFile), "..", "..")
	binaryPath := filepath.Join(t.TempDir(), "streamserver")

	buildCommand := exec.Command(goBinary, "build", "-o", binaryPath, "./cmd/streamserver")
	buildCommand.Dir = repositoryRoot
	output, err := buildCommand.CombinedOutput()
	if err != nil {
		t.Fatalf("failed to build cmd/streamserver: %v\n%s", err, string(output))
	}
	return binaryPath
}

type synchronizedLogBuffer struct {
	mu     sync.Mutex
	buffer bytes.Buffer
}

func (b *synchronizedLogBuffer) Write(data []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buffer.Write(data)
}

func (b *synchronizedLogBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buffer.String()
}

type walBufferProcess struct {
	binaryPath    string
	dataDirectory string
	backendURL    string
	grpcPort      int
	healthPort    int
	logs          *synchronizedLogBuffer

	mu      sync.Mutex
	command *exec.Cmd
	done    chan error
}

func (p *walBufferProcess) address() string {
	return fmt.Sprintf("127.0.0.1:%d", p.grpcPort)
}

func (p *walBufferProcess) readyURL() string {
	return fmt.Sprintf("http://127.0.0.1:%d/readyz", p.healthPort)
}

func (p *walBufferProcess) start(ctx context.Context) error {
	p.mu.Lock()
	if p.command != nil {
		p.mu.Unlock()
		return errors.New("wal-buffer process is already running")
	}

	command := exec.Command(
		p.binaryPath,
		fmt.Sprintf("--port=%d", p.grpcPort),
		fmt.Sprintf("--health-address=127.0.0.1:%d", p.healthPort),
		fmt.Sprintf("--data-dir=%s", p.dataDirectory),
		fmt.Sprintf("--backend=%s", p.backendURL),
		"--flush-interval=2s",
		fmt.Sprintf("--flush-bytes=%d", walTortureBufferFlushBytes),
		fmt.Sprintf("--writer-lock-grace=%s", walTortureWriterLockGrace),
		"--batch-max-delay=2ms",
		"--insecure",
		"--v=2",
	)
	command.Stdout = p.logs
	command.Stderr = p.logs

	if err := command.Start(); err != nil {
		p.mu.Unlock()
		return fmt.Errorf("starting wal-buffer: %w", err)
	}

	done := make(chan error, 1)
	go func() {
		done <- command.Wait()
	}()

	p.command = command
	p.done = done
	p.mu.Unlock()

	return p.waitReady(ctx, done)
}

func (p *walBufferProcess) waitReady(ctx context.Context, done <-chan error) error {
	httpClient := &http.Client{Timeout: 500 * time.Millisecond}
	deadline := time.NewTimer(30 * time.Second)
	defer deadline.Stop()

	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case err := <-done:
			p.mu.Lock()
			p.command = nil
			p.done = nil
			p.mu.Unlock()
			return fmt.Errorf("wal-buffer exited before becoming ready: %w", err)
		case <-ctx.Done():
			return fmt.Errorf("context cancelled while waiting for wal-buffer readiness: %w", ctx.Err())
		case <-deadline.C:
			return errors.New("timed out waiting for wal-buffer /readyz")
		case <-ticker.C:
			request, err := http.NewRequestWithContext(ctx, http.MethodGet, p.readyURL(), nil)
			if err != nil {
				return fmt.Errorf("building /readyz request: %w", err)
			}
			response, err := httpClient.Do(request)
			if err != nil {
				continue
			}
			_, copyErr := io.Copy(io.Discard, response.Body)
			closeErr := response.Body.Close()
			if copyErr == nil && closeErr == nil && response.StatusCode == http.StatusOK {
				return nil
			}
		}
	}
}

func (p *walBufferProcess) kill() error {
	p.mu.Lock()
	command := p.command
	done := p.done
	p.command = nil
	p.done = nil
	p.mu.Unlock()

	if command == nil {
		return nil
	}
	if err := command.Process.Signal(syscall.SIGKILL); err != nil && !errors.Is(err, os.ErrProcessDone) {
		return fmt.Errorf("sending SIGKILL to wal-buffer: %w", err)
	}
	waitErr := <-done
	var exitErr *exec.ExitError
	if waitErr != nil && !errors.As(waitErr, &exitErr) {
		return fmt.Errorf("waiting for killed wal-buffer: %w", waitErr)
	}
	return nil
}

func setFakeS3Outage(ctx context.Context, endpoint string, outageDuration time.Duration) error {
	targetURL := fmt.Sprintf("%s/_fakes3/outage?duration=%s", strings.TrimRight(endpoint, "/"), outageDuration.String())
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, targetURL, nil)
	if err != nil {
		return fmt.Errorf("building fakes3 outage request: %w", err)
	}
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		return fmt.Errorf("calling fakes3 outage endpoint %s: %w", targetURL, err)
	}
	body, readErr := io.ReadAll(response.Body)
	closeErr := response.Body.Close()
	if readErr != nil {
		return fmt.Errorf("reading fakes3 outage response: %w", readErr)
	}
	if closeErr != nil {
		return fmt.Errorf("closing fakes3 outage response: %w", closeErr)
	}
	if response.StatusCode != http.StatusOK {
		return fmt.Errorf("fakes3 outage endpoint returned %d: %s", response.StatusCode, strings.TrimSpace(string(body)))
	}
	return nil
}

func deterministicStreamID(seed int64, streamIndex int) uuid.UUID {
	hash := sha256.Sum256([]byte(fmt.Sprintf("wal-torture-stream:%d:%d", seed, streamIndex)))
	var streamID uuid.UUID
	copy(streamID[:], hash[:16])
	streamID[6] = (streamID[6] & 0x0f) | 0x40
	streamID[8] = (streamID[8] & 0x3f) | 0x80
	return streamID
}

func buildTorturePayload(seed int64, streamIndex int, sequence uint64, length int) []byte {
	const minimumLength = 24
	if length < minimumLength {
		length = minimumLength
	}
	payload := make([]byte, length)
	binary.BigEndian.PutUint64(payload[0:8], uint64(seed))
	binary.BigEndian.PutUint64(payload[8:16], uint64(streamIndex))
	binary.BigEndian.PutUint64(payload[16:24], sequence)

	source := rand.New(rand.NewPCG(uint64(seed)^uint64(streamIndex+1), sequence*0x9e3779b97f4a7c15+1))
	for offset := minimumLength; offset < len(payload); offset += 8 {
		value := source.Uint64()
		remaining := len(payload) - offset
		if remaining >= 8 {
			binary.BigEndian.PutUint64(payload[offset:offset+8], value)
		} else {
			var tail [8]byte
			binary.BigEndian.PutUint64(tail[:], value)
			copy(payload[offset:], tail[:remaining])
		}
	}
	return payload
}

type tornRecordMode int

const (
	tornRecordTruncated tornRecordMode = iota
	tornRecordCorruptedCRC
)

func newestSegmentFile(directory, prefix string) (string, int64, error) {
	entries, err := os.ReadDir(directory)
	if err != nil {
		return "", 0, fmt.Errorf("reading directory %s: %w", directory, err)
	}
	var matching []string
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		if strings.HasPrefix(name, prefix+"-") && strings.HasSuffix(name, ".wal") {
			matching = append(matching, filepath.Join(directory, name))
		}
	}
	if len(matching) == 0 {
		return "", 0, nil
	}
	sort.Strings(matching)
	newestPath := matching[len(matching)-1]
	info, err := os.Stat(newestPath)
	if err != nil {
		return "", 0, fmt.Errorf("stat newest segment %s: %w", newestPath, err)
	}
	return newestPath, info.Size(), nil
}

func countRecoverBackups(directory, prefix string) (int, error) {
	entries, err := os.ReadDir(directory)
	if err != nil {
		return 0, fmt.Errorf("reading directory %s: %w", directory, err)
	}
	count := 0
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		if strings.HasPrefix(name, prefix+"-") && strings.HasSuffix(name, ".recover") {
			count++
		}
	}
	return count, nil
}

func appendTornBytes(segmentPath string, encoded []byte, headerSize int, mode tornRecordMode) (err error) {
	var torn []byte
	switch mode {
	case tornRecordTruncated:
		cut := headerSize + 17
		if cut >= len(encoded) {
			cut = len(encoded) / 2
		}
		torn = encoded[:cut]
	case tornRecordCorruptedCRC:
		torn = append([]byte(nil), encoded...)
		torn[len(torn)-1] ^= 0xff
	default:
		return fmt.Errorf("unknown torn record mode %d", mode)
	}

	file, err := os.OpenFile(segmentPath, os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		return fmt.Errorf("opening segment %s for torn tail injection: %w", segmentPath, err)
	}
	defer errutil.CloseWithErr(file, &err)

	if _, err := file.Write(torn); err != nil {
		return fmt.Errorf("appending torn tail to %s: %w", segmentPath, err)
	}
	if err := file.Sync(); err != nil {
		return fmt.Errorf("syncing torn tail on %s: %w", segmentPath, err)
	}
	return nil
}

func injectServerTornTrailingRecord(dataDirectory string, streamID uuid.UUID, mode tornRecordMode) (string, error) {
	segmentsDirectory := filepath.Join(dataDirectory, "segments")
	segmentPath, size, err := newestSegmentFile(segmentsDirectory, "log")
	if err != nil {
		return "", err
	}
	if segmentPath == "" || size < wal.SegmentHeaderSize {
		return "", nil
	}
	synthetic := &wal.LogRecord{
		Position:  1<<60 + 1,
		StreamID:  streamID,
		StreamSeq: 1<<60 + 1,
		Payload:   bytes.Repeat([]byte{0x5a}, 128),
	}
	if err := appendTornBytes(segmentPath, synthetic.Encode(), wal.LogHeaderSize, mode); err != nil {
		return "", err
	}
	return segmentPath, nil
}

func injectClientTornTrailingRecord(clientDirectory string, streamID uuid.UUID, mode tornRecordMode) (string, error) {
	prefix := fmt.Sprintf("stream-%s", streamID.String())
	segmentPath, size, err := newestSegmentFile(clientDirectory, prefix)
	if err != nil {
		return "", err
	}
	if segmentPath == "" || size < wal.SegmentHeaderSize {
		return "", nil
	}
	synthetic := &wal.ClientRecord{
		StreamID:  streamID,
		StreamSeq: 1<<60 + 1,
		Payload:   bytes.Repeat([]byte{0xa5}, 128),
	}
	if err := appendTornBytes(segmentPath, synthetic.Encode(), wal.ClientHeaderSize, mode); err != nil {
		return "", err
	}
	return segmentPath, nil
}

type clientTeardownRequest struct {
	corruptTail bool
	holdReopen  <-chan struct{}
	closed      chan error
	done        chan error
}

type permanentProbeRequest struct {
	sequenceChannel chan uint64
	done            chan error
}

type walTortureWorker struct {
	streamIndex     int
	streamID        uuid.UUID
	clientDirectory string
	bufferAddress   string
	seed            int64

	streamMu sync.Mutex
	stream   client.Stream

	mu                sync.Mutex
	payloads          map[uint64][]byte
	maximumAppended   uint64
	ackedLocal        uint64
	ackedWitness      uint64
	ackedPermanent    uint64
	localAckCount     atomic.Int64
	witnessAckCount   atomic.Int64
	permanentAckCount atomic.Int64

	teardownRequests chan clientTeardownRequest
	probeRequests    chan permanentProbeRequest
	finished         chan struct{}

	waitCancelMu sync.Mutex
	waitCancel   context.CancelFunc
}

func newWALTortureWorker(streamIndex int, streamID uuid.UUID, clientDirectory, bufferAddress string, seed int64) *walTortureWorker {
	return &walTortureWorker{
		streamIndex:      streamIndex,
		streamID:         streamID,
		clientDirectory:  clientDirectory,
		bufferAddress:    bufferAddress,
		seed:             seed,
		payloads:         make(map[uint64][]byte),
		teardownRequests: make(chan clientTeardownRequest, 1),
		probeRequests:    make(chan permanentProbeRequest, 1),
		finished:         make(chan struct{}),
	}
}

func (w *walTortureWorker) openStreamWithRetry(ctx context.Context) (client.Stream, error) {
	deadline := time.NewTimer(30 * time.Second)
	defer deadline.Stop()

	for {
		attemptCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		stream, err := client.Open(
			attemptCtx,
			w.clientDirectory,
			w.streamID,
			w.bufferAddress,
			client.WithMaxSegmentSize(walTortureClientSegmentBytes),
		)
		cancel()
		if err == nil {
			return stream, nil
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		select {
		case <-deadline.C:
			return nil, fmt.Errorf("timed out opening stream %s: %w", w.streamID, err)
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(150 * time.Millisecond):
		}
	}
}

func (w *walTortureWorker) interruptWait() {
	w.waitCancelMu.Lock()
	cancel := w.waitCancel
	w.waitCancelMu.Unlock()
	if cancel != nil {
		cancel()
	}
}

func (w *walTortureWorker) currentStream() client.Stream {
	w.streamMu.Lock()
	defer w.streamMu.Unlock()
	return w.stream
}

func (w *walTortureWorker) setStream(stream client.Stream) {
	w.streamMu.Lock()
	w.stream = stream
	w.streamMu.Unlock()
}

func (w *walTortureWorker) recordAppend(sequence uint64, payload []byte) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	if existing, exists := w.payloads[sequence]; exists {
		return fmt.Errorf("stream %s assigned duplicate sequence %d (existing len=%d, new len=%d)",
			w.streamID, sequence, len(existing), len(payload))
	}
	if sequence != w.maximumAppended+1 {
		return fmt.Errorf("stream %s assigned non-contiguous sequence %d after %d",
			w.streamID, sequence, w.maximumAppended)
	}
	w.payloads[sequence] = payload
	w.maximumAppended = sequence
	return nil
}

func (w *walTortureWorker) recordAck(sequence uint64, level client.Level) {
	w.mu.Lock()
	switch level {
	case client.Local:
		if sequence > w.ackedLocal {
			w.ackedLocal = sequence
		}
	case client.Witness:
		if sequence > w.ackedLocal {
			w.ackedLocal = sequence
		}
		if sequence > w.ackedWitness {
			w.ackedWitness = sequence
		}
	case client.Permanent:
		if sequence > w.ackedLocal {
			w.ackedLocal = sequence
		}
		if sequence > w.ackedWitness {
			w.ackedWitness = sequence
		}
		if sequence > w.ackedPermanent {
			w.ackedPermanent = sequence
		}
	}
	w.mu.Unlock()

	switch level {
	case client.Local:
		w.localAckCount.Add(1)
	case client.Witness:
		w.witnessAckCount.Add(1)
	case client.Permanent:
		w.permanentAckCount.Add(1)
	}
}

func (w *walTortureWorker) appendOne(ctx context.Context, random *rand.Rand) (uint64, error) {
	w.mu.Lock()
	nextSequence := w.maximumAppended + 1
	w.mu.Unlock()

	payloadSize := 64 + random.IntN(4096)
	payload := buildTorturePayload(w.seed, w.streamIndex, nextSequence, payloadSize)

	stream := w.currentStream()
	sequence, err := stream.Append(ctx, payload)
	if err != nil {
		return 0, err
	}
	if err := w.recordAppend(sequence, payload); err != nil {
		return 0, err
	}
	return sequence, nil
}

func (w *walTortureWorker) handleTeardown(reopenCtx context.Context, random *rand.Rand, request clientTeardownRequest) error {
	stream := w.currentStream()

	// Append a burst of Local-acknowledged records right before abrupt teardown so
	// they must survive solely via the local client WAL directory and replicate on reopen.
	localBurstCount := 3 + random.IntN(4)
	for i := 0; i < localBurstCount; i++ {
		sequence, err := w.appendOne(reopenCtx, random)
		if err != nil {
			request.closed <- err
			request.done <- err
			return err
		}
		if err := stream.Wait(reopenCtx, sequence, client.Local, false); err != nil {
			request.closed <- err
			request.done <- err
			return err
		}
		w.recordAck(sequence, client.Local)
	}

	if err := stream.Close(); err != nil {
		request.closed <- err
		request.done <- err
		return fmt.Errorf("closing stream %s during abrupt teardown: %w", w.streamID, err)
	}
	w.setStream(nil)

	prefix := fmt.Sprintf("stream-%s", w.streamID.String())
	recoverBefore := 0
	if request.corruptTail {
		var err error
		recoverBefore, err = countRecoverBackups(w.clientDirectory, prefix)
		if err != nil {
			request.closed <- err
			request.done <- err
			return err
		}
		injectedPath, err := injectClientTornTrailingRecord(w.clientDirectory, w.streamID, tornRecordCorruptedCRC)
		if err != nil {
			request.closed <- err
			request.done <- err
			return err
		}
		if injectedPath == "" {
			err = fmt.Errorf("expected client segment file in %s for stream %s after Local writes", w.clientDirectory, w.streamID)
			request.closed <- err
			request.done <- err
			return err
		}
	}

	request.closed <- nil

	if request.holdReopen != nil {
		select {
		case <-request.holdReopen:
		case <-reopenCtx.Done():
			request.done <- reopenCtx.Err()
			return reopenCtx.Err()
		}
	}

	reopened, err := w.openStreamWithRetry(reopenCtx)
	if err != nil {
		request.done <- err
		return fmt.Errorf("reopening stream %s after teardown: %w", w.streamID, err)
	}
	w.setStream(reopened)

	if request.corruptTail {
		recoverAfter, err := countRecoverBackups(w.clientDirectory, prefix)
		if err != nil {
			request.done <- err
			return err
		}
		if recoverAfter <= recoverBefore {
			err = fmt.Errorf("expected client torn-tail recovery backup in %s (before=%d, after=%d)",
				w.clientDirectory, recoverBefore, recoverAfter)
			request.done <- err
			return err
		}
	}

	localWatermark, _, _ := reopened.Watermarks()
	w.mu.Lock()
	expectedLocal := w.ackedLocal
	w.mu.Unlock()
	if localWatermark < expectedLocal {
		err = fmt.Errorf("stream %s lost Local-acknowledged records on reopen: watermark=%d < ackedLocal=%d",
			w.streamID, localWatermark, expectedLocal)
		request.done <- err
		return err
	}

	request.done <- nil
	return nil
}

func (w *walTortureWorker) handlePermanentProbe(probeCtx context.Context, random *rand.Rand, request permanentProbeRequest) error {
	sequence, err := w.appendOne(probeCtx, random)
	if err != nil {
		request.sequenceChannel <- 0
		request.done <- err
		return err
	}
	if err := w.currentStream().Wait(probeCtx, sequence, client.Witness, false); err != nil {
		request.sequenceChannel <- 0
		request.done <- err
		return err
	}
	w.recordAck(sequence, client.Witness)
	request.sequenceChannel <- sequence

	if err := w.currentStream().Wait(probeCtx, sequence, client.Permanent, true); err != nil {
		request.done <- err
		return err
	}
	w.recordAck(sequence, client.Permanent)
	request.done <- nil
	return nil
}

func (w *walTortureWorker) run(workloadCtx, reopenCtx context.Context) error {
	defer close(w.finished)
	random := rand.New(rand.NewPCG(uint64(w.seed)^0x123456789abcdef, uint64(w.streamIndex+1)*0xfedcba987654321))

	for {
		select {
		case request := <-w.teardownRequests:
			if err := w.handleTeardown(reopenCtx, random, request); err != nil {
				return err
			}
			continue
		case request := <-w.probeRequests:
			if err := w.handlePermanentProbe(reopenCtx, random, request); err != nil {
				return err
			}
			continue
		default:
		}

		if workloadCtx.Err() != nil {
			return nil
		}

		sequence, err := w.appendOne(workloadCtx, random)
		if err != nil {
			if workloadCtx.Err() != nil {
				return nil
			}
			return fmt.Errorf("stream %s append failed: %w", w.streamID, err)
		}

		// Mix durability waits across Local, Witness, and Permanent.
		// Keep stream 0 on Local/Witness so Witness writes continuously drive
		// wal-buffer even when all Permanent-waiting streams pause during a
		// fakes3 outage.
		roll := random.IntN(100)
		var level client.Level
		requestFlush := false
		if w.streamIndex == 0 {
			if roll < 30 {
				level = client.Local
			} else {
				level = client.Witness
			}
		} else {
			switch {
			case roll < 25:
				level = client.Local
			case roll < 80:
				level = client.Witness
			default:
				level = client.Permanent
				requestFlush = random.IntN(2) == 0
			}
		}

		waitCtx, cancelWait := context.WithCancel(workloadCtx)
		w.waitCancelMu.Lock()
		if len(w.teardownRequests) > 0 || len(w.probeRequests) > 0 {
			w.waitCancelMu.Unlock()
			cancelWait()
			continue
		}
		w.waitCancel = cancelWait
		w.waitCancelMu.Unlock()

		waitErr := w.currentStream().Wait(waitCtx, sequence, level, requestFlush)

		w.waitCancelMu.Lock()
		w.waitCancel = nil
		w.waitCancelMu.Unlock()
		cancelWait()

		if waitErr != nil {
			if workloadCtx.Err() != nil {
				return nil
			}
			if errors.Is(waitErr, context.Canceled) {
				// Cancelled intentionally to service a teardown or probe request.
				continue
			}
			return fmt.Errorf("stream %s Wait(sequence=%d, level=%s, flush=%v) failed: %w",
				w.streamID, sequence, level, requestFlush, waitErr)
		}
		w.recordAck(sequence, level)

		if degraded := w.currentStream().Degraded(); degraded != nil {
			return fmt.Errorf("stream %s entered degraded state: %w", w.streamID, degraded)
		}

		// Brief randomized pacing so writes overlap flushes and restarts without
		// saturating disk I/O with hundreds of thousands of fsyncs in 30 seconds.
		pause := time.Duration(2+random.IntN(15)) * time.Millisecond
		select {
		case <-workloadCtx.Done():
			return nil
		case request := <-w.teardownRequests:
			if err := w.handleTeardown(reopenCtx, random, request); err != nil {
				return err
			}
		case request := <-w.probeRequests:
			if err := w.handlePermanentProbe(reopenCtx, random, request); err != nil {
				return err
			}
		case <-time.After(pause):
		}
	}
}

func (w *walTortureWorker) requestTeardown(corruptTail bool, holdReopen <-chan struct{}) (<-chan error, <-chan error, bool) {
	request := clientTeardownRequest{
		corruptTail: corruptTail,
		holdReopen:  holdReopen,
		closed:      make(chan error, 1),
		done:        make(chan error, 1),
	}
	select {
	case w.teardownRequests <- request:
		w.interruptWait()
		return request.closed, request.done, true
	case <-w.finished:
		return nil, nil, false
	}
}

func callBufferFlush(ctx context.Context, bufferAddress string) error {
	connection, err := grpc.NewClient(bufferAddress, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return fmt.Errorf("dialing wal-buffer %s for Flush: %w", bufferAddress, err)
	}
	defer errutil.CloseAndLog(connection, "buffer flush grpc connection")
	bufferClient := pb.NewStreamServerClient(connection)
	if _, err := bufferClient.Flush(ctx, &pb.FlushRequest{}); err != nil {
		return err
	}
	return nil
}

func startAsyncBufferFlush(ctx context.Context, bufferAddress string) (func(), func()) {
	flushCtx, cancelFlush := context.WithTimeout(ctx, 2*time.Second)
	done := make(chan struct{})
	go func() {
		defer close(done)
		if err := callBufferFlush(flushCtx, bufferAddress); err != nil {
			// Flush errors are expected when wal-buffer is SIGKILLed mid-flush.
			return
		}
	}()
	return cancelFlush, func() { <-done }
}

func verifyPerStreamTail(t *testing.T, ctx context.Context, bufferAddress string, worker *walTortureWorker) {
	t.Helper()

	worker.mu.Lock()
	expectedTotal := worker.maximumAppended
	ackedLocal := worker.ackedLocal
	ackedWitness := worker.ackedWitness
	ackedPermanent := worker.ackedPermanent
	expectedPayloads := make(map[uint64][]byte, len(worker.payloads))
	for sequence, payload := range worker.payloads {
		expectedPayloads[sequence] = payload
	}
	worker.mu.Unlock()

	if expectedTotal == 0 {
		t.Fatalf("stream %s produced zero records", worker.streamID)
	}
	if expectedTotal < ackedLocal || expectedTotal < ackedWitness || expectedTotal < ackedPermanent {
		t.Fatalf("stream %s invalid tracker state: maximumAppended=%d local=%d witness=%d permanent=%d",
			worker.streamID, expectedTotal, ackedLocal, ackedWitness, ackedPermanent)
	}

	tailCtx, cancelTail := context.WithCancel(ctx)
	defer cancelTail()

	iterator, err := client.TailStream(tailCtx, bufferAddress, worker.streamID, 0)
	if err != nil {
		t.Fatalf("TailStream(%s) failed: %v", worker.streamID, err)
	}

	var received uint64
	var idleTimer *time.Timer
	defer func() {
		if idleTimer != nil {
			idleTimer.Stop()
		}
	}()

	for sequence, payload := range iterator {
		received++
		if sequence != received {
			t.Fatalf("TailStream(%s) sequence gap/duplicate: got sequence %d, expected %d (acked local=%d witness=%d permanent=%d)",
				worker.streamID, sequence, received, ackedLocal, ackedWitness, ackedPermanent)
		}
		if sequence > expectedTotal {
			t.Fatalf("TailStream(%s) returned unexpected extra record sequence %d > expectedTotal %d",
				worker.streamID, sequence, expectedTotal)
		}
		expectedPayload, exists := expectedPayloads[sequence]
		if !exists {
			t.Fatalf("TailStream(%s) sequence %d missing from expected payload table", worker.streamID, sequence)
		}
		if !bytes.Equal(payload, expectedPayload) {
			t.Fatalf("TailStream(%s) sequence %d payload mismatch: got %d bytes, want %d bytes",
				worker.streamID, sequence, len(payload), len(expectedPayload))
		}
		if received == expectedTotal {
			idleTimer = time.AfterFunc(250*time.Millisecond, cancelTail)
		}
	}

	if received != expectedTotal {
		t.Fatalf("TailStream(%s) returned %d records, expected %d (acked local=%d witness=%d permanent=%d)",
			worker.streamID, received, expectedTotal, ackedLocal, ackedWitness, ackedPermanent)
	}
}

func verifyGlobalTail(t *testing.T, ctx context.Context, bufferAddress string, workers []*walTortureWorker) {
	t.Helper()

	byStream := make(map[uuid.UUID]*walTortureWorker, len(workers))
	seenByStream := make(map[uuid.UUID]uint64, len(workers))
	var totalExpected uint64
	for _, worker := range workers {
		worker.mu.Lock()
		totalExpected += worker.maximumAppended
		worker.mu.Unlock()
		byStream[worker.streamID] = worker
	}

	connection, err := grpc.NewClient(bufferAddress, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("dialing wal-buffer %s for global Tail failed: %v", bufferAddress, err)
	}
	defer errutil.CloseAndLog(connection, "global tail grpc connection")

	tailCtx, cancelTail := context.WithCancel(ctx)
	defer cancelTail()

	bufferClient := pb.NewStreamServerClient(connection)
	tailStream, err := bufferClient.Tail(tailCtx, &pb.TailRequest{FromPosition: 1})
	if err != nil {
		t.Fatalf("global Tail RPC failed: %v", err)
	}

	var lastPosition uint64
	var received uint64
	var idleTimer *time.Timer
	defer func() {
		if idleTimer != nil {
			idleTimer.Stop()
		}
	}()

	for {
		response, receiveErr := tailStream.Recv()
		if receiveErr != nil {
			if tailCtx.Err() != nil && received == totalExpected {
				break
			}
			t.Fatalf("global Tail Recv failed after %d/%d records: %v", received, totalExpected, receiveErr)
		}
		record := response.GetRecord()
		if record == nil {
			continue
		}

		received++
		if record.Position <= lastPosition {
			t.Fatalf("global Tail position not strictly increasing: previous=%d current=%d", lastPosition, record.Position)
		}
		lastPosition = record.Position

		streamID, parseErr := uuid.FromBytes(record.StreamId)
		if parseErr != nil {
			t.Fatalf("global Tail invalid stream_id bytes at position %d: %v", record.Position, parseErr)
		}
		worker, known := byStream[streamID]
		if !known {
			t.Fatalf("global Tail returned unknown stream %s at position %d", streamID, record.Position)
		}

		expectedSequence := seenByStream[streamID] + 1
		if record.StreamSeq != expectedSequence {
			t.Fatalf("global Tail stream %s sequence gap/duplicate at position %d: got %d, want %d",
				streamID, record.Position, record.StreamSeq, expectedSequence)
		}
		seenByStream[streamID] = record.StreamSeq

		worker.mu.Lock()
		expectedPayload, exists := worker.payloads[record.StreamSeq]
		expectedMaximum := worker.maximumAppended
		worker.mu.Unlock()

		if !exists || record.StreamSeq > expectedMaximum {
			t.Fatalf("global Tail stream %s returned unexpected sequence %d (expectedMaximum=%d)",
				streamID, record.StreamSeq, expectedMaximum)
		}
		if !bytes.Equal(record.Payload, expectedPayload) {
			t.Fatalf("global Tail stream %s sequence %d payload mismatch: got %d bytes, want %d bytes",
				streamID, record.StreamSeq, len(record.Payload), len(expectedPayload))
		}

		if received == totalExpected {
			idleTimer = time.AfterFunc(250*time.Millisecond, cancelTail)
		}
	}

	for _, worker := range workers {
		worker.mu.Lock()
		expectedMaximum := worker.maximumAppended
		ackedLocal := worker.ackedLocal
		ackedWitness := worker.ackedWitness
		ackedPermanent := worker.ackedPermanent
		worker.mu.Unlock()

		got := seenByStream[worker.streamID]
		if got != expectedMaximum {
			t.Fatalf("global Tail stream %s received %d records, expected %d (acked local=%d witness=%d permanent=%d)",
				worker.streamID, got, expectedMaximum, ackedLocal, ackedWitness, ackedPermanent)
		}
	}
}

type walTortureChaos struct {
	t             *testing.T
	bufferProcess *walBufferProcess
	dataDirectory string
	s3Endpoint    string
	workers       []*walTortureWorker
	random        *rand.Rand

	bufferKillCount      int
	clientTeardownCount  int
	s3OutageCount        int
	serverTornCount      int
	clientTornCount      int
	fencingTakeoverCount int
}

type cuttableTCPDialer struct {
	mu          sync.Mutex
	cut         bool
	connections []net.Conn
}

func (d *cuttableTCPDialer) dialOption() grpc.DialOption {
	return grpc.WithContextDialer(func(ctx context.Context, address string) (net.Conn, error) {
		d.mu.Lock()
		if d.cut {
			d.mu.Unlock()
			return nil, errors.New("simulated network partition")
		}
		d.mu.Unlock()

		var dialer net.Dialer
		connection, err := dialer.DialContext(ctx, "tcp", address)
		if err != nil {
			return nil, err
		}

		d.mu.Lock()
		if d.cut {
			d.mu.Unlock()
			errutil.CloseAndLog(connection, "partitioned tcp connection")
			return nil, errors.New("simulated network partition")
		}
		d.connections = append(d.connections, connection)
		d.mu.Unlock()
		return connection, nil
	})
}

func (d *cuttableTCPDialer) cutConnections() {
	d.mu.Lock()
	d.cut = true
	connections := d.connections
	d.connections = nil
	d.mu.Unlock()

	for _, connection := range connections {
		errutil.CloseAndLog(connection, "cut tcp connection")
	}
}

func (d *cuttableTCPDialer) restore() {
	d.mu.Lock()
	d.cut = false
	d.mu.Unlock()
}

func openFencingWriter(ctx context.Context, directory string, streamID uuid.UUID, bufferAddress, clientID string, extraOptions ...client.Option) (client.Stream, error) {
	deadline := time.NewTimer(15 * time.Second)
	defer deadline.Stop()

	openOptions := append([]client.Option{
		client.WithClientID(clientID),
		client.WithMaxSegmentSize(walTortureClientSegmentBytes),
	}, extraOptions...)

	for {
		attemptCtx, cancelAttempt := context.WithTimeout(ctx, 5*time.Second)
		stream, err := client.Open(attemptCtx, directory, streamID, bufferAddress, openOptions...)
		cancelAttempt()
		if err == nil {
			return stream, nil
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		select {
		case <-deadline.C:
			return nil, fmt.Errorf("timed out opening fencing writer %q for stream %s: %w", clientID, streamID, err)
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(150 * time.Millisecond):
		}
	}
}

func verifyNotLeaderError(err error, streamID uuid.UUID, label string) (*client.NotLeaderError, error) {
	if err == nil {
		return nil, fmt.Errorf("%s: expected ErrNotLeader, got nil", label)
	}
	if !errors.Is(err, client.ErrNotLeader) {
		return nil, fmt.Errorf("%s: expected errors.Is(err, client.ErrNotLeader), got: %w", label, err)
	}
	var notLeaderError *client.NotLeaderError
	if !errors.As(err, &notLeaderError) {
		return nil, fmt.Errorf("%s: expected *client.NotLeaderError, got: %w", label, err)
	}
	if notLeaderError.StreamID != streamID {
		return nil, fmt.Errorf("%s: NotLeaderError.StreamID = %s, want %s", label, notLeaderError.StreamID, streamID)
	}
	if notLeaderError.WriterEpoch == 0 || notLeaderError.AcceptedEpoch <= notLeaderError.WriterEpoch {
		return nil, fmt.Errorf("%s: unexpected NotLeaderError epochs (writer=%d accepted=%d)",
			label, notLeaderError.WriterEpoch, notLeaderError.AcceptedEpoch)
	}
	return notLeaderError, nil
}

func verifyWriterTerminallyNotLeader(ctx context.Context, stream client.Stream, streamID uuid.UUID, waitSequence uint64, label string) error {
	if degraded := stream.Degraded(); degraded != nil {
		return fmt.Errorf("%s: expected Degraded() == nil on superseded writer, got: %w", label, degraded)
	}
	if _, err := stream.Append(ctx, []byte("superseded-post-takeover-append")); err == nil {
		return fmt.Errorf("%s: post-takeover Append succeeded unexpectedly", label)
	} else if _, checkErr := verifyNotLeaderError(err, streamID, label+" Append"); checkErr != nil {
		return checkErr
	}
	if err := stream.Wait(ctx, waitSequence, client.Witness, false); err == nil {
		return fmt.Errorf("%s: post-takeover Wait(%d) succeeded unexpectedly", label, waitSequence)
	} else if _, checkErr := verifyNotLeaderError(err, streamID, label+" Wait"); checkErr != nil {
		return checkErr
	}
	if err := stream.Flush(ctx); err == nil {
		return fmt.Errorf("%s: post-takeover Flush succeeded unexpectedly", label)
	} else if _, checkErr := verifyNotLeaderError(err, streamID, label+" Flush"); checkErr != nil {
		return checkErr
	}
	return nil
}

func appendVerifiableRecords(ctx context.Context, stream client.Stream, worker *walTortureWorker, random *rand.Rand, count int) error {
	for i := 0; i < count; i++ {
		worker.mu.Lock()
		nextSequence := worker.maximumAppended + 1
		worker.mu.Unlock()

		payload := buildTorturePayload(worker.seed, worker.streamIndex, nextSequence, 128+random.IntN(1024))
		sequence, err := stream.Append(ctx, payload)
		if err != nil {
			return fmt.Errorf("append sequence %d failed: %w", nextSequence, err)
		}
		if err := stream.Wait(ctx, sequence, client.Witness, false); err != nil {
			return fmt.Errorf("wait Witness for sequence %d failed: %w", sequence, err)
		}
		if err := worker.recordAppend(sequence, payload); err != nil {
			return err
		}
		worker.recordAck(sequence, client.Witness)
	}
	return nil
}

func (c *walTortureChaos) totalWitnessAcks() int64 {
	var sum int64
	for _, worker := range c.workers {
		sum += worker.witnessAckCount.Load()
	}
	return sum
}

func (c *walTortureChaos) waitForWitnessProgress(workloadCtx, testCtx context.Context, minimumDelta int64, timeout time.Duration) (bool, error) {
	target := c.totalWitnessAcks() + minimumDelta
	deadline := time.NewTimer(timeout)
	defer deadline.Stop()
	ticker := time.NewTicker(25 * time.Millisecond)
	defer ticker.Stop()

	for c.totalWitnessAcks() < target {
		select {
		case <-workloadCtx.Done():
			return false, nil
		case <-testCtx.Done():
			return false, testCtx.Err()
		case <-deadline.C:
			return false, fmt.Errorf("timed out waiting for %d witness acks (have delta %d)",
				minimumDelta, c.totalWitnessAcks()-(target-minimumDelta))
		case <-ticker.C:
		}
	}
	return true, nil
}

func (c *walTortureChaos) killAndRestartBuffer(testCtx context.Context, injectTorn bool, tornMode tornRecordMode, triggerFlushBeforeKill bool) error {
	var cancelFlush, waitFlush func()
	if triggerFlushBeforeKill {
		cancelFlush, waitFlush = startAsyncBufferFlush(testCtx, c.bufferProcess.address())
		defer func() {
			if cancelFlush != nil {
				cancelFlush()
				waitFlush()
			}
		}()
		time.Sleep(time.Duration(5+c.random.IntN(25)) * time.Millisecond)
	}

	if err := c.bufferProcess.kill(); err != nil {
		return err
	}
	if cancelFlush != nil {
		cancelFlush()
		waitFlush()
		cancelFlush = nil
	}
	c.bufferKillCount++

	segmentsDirectory := filepath.Join(c.dataDirectory, "segments")
	recoverBefore := 0
	injectedTorn := false
	if injectTorn {
		var err error
		recoverBefore, err = countRecoverBackups(segmentsDirectory, "log")
		if err != nil {
			return err
		}
		injectedPath, err := injectServerTornTrailingRecord(c.dataDirectory, c.workers[0].streamID, tornMode)
		if err != nil {
			return err
		}
		if injectedPath != "" {
			injectedTorn = true
			c.serverTornCount++
			c.t.Logf("Injected server torn trailing record (mode=%d) into %s", tornMode, filepath.Base(injectedPath))
		}
	}

	downPause := time.Duration(100+c.random.IntN(250)) * time.Millisecond
	time.Sleep(downPause)

	if err := c.bufferProcess.start(testCtx); err != nil {
		return fmt.Errorf("restarting wal-buffer after kill #%d: %w", c.bufferKillCount, err)
	}

	if injectedTorn {
		recoverAfter, err := countRecoverBackups(segmentsDirectory, "log")
		if err != nil {
			return err
		}
		if recoverAfter <= recoverBefore {
			return fmt.Errorf("expected server torn-tail recovery backup in %s (before=%d, after=%d)",
				segmentsDirectory, recoverBefore, recoverAfter)
		}
	}
	return nil
}

func (c *walTortureChaos) runClientTeardown(workerIndex int, corruptTail bool) error {
	worker := c.workers[workerIndex]
	closedChannel, doneChannel, sent := worker.requestTeardown(corruptTail, nil)
	if !sent {
		return nil
	}
	select {
	case err := <-closedChannel:
		if err != nil {
			return err
		}
	case <-worker.finished:
		return nil
	}
	select {
	case err := <-doneChannel:
		if err != nil {
			return err
		}
	case <-worker.finished:
		return nil
	}
	c.clientTeardownCount++
	if corruptTail {
		c.clientTornCount++
	}
	return nil
}

func (c *walTortureChaos) runCombinedBufferKillAndClientTeardown(testCtx context.Context, workerIndex int) error {
	// Kill wal-buffer FIRST, then have the client write Local-acknowledged
	// records and close (plus inject a torn trailing record on both server
	// and client segments) so those Local records cannot have reached the
	// buffer before teardown.
	if err := c.bufferProcess.kill(); err != nil {
		return err
	}
	c.bufferKillCount++

	segmentsDirectory := filepath.Join(c.dataDirectory, "segments")
	serverRecoverBefore, err := countRecoverBackups(segmentsDirectory, "log")
	if err != nil {
		return err
	}
	injectedServerPath, err := injectServerTornTrailingRecord(c.dataDirectory, c.workers[0].streamID, tornRecordTruncated)
	if err != nil {
		return err
	}
	if injectedServerPath != "" {
		c.serverTornCount++
		c.t.Logf("Injected server truncated trailing record into %s", filepath.Base(injectedServerPath))
	}

	worker := c.workers[workerIndex]
	holdReopen := make(chan struct{})
	closedChannel, doneChannel, sent := worker.requestTeardown(true, holdReopen)
	if sent {
		select {
		case err := <-closedChannel:
			if err != nil {
				close(holdReopen)
				return fmt.Errorf("client teardown while buffer dead: %w", err)
			}
		case <-worker.finished:
			sent = false
		}
	}

	if err := c.bufferProcess.start(testCtx); err != nil {
		close(holdReopen)
		return fmt.Errorf("restarting wal-buffer after combined kill+teardown: %w", err)
	}

	if injectedServerPath != "" {
		serverRecoverAfter, err := countRecoverBackups(segmentsDirectory, "log")
		if err != nil {
			close(holdReopen)
			return err
		}
		if serverRecoverAfter <= serverRecoverBefore {
			close(holdReopen)
			return fmt.Errorf("expected server torn-tail recovery backup in %s (before=%d, after=%d)",
				segmentsDirectory, serverRecoverBefore, serverRecoverAfter)
		}
	}

	close(holdReopen)
	if sent {
		select {
		case err := <-doneChannel:
			if err != nil {
				return fmt.Errorf("reopening client after combined kill+teardown: %w", err)
			}
		case <-worker.finished:
			return nil
		}
		c.clientTeardownCount++
		c.clientTornCount++
	}
	return nil
}

func (c *walTortureChaos) runFakeS3Outage(workloadCtx, testCtx context.Context, probeWorkerIndex int) error {
	c.t.Logf("Injecting transient fakes3 outage while writes continue...")
	if err := setFakeS3Outage(testCtx, c.s3Endpoint, 30*time.Second); err != nil {
		return err
	}
	outageCleared := false
	defer func() {
		if !outageCleared {
			clearCtx, cancelClear := context.WithTimeout(context.WithoutCancel(c.t.Context()), 5*time.Second)
			defer cancelClear()
			if clearErr := setFakeS3Outage(clearCtx, c.s3Endpoint, 0); clearErr != nil {
				c.t.Logf("failed to clear fakes3 outage in defer: %v", clearErr)
			}
		}
	}()

	probeWorker := c.workers[probeWorkerIndex]
	probeRequest := permanentProbeRequest{
		sequenceChannel: make(chan uint64, 1),
		done:            make(chan error, 1),
	}
	select {
	case probeWorker.probeRequests <- probeRequest:
		probeWorker.interruptWait()
	case <-probeWorker.finished:
		return nil
	}

	// Confirm the probe record reaches Witness durability during the S3 outage.
	select {
	case probeSequence := <-probeRequest.sequenceChannel:
		if probeSequence == 0 {
			return fmt.Errorf("permanent probe failed before reaching Witness during fakes3 outage: %w", <-probeRequest.done)
		}
	case <-probeWorker.finished:
		return nil
	case <-time.After(15 * time.Second):
		return errors.New("timed out waiting for probe record to reach Witness during fakes3 outage")
	}

	// Trigger an explicit Flush RPC while fakes3 is down so wal-buffer exercises
	// its flush-failure rollback and retry path before the outage clears.
	flushCtx, cancelFlush := context.WithTimeout(workloadCtx, 10*time.Second)
	flushErr := callBufferFlush(flushCtx, c.bufferProcess.address())
	cancelFlush()
	if workloadCtx.Err() != nil {
		return nil
	}
	if flushErr == nil {
		return errors.New("StreamServer.Flush succeeded unexpectedly while fakes3 outage was active")
	}

	// Verify Witness writes across streams keep making progress while S3 is down.
	progressed, err := c.waitForWitnessProgress(workloadCtx, testCtx, 12, 10*time.Second)
	if err != nil {
		return fmt.Errorf("Witness writes did not progress during fakes3 outage: %w", err)
	}
	if !progressed {
		return nil
	}

	// Permanent durability must not succeed while fakes3 is unavailable.
	select {
	case probeErr := <-probeRequest.done:
		if probeErr == nil {
			return errors.New("Permanent Wait succeeded unexpectedly while fakes3 outage was active")
		}
		return fmt.Errorf("Permanent Wait failed during fakes3 outage instead of waiting for recovery: %w", probeErr)
	default:
	}

	c.t.Logf("Restoring fakes3 after flush failure and Witness progress during outage...")
	if err := setFakeS3Outage(testCtx, c.s3Endpoint, 0); err != nil {
		return err
	}
	outageCleared = true

	// Verify the blocked Permanent flush recovers once fakes3 returns.
	select {
	case probeErr := <-probeRequest.done:
		if probeErr != nil {
			return fmt.Errorf("Permanent Wait failed to recover after fakes3 outage ended: %w", probeErr)
		}
	case <-probeWorker.finished:
		return nil
	case <-time.After(20 * time.Second):
		return errors.New("timed out waiting for Permanent flush to recover after fakes3 outage ended")
	}

	c.s3OutageCount++
	return nil
}

func (c *walTortureChaos) runCompetingWriterFencing(testCtx context.Context, clientsRoot string, fencingWorker *walTortureWorker) error {
	stepCtx, cancelStep := context.WithTimeout(testCtx, 45*time.Second)
	defer cancelStep()

	streamID := fencingWorker.streamID
	bufferAddress := c.bufferProcess.address()
	clientIDA := fmt.Sprintf("torture-fencing-writer-a-%d", fencingWorker.seed)
	clientIDB := fmt.Sprintf("torture-fencing-writer-b-%d", fencingWorker.seed)
	clientIDC := fmt.Sprintf("torture-fencing-writer-c-%d", fencingWorker.seed)

	var (
		writerA   client.Stream
		writerB   client.Stream
		writerC   client.Stream
		waitGroup sync.WaitGroup
	)
	defer func() {
		cancelStep()
		if writerC != nil {
			errutil.CloseAndLog(writerC, "fencing writer C")
		}
		if writerB != nil {
			errutil.CloseAndLog(writerB, "fencing writer B")
		}
		if writerA != nil {
			errutil.CloseAndLog(writerA, "fencing writer A")
		}
		waitGroup.Wait()
	}()

	// Phase 1: writer A commits records, gets partitioned past --writer-lock-grace,
	// competing writer B takes over, writer A is fenced while B is active, and B
	// survives a real wal-buffer SIGKILL/restart.
	dialerA := &cuttableTCPDialer{}
	var err error
	writerA, err = openFencingWriter(stepCtx, filepath.Join(clientsRoot, "fencing-writer-a"), streamID, bufferAddress, clientIDA,
		client.WithDialOptions(dialerA.dialOption()))
	if err != nil {
		return fmt.Errorf("opening writer A: %w", err)
	}
	if err := appendVerifiableRecords(stepCtx, writerA, fencingWorker, c.random, 4); err != nil {
		return fmt.Errorf("writer A pre-takeover writes: %w", err)
	}

	probeCtx, cancelProbe := context.WithTimeout(stepCtx, 5*time.Second)
	probeStream, probeErr := client.Open(probeCtx, filepath.Join(clientsRoot, "fencing-writer-b-probe"), streamID, bufferAddress,
		client.WithClientID(clientIDB), client.WithMaxSegmentSize(walTortureClientSegmentBytes))
	cancelProbe()
	if probeErr == nil {
		errutil.CloseAndLog(probeStream, "unexpected competing probe stream")
		return errors.New("competing writer B acquired stream while writer A was actively connected")
	}
	if status.Code(probeErr) != codes.Unavailable {
		return fmt.Errorf("expected Unavailable while writer A holds lock, got code=%v err=%w", status.Code(probeErr), probeErr)
	}

	dialerA.cutConnections()
	divergentSequenceA, err := writerA.Append(stepCtx, []byte("fenced-divergent-record-from-writer-A"))
	if err != nil {
		return fmt.Errorf("writer A local divergent append while partitioned: %w", err)
	}
	waitErrorA := make(chan error, 1)
	waitGroup.Add(1)
	go func() {
		defer waitGroup.Done()
		waitErrorA <- writerA.Wait(stepCtx, divergentSequenceA, client.Witness, false)
	}()

	dialerB := &cuttableTCPDialer{}
	writerB, err = openFencingWriter(stepCtx, filepath.Join(clientsRoot, "fencing-writer-b"), streamID, bufferAddress, clientIDB,
		client.WithDialOptions(dialerB.dialOption()))
	if err != nil {
		return fmt.Errorf("opening competing writer B after grace period: %w", err)
	}
	if err := appendVerifiableRecords(stepCtx, writerB, fencingWorker, c.random, 4); err != nil {
		return fmt.Errorf("writer B pre-restart writes: %w", err)
	}

	dialerA.restore()
	select {
	case waitErr := <-waitErrorA:
		if _, err := verifyNotLeaderError(waitErr, streamID, "writer A pending Wait while B active"); err != nil {
			return err
		}
	case <-time.After(15 * time.Second):
		return errors.New("timed out waiting for writer A to fail with ErrNotLeader while writer B is active")
	}
	if err := verifyWriterTerminallyNotLeader(stepCtx, writerA, streamID, divergentSequenceA, "writer A while B active"); err != nil {
		return err
	}

	if err := c.killAndRestartBuffer(testCtx, false, tornRecordTruncated, true); err != nil {
		return fmt.Errorf("SIGKILL/restart wal-buffer while writer B active: %w", err)
	}
	if err := appendVerifiableRecords(stepCtx, writerB, fencingWorker, c.random, 4); err != nil {
		return fmt.Errorf("writer B post-restart writes: %w", err)
	}
	if err := writerB.Flush(stepCtx); err != nil {
		return fmt.Errorf("writer B Flush after wal-buffer restart: %w", err)
	}
	if err := verifyWriterTerminallyNotLeader(stepCtx, writerA, streamID, divergentSequenceA, "writer A after wal-buffer restart"); err != nil {
		return err
	}
	if err := writerA.Close(); err != nil {
		return fmt.Errorf("closing superseded writer A: %w", err)
	}
	writerA = nil

	// Phase 2: partition writer B, let competing writer C take over, flush, and
	// close cleanly, then SIGKILL/restart wal-buffer before restoring writer B so
	// not-leader refusal is verified against the persisted epoch with no active writer.
	dialerB.cutConnections()
	divergentSequenceB, err := writerB.Append(stepCtx, []byte("superseded-divergent-record-from-writer-B"))
	if err != nil {
		return fmt.Errorf("writer B local divergent append while partitioned: %w", err)
	}
	waitErrorB := make(chan error, 1)
	waitGroup.Add(1)
	go func() {
		defer waitGroup.Done()
		waitErrorB <- writerB.Wait(stepCtx, divergentSequenceB, client.Witness, false)
	}()

	writerC, err = openFencingWriter(stepCtx, filepath.Join(clientsRoot, "fencing-writer-c"), streamID, bufferAddress, clientIDC)
	if err != nil {
		return fmt.Errorf("opening competing writer C after grace period: %w", err)
	}
	if err := appendVerifiableRecords(stepCtx, writerC, fencingWorker, c.random, 4); err != nil {
		return fmt.Errorf("writer C post-takeover writes: %w", err)
	}
	if err := writerC.Flush(stepCtx); err != nil {
		return fmt.Errorf("writer C Flush: %w", err)
	}
	fencingWorker.mu.Lock()
	settledSequence := fencingWorker.maximumAppended
	fencingWorker.mu.Unlock()
	fencingWorker.recordAck(settledSequence, client.Permanent)

	if err := writerC.Close(); err != nil {
		return fmt.Errorf("closing writer C: %w", err)
	}
	writerC = nil

	if err := c.killAndRestartBuffer(testCtx, false, tornRecordTruncated, false); err != nil {
		return fmt.Errorf("SIGKILL/restart wal-buffer after writer C closed: %w", err)
	}

	dialerB.restore()
	select {
	case waitErr := <-waitErrorB:
		if _, err := verifyNotLeaderError(waitErr, streamID, "writer B pending Wait after C closed and buffer restarted"); err != nil {
			return err
		}
	case <-time.After(15 * time.Second):
		return errors.New("timed out waiting for writer B to fail with ErrNotLeader after writer C closed and wal-buffer restarted")
	}
	if err := verifyWriterTerminallyNotLeader(stepCtx, writerB, streamID, divergentSequenceB, "writer B after C closed and buffer restarted"); err != nil {
		return err
	}
	if err := writerB.Close(); err != nil {
		return fmt.Errorf("closing superseded writer B: %w", err)
	}
	writerB = nil

	c.fencingTakeoverCount += 2
	return nil
}

func TestWALTortureE2E(t *testing.T) {
	requireE2EGroup(t, "torture")

	configuration := loadWALTortureConfig(t)
	t.Logf("WAL Torture Test: seed=%d duration=%s streams=%d",
		configuration.seed, configuration.duration, configuration.streamCount)

	const bucketName = "wal-torture-bucket"
	s3Endpoint := startFakeS3(t, bucketName)
	walBufferBinary := buildWALBufferBinary(t)

	dataDirectory := t.TempDir()
	clientsRoot := t.TempDir()
	ports := reserveLocalTCPPorts(t, 2)
	grpcPort := ports[0]
	healthPort := ports[1]

	backendURL := fmt.Sprintf(
		"s3://%s/torture?endpoint=%s&region=us-east-1&use_path_style=true",
		bucketName,
		url.QueryEscape(s3Endpoint),
	)

	bufferLogs := &synchronizedLogBuffer{}
	bufferProcess := &walBufferProcess{
		binaryPath:    walBufferBinary,
		dataDirectory: dataDirectory,
		backendURL:    backendURL,
		grpcPort:      grpcPort,
		healthPort:    healthPort,
		logs:          bufferLogs,
	}

	t.Cleanup(func() {
		clearCtx, cancelClear := context.WithTimeout(context.WithoutCancel(t.Context()), 5*time.Second)
		defer cancelClear()
		if err := setFakeS3Outage(clearCtx, s3Endpoint, 0); err != nil {
			t.Logf("cleanup clearing fakes3 outage: %v", err)
		}
		if err := bufferProcess.kill(); err != nil {
			t.Logf("cleanup killing wal-buffer: %v", err)
		}
		if t.Failed() {
			t.Logf("WAL Torture Test FAILED (replay with WAL_TORTURE_SEED=%d WAL_TORTURE_DURATION=%s WAL_TORTURE_STREAMS=%d)\n--- wal-buffer logs ---\n%s",
				configuration.seed, configuration.duration, configuration.streamCount, bufferLogs.String())
		}
	})

	testCtx, cancelTest := context.WithTimeout(t.Context(), configuration.duration+90*time.Second)
	defer cancelTest()

	if err := bufferProcess.start(testCtx); err != nil {
		t.Fatalf("failed to start initial wal-buffer: %v", err)
	}
	t.Logf("Started wal-buffer at %s (healthz :%d) with fakes3 at %s", bufferProcess.address(), healthPort, s3Endpoint)

	workers := make([]*walTortureWorker, configuration.streamCount)
	t.Cleanup(func() {
		for _, worker := range workers {
			if worker == nil {
				continue
			}
			if stream := worker.currentStream(); stream != nil {
				if err := stream.Close(); err != nil {
					t.Logf("cleanup closing stream %s: %v", worker.streamID, err)
				}
			}
		}
	})
	for i := 0; i < configuration.streamCount; i++ {
		streamID := deterministicStreamID(configuration.seed, i)
		clientDirectory := filepath.Join(clientsRoot, streamID.String())
		worker := newWALTortureWorker(i, streamID, clientDirectory, bufferProcess.address(), configuration.seed)
		stream, err := worker.openStreamWithRetry(testCtx)
		if err != nil {
			t.Fatalf("failed to open initial stream %d (%s): %v", i, streamID, err)
		}
		worker.setStream(stream)
		workers[i] = worker
	}

	workloadCtx, cancelWorkload := context.WithTimeout(testCtx, configuration.duration)
	defer cancelWorkload()

	workerErrors := make(chan error, len(workers))
	var workerGroup sync.WaitGroup
	for _, worker := range workers {
		workerGroup.Add(1)
		go func(activeWorker *walTortureWorker) {
			defer workerGroup.Done()
			if err := activeWorker.run(workloadCtx, testCtx); err != nil {
				workerErrors <- err
				cancelWorkload()
			}
		}(worker)
	}

	fencingWorker := newWALTortureWorker(
		configuration.streamCount,
		deterministicStreamID(configuration.seed, configuration.streamCount),
		"",
		bufferProcess.address(),
		configuration.seed,
	)

	chaos := &walTortureChaos{
		t:             t,
		bufferProcess: bufferProcess,
		dataDirectory: dataDirectory,
		s3Endpoint:    s3Endpoint,
		workers:       workers,
		random:        rand.New(rand.NewPCG(uint64(configuration.seed)^0x7777777777777777, 0x5555555555555555)),
	}

	// Execute a deterministic baseline covering every required disruption class,
	// then inject randomized disruptions until workloadCtx expires.
	var chaosErr error
	runChaosStep := func(name string, step func() error) bool {
		if chaosErr != nil || workloadCtx.Err() != nil {
			return false
		}
		t.Logf("Chaos step: %s", name)
		if err := step(); err != nil {
			chaosErr = fmt.Errorf("%s: %w", name, err)
			cancelWorkload()
			return false
		}
		return true
	}

	if runChaosStep("initial warmup writes", func() error {
		_, err := chaos.waitForWitnessProgress(workloadCtx, testCtx, 20, 10*time.Second)
		return err
	}) {
		runChaosStep("SIGKILL wal-buffer mid-flush", func() error {
			return chaos.killAndRestartBuffer(testCtx, false, tornRecordTruncated, true)
		})
	}

	if runChaosStep("post-restart writes", func() error {
		_, err := chaos.waitForWitnessProgress(workloadCtx, testCtx, 15, 15*time.Second)
		return err
	}) {
		runChaosStep("abrupt client teardown while buffer running", func() error {
			return chaos.runClientTeardown(chaos.random.IntN(len(workers)), false)
		})
	}

	runChaosStep("competing-writer fencing across grace period and buffer restart", func() error {
		return chaos.runCompetingWriterFencing(testCtx, clientsRoot, fencingWorker)
	})

	runChaosStep("transient fakes3 outage and recovery", func() error {
		return chaos.runFakeS3Outage(workloadCtx, testCtx, 1+chaos.random.IntN(len(workers)-1))
	})

	if runChaosStep("pre-torn-record writes", func() error {
		_, err := chaos.waitForWitnessProgress(workloadCtx, testCtx, 15, 15*time.Second)
		return err
	}) {
		runChaosStep("combined buffer SIGKILL + torn tails + offline client teardown", func() error {
			return chaos.runCombinedBufferKillAndClientTeardown(testCtx, chaos.random.IntN(len(workers)))
		})
	}

	if runChaosStep("pre-crc-torn writes", func() error {
		_, err := chaos.waitForWitnessProgress(workloadCtx, testCtx, 15, 15*time.Second)
		return err
	}) {
		runChaosStep("SIGKILL wal-buffer mid-flush + CRC-corrupted trailing record", func() error {
			return chaos.killAndRestartBuffer(testCtx, true, tornRecordCorruptedCRC, true)
		})
	}

	for chaosErr == nil && workloadCtx.Err() == nil {
		sleepDuration := time.Duration(400+chaos.random.IntN(800)) * time.Millisecond
		select {
		case <-workloadCtx.Done():
		case <-time.After(sleepDuration):
		}
		if workloadCtx.Err() != nil {
			break
		}

		action := chaos.random.IntN(100)
		switch {
		case action < 45:
			runChaosStep("random SIGKILL wal-buffer", func() error {
				return chaos.killAndRestartBuffer(testCtx, false, tornRecordTruncated, chaos.random.IntN(2) == 0)
			})
		case action < 70:
			runChaosStep("random client teardown", func() error {
				return chaos.runClientTeardown(chaos.random.IntN(len(workers)), chaos.random.IntN(2) == 0)
			})
		case action < 85:
			runChaosStep("random SIGKILL + server torn record", func() error {
				mode := tornRecordTruncated
				if chaos.random.IntN(2) == 0 {
					mode = tornRecordCorruptedCRC
				}
				return chaos.killAndRestartBuffer(testCtx, true, mode, true)
			})
		default:
			runChaosStep("random fakes3 outage", func() error {
				return chaos.runFakeS3Outage(workloadCtx, testCtx, 1+chaos.random.IntN(len(workers)-1))
			})
		}
	}

	workerGroup.Wait()
	close(workerErrors)

	for err := range workerErrors {
		t.Errorf("stream worker error: %v", err)
	}
	if chaosErr != nil {
		t.Errorf("chaos injector error: %v", chaosErr)
	}
	if t.Failed() {
		t.FailNow()
	}

	if chaos.bufferKillCount < 2 {
		t.Fatalf("expected repeated wal-buffer SIGKILL restarts (>= 2), got %d", chaos.bufferKillCount)
	}
	if chaos.clientTeardownCount < 2 {
		t.Fatalf("expected client teardown/reopen cycles (>= 2), got %d", chaos.clientTeardownCount)
	}
	if chaos.s3OutageCount < 1 {
		t.Fatalf("expected at least 1 fakes3 outage and recovery, got %d", chaos.s3OutageCount)
	}
	if chaos.serverTornCount < 1 {
		t.Fatalf("expected at least 1 server torn trailing record injection, got %d", chaos.serverTornCount)
	}
	if chaos.clientTornCount < 1 {
		t.Fatalf("expected at least 1 client torn trailing record injection, got %d", chaos.clientTornCount)
	}
	if chaos.fencingTakeoverCount < 2 {
		t.Fatalf("expected competing-writer fencing takeovers (>= 2), got %d", chaos.fencingTakeoverCount)
	}

	t.Logf("Disruptions finished (kills=%d clientTeardowns=%d s3Outages=%d serverTorn=%d clientTorn=%d fencingTakeovers=%d); settling replication...",
		chaos.bufferKillCount, chaos.clientTeardownCount, chaos.s3OutageCount, chaos.serverTornCount, chaos.clientTornCount, chaos.fencingTakeoverCount)

	settleCtx, cancelSettle := context.WithTimeout(testCtx, 30*time.Second)
	defer cancelSettle()

	var totalRecords uint64
	for _, worker := range workers {
		stream := worker.currentStream()
		if stream == nil {
			t.Fatalf("stream %s has nil handle at settle time", worker.streamID)
		}
		if err := stream.Flush(settleCtx); err != nil {
			t.Fatalf("settling Flush on stream %s failed: %v", worker.streamID, err)
		}
		localWatermark, witnessWatermark, permanentWatermark := stream.Watermarks()
		worker.mu.Lock()
		expectedMaximum := worker.maximumAppended
		worker.mu.Unlock()
		if localWatermark != expectedMaximum || witnessWatermark != expectedMaximum || permanentWatermark != expectedMaximum {
			t.Fatalf("stream %s watermarks did not settle to %d: local=%d witness=%d permanent=%d",
				worker.streamID, expectedMaximum, localWatermark, witnessWatermark, permanentWatermark)
		}
		totalRecords += expectedMaximum
		t.Logf("Stream %d (%s) settled: records=%d localAcks=%d witnessAcks=%d permanentAcks=%d",
			worker.streamIndex, worker.streamID, expectedMaximum,
			worker.localAckCount.Load(), worker.witnessAckCount.Load(), worker.permanentAckCount.Load())
	}

	fencingWorker.mu.Lock()
	fencingTotal := fencingWorker.maximumAppended
	fencingWorker.mu.Unlock()
	totalRecords += fencingTotal
	t.Logf("Fencing stream %d (%s) settled: records=%d takeovers=%d",
		fencingWorker.streamIndex, fencingWorker.streamID, fencingTotal, chaos.fencingTakeoverCount)

	// Verify end-to-end invariants via both per-stream TailStream and global Tail.
	verifyCtx, cancelVerify := context.WithTimeout(testCtx, 30*time.Second)
	defer cancelVerify()

	allWorkers := append(append([]*walTortureWorker(nil), workers...), fencingWorker)
	for _, worker := range allWorkers {
		verifyPerStreamTail(t, verifyCtx, bufferProcess.address(), worker)
	}
	verifyGlobalTail(t, verifyCtx, bufferProcess.address(), allWorkers)

	t.Logf("WAL Torture E2E PASSED: verified %d total records across %d streams (seed=%d)",
		totalRecords, len(allWorkers), configuration.seed)
}
