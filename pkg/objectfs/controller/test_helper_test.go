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
	"os"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	pb "github.com/gke-labs/in-cluster-storage/pkg/api/objectfs/v1alpha1"
	"github.com/gke-labs/in-cluster-storage/pkg/wal/buffer/buffertest"
	walclient "github.com/gke-labs/in-cluster-storage/pkg/wal/client"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"
)

// NewTestServer constructs a Server configured for testing with an in-process WAL buffer over bufconn,
// skipping per-record WAL fsync.
// The production controller binary uses NewServer, which always retains per-record fsync.
func NewTestServer(t testing.TB, backend ObjectStorageBackend, opts ...ServerOption) *Server {
	server := newTestServerWithoutCleanup(t, backend, opts...)
	t.Cleanup(func() {
		if err := server.Close(); err != nil {
			t.Errorf("server.Close failed on test cleanup: %v", err)
		}
	})
	return server
}

// newTestServerWithoutCleanup constructs and starts a test Server without registering
// server.Close in t.Cleanup, for tests that must skip Close after detecting a deadlock.
func newTestServerWithoutCleanup(t testing.TB, backend ObjectStorageBackend, opts ...ServerOption) *Server {
	var server *Server
	if target := InspectServerTarget(opts...); target != "" {
		metadataDir := t.TempDir()
		opts = append([]ServerOption{
			WithServerWithoutFsync(),
			WithServerMetadataDir(metadataDir),
		}, opts...)
		server = NewServer(backend, opts...)
	} else {
		ctx := t.Context()
		bt, cleanup := buffertest.Start(ctx, t, buffertest.WithBackend(backend))
		walDir, err := os.MkdirTemp("", "controllertest-wal-*")
		if err != nil {
			panic(err)
		}
		t.Cleanup(func() {
			if err := os.RemoveAll(walDir); err != nil {
				t.Errorf("failed to remove test walDir %s: %v", walDir, err)
			}
		})

		metadataDir := t.TempDir()

		testOpts := []ServerOption{
			WithServerWAL(walDir, bt.Target, walclient.Witness),
			WithServerWALClient(bt.Client),
			WithServerWALDialOptions(bt.DialOpts...),
			WithServerWithoutFsync(),
			WithServerMetadataDir(metadataDir),
			WithServerTestCleanup(cleanup),
		}
		testOpts = append(testOpts, opts...)
		server = NewServer(backend, testOpts...)
	}

	if err := server.Start(t.Context()); err != nil {
		t.Fatalf("server.Start failed: %v", err)
	}
	return server
}

func TestNewTestServer_CleanupWaitsForBufferLoops(t *testing.T) {
	t.Run("subtest_without_explicit_close", func(t *testing.T) {
		backend := NewMemoryBackend()
		_ = NewTestServer(t, backend)
	})

	// After subtest completion, its t.Cleanup must have stopped the WAL buffer.
	buf := make([]byte, 1<<20)
	n := runtime.Stack(buf, true)
	stacks := string(buf[:n])

	if strings.Contains(stacks, "periodicFlushLoop") {
		t.Fatalf("periodicFlushLoop still running after test return:\n%s", stacks)
	}
	if strings.Contains(stacks, "groupCommitLoop") {
		t.Fatalf("groupCommitLoop still running after test return:\n%s", stacks)
	}
}

func TestNewTestServer_CleanupClosesWALClientStreams(t *testing.T) {
	stackBuffer := make([]byte, 1<<20)
	stackLength := runtime.Stack(stackBuffer, true)
	before := strings.Count(string(stackBuffer[:stackLength]), "backgroundReplicationLoop")

	t.Run("subtest_without_explicit_close", func(t *testing.T) {
		ctx := t.Context()
		backend := NewMemoryBackend()
		server := NewTestServer(t, backend)
		response, err := server.CreateFile(ctx, &pb.CreateFileRequest{
			VolumeId:    "test-leak-vol",
			ParentInode: 1,
			Name:        "leak.txt",
			Mode:        0644,
		})
		if err != nil || response.GetError() != 0 {
			t.Fatalf("CreateFile failed: %v (code %d)", err, response.GetError())
		}
	})

	stackLength = runtime.Stack(stackBuffer, true)
	stacks := string(stackBuffer[:stackLength])

	if before == 0 {
		if strings.Contains(stacks, "backgroundReplicationLoop") {
			t.Fatalf("backgroundReplicationLoop still running after test return:\n%s", stacks)
		}
	} else if strings.Count(stacks, "backgroundReplicationLoop") > before {
		t.Fatalf("backgroundReplicationLoop still running after test return:\n%s", stacks)
	}
}

func (v *Volume) evictAllUploadedPacksForTest() {
	if v.server == nil {
		v.stagingMu.Lock()
		for packID, packInfo := range v.packs {
			if packInfo.state == packUploaded && packInfo.liveReferences <= 0 {
				v.deletePackLocked(context.Background(), packID)
			}
		}
		v.stagingMu.Unlock()
		return
	}

	server := v.server
	server.diskLimits.mu.Lock()
	originalTarget := server.diskLimits.packCacheTargetBytes
	server.diskLimits.mu.Unlock()
	defer func() {
		server.diskLimits.mu.Lock()
		server.diskLimits.packCacheTargetBytes = originalTarget
		server.diskLimits.mu.Unlock()
	}()

	for {
		server.diskLimits.mu.Lock()
		currentTotal := server.diskLimits.packCacheBytes
		if currentTotal <= 0 {
			server.diskLimits.mu.Unlock()
			break
		}
		server.diskLimits.packCacheTargetBytes = currentTotal - 1
		server.diskLimits.mu.Unlock()

		candidates := server.collectEvictablePackCandidates(context.Background())
		var candidate *evictablePackCandidate
		for i := range candidates {
			if candidates[i].volume == v {
				candidate = &candidates[i]
				break
			}
		}
		if candidate == nil {
			break
		}
		evicted, _ := server.evictCandidatePack(context.Background(), *candidate)
		if !evicted {
			break
		}
	}
}

// metricCounterWatcher is a test-only OpenTelemetry MeterProvider that tracks Int64Counter totals
// and notifies waiters via a broadcast channel on every Add without polling.
type metricCounterWatcher struct {
	noop.MeterProvider
	mu      sync.Mutex
	counts  map[string]int64
	changed chan struct{}
}

type metricCounterWatcherMeter struct {
	noop.Meter
	watcher *metricCounterWatcher
}

type metricCounterWatcherInt64Counter struct {
	noop.Int64Counter
	watcher *metricCounterWatcher
	name    string
}

// watchMetricCounters installs a metricCounterWatcher as the global MeterProvider and restores the
// previous provider on cleanup (call before NewTestServer so servers stop first). Must not be used
// from parallel tests; OTel's default provider delegates once to the first set provider, so after
// the first test restoring it keeps forwarding to that watcher until another provider is installed.
func watchMetricCounters(t *testing.T) *metricCounterWatcher {
	t.Helper()
	watcher := &metricCounterWatcher{
		counts:  make(map[string]int64),
		changed: make(chan struct{}),
	}
	previousProvider := otel.GetMeterProvider()
	otel.SetMeterProvider(watcher)
	t.Cleanup(func() {
		otel.SetMeterProvider(previousProvider)
	})
	return watcher
}

func (w *metricCounterWatcher) Meter(name string, options ...metric.MeterOption) metric.Meter {
	return metricCounterWatcherMeter{watcher: w}
}

func (m metricCounterWatcherMeter) Int64Counter(name string, options ...metric.Int64CounterOption) (metric.Int64Counter, error) {
	return metricCounterWatcherInt64Counter{watcher: m.watcher, name: name}, nil
}

func (c metricCounterWatcherInt64Counter) Add(ctx context.Context, increment int64, options ...metric.AddOption) {
	c.watcher.mu.Lock()
	c.watcher.counts[c.name] += increment
	close(c.watcher.changed)
	c.watcher.changed = make(chan struct{})
	c.watcher.mu.Unlock()
}

func (w *metricCounterWatcher) count(name string) int64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.counts[name]
}

func (w *metricCounterWatcher) waitForCount(t *testing.T, name string, target int64) {
	t.Helper()
	timer := time.NewTimer(5 * time.Second)
	defer timer.Stop()
	for {
		w.mu.Lock()
		current := w.counts[name]
		changed := w.changed
		w.mu.Unlock()
		if current >= target {
			return
		}
		select {
		case <-changed:
		case <-timer.C:
			t.Fatalf("timed out waiting for metric %s >= %d (current: %d)", name, target, current)
		}
	}
}
