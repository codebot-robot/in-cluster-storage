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
	"runtime"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	pb "github.com/gke-labs/in-cluster-storage/pkg/api/objectfs/v1alpha1"
	"github.com/gke-labs/in-cluster-storage/pkg/objectfs/blob"
	"golang.org/x/sync/errgroup"
)

type outageSignalingBackend struct {
	ObjectStorageBackend
	outage    atomic.Bool
	putFailed chan struct{}
}

func (b *outageSignalingBackend) PutObject(ctx context.Context, volumeID, key string, data blob.ByteStream) (blob.ObjectVersion, error) {
	if b.outage.Load() && (strings.HasPrefix(key, "packs/") || strings.HasPrefix(key, "blobs/")) {
		select {
		case b.putFailed <- struct{}{}:
		default:
		}
		return blob.ObjectVersion{}, errors.New("simulated prolonged object store outage")
	}
	return b.ObjectStorageBackend.PutObject(ctx, volumeID, key, data)
}

func TestLocalWriteback_StagingCapBackpressureAndRecovery(t *testing.T) {
	ctx := t.Context()
	const (
		volumeID        = "vol-staging-outage-recovery"
		chunkSize       = 64 * 1024
		stagingCapBytes = 4 * chunkSize
		acceptedPreCap  = 4
	)

	backend := &outageSignalingBackend{ObjectStorageBackend: NewMemoryBackend(), putFailed: make(chan struct{}, 64)}
	backend.outage.Store(true)
	server1 := NewTestServer(t, backend,
		WithServerMetadataDir(t.TempDir()),
		WithServerMaxLocalStagingBytes(stagingCapBytes),
		WithServerMaxStagingBytes(stagingCapBytes),
		WithServerSyncCoalesceWindow(10*time.Minute),
	)
	volume := createLocalDurabilityVolume(t, ctx, server1, volumeID)
	volume.setLocalUploadInitialBackoff(5 * time.Millisecond)

	watchStream, err := newWatchTestClient(t, server1).WatchVolume(ctx, &pb.WatchVolumeRequest{VolumeId: volumeID})
	if err != nil {
		t.Fatalf("WatchVolume failed: %v", err)
	}
	waitWatchEvent(t, watchStream, func(event *pb.WatchVolumeResponse) bool {
		return event.GetEventType() == pb.WatchEventType_EVENT_BOOKMARK && event.GetWriteVerifier() == volume.WriteVerifier()
	})

	dataInode := mustCreateFile(t, ctx, server1, volumeID, "data.bin")
	rejectedInode := mustCreateFile(t, ctx, server1, volumeID, "rejected.bin")
	positionBeforeWrites := volume.Position()

	payloads := make([][]byte, acceptedPreCap+1)
	var preCapExpected []byte
	for i := range payloads {
		payloads[i] = makeIncompressiblePayload(chunkSize, uint64(100+i))
		if i < acceptedPreCap {
			response := mustWriteFileDirect(t, ctx, server1, volumeID, dataInode, int64(i*chunkSize), payloads[i])
			if response.GetWriteToken() != uint64(i+1) || response.GetDurableWriteToken() != 0 {
				t.Fatalf("write %d tokens=(%d, %d), want (%d, 0)", i, response.GetWriteToken(), response.GetDurableWriteToken(), i+1)
			}
			preCapExpected = append(preCapExpected, payloads[i]...)
		}
	}

	type writeOutcome struct {
		response *pb.WriteFileResponse
		err      error
	}
	blockedWriteDone := make(chan writeOutcome, 1)
	go func() {
		response, writeErr := server1.WriteFile(ctx, &pb.WriteFileRequest{
			VolumeId: volumeID, Inode: dataInode, Offset: int64(acceptedPreCap * chunkSize), Data: payloads[acceptedPreCap],
		})
		blockedWriteDone <- writeOutcome{response: response, err: writeErr}
	}()

	for attempt := 1; attempt <= 2; attempt++ {
		select {
		case <-backend.putFailed:
		case <-time.After(10 * time.Second):
			t.Fatalf("timed out waiting for failed pack upload attempt %d", attempt)
		}
	}
	select {
	case outcome := <-blockedWriteDone:
		t.Fatalf("backpressured write returned early during outage: response=%v err=%v", outcome.response, outcome.err)
	default:
	}

	shortCtx, cancelShort := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancelShort()
	rejectedResponse, err := server1.WriteFile(shortCtx, &pb.WriteFileRequest{
		VolumeId: volumeID, Inode: rejectedInode, Offset: 0, Data: makeIncompressiblePayload(chunkSize, 999),
	})
	if err != nil || rejectedResponse.GetError() != int32(syscall.ENOSPC) {
		t.Fatalf("overflow WriteFile = (err=%v errno=%d), want ENOSPC (%d)", err, rejectedResponse.GetError(), int32(syscall.ENOSPC))
	}

	if volume.Position() != positionBeforeWrites || volume.DurableWriteToken() != 0 || countVolumePacksInBackend(t, ctx, backend, volumeID) != 0 {
		t.Fatalf("outage invariants violated: position=%d(want %d) durable=%d packs=%d",
			volume.Position(), positionBeforeWrites, volume.DurableWriteToken(), countVolumePacksInBackend(t, ctx, backend, volumeID))
	}
	if staged := server1.Stats().LocalStagingBytes; staged <= 0 || staged > stagingCapBytes+chunkSize {
		t.Fatalf("LocalStagingBytes during outage = %d, want in (0, %d]", staged, stagingCapBytes+chunkSize)
	}
	assertReadFileMatches(t, ctx, server1, volumeID, dataInode, preCapExpected)

	backend.outage.Store(false)
	var unblocked writeOutcome
	select {
	case unblocked = <-blockedWriteDone:
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for backpressured write after backend recovery")
	}
	if unblocked.err != nil || unblocked.response.GetError() != 0 || unblocked.response.GetWriteToken() != uint64(acceptedPreCap+1) {
		t.Fatalf("unblocked WriteFile = (response=%v err=%v), want token %d", unblocked.response, unblocked.err, acceptedPreCap+1)
	}
	waitWatchEvent(t, watchStream, func(event *pb.WatchVolumeResponse) bool {
		return event.GetEventType() == pb.WatchEventType_EVENT_BOOKMARK && event.GetDurableWriteToken() >= uint64(acceptedPreCap)
	})

	lastToken := unblocked.response.GetWriteToken()
	fsyncResponse, err := server1.Fsync(ctx, &pb.FsyncRequest{
		VolumeId: volumeID, Inode: dataInode, Blocking: true, Trigger: pb.FsyncRequest_SYNC_TRIGGER_CLIENT_REQUEST,
	})
	if err != nil || fsyncResponse.GetError() != 0 || fsyncResponse.GetDurableWriteToken() < lastToken {
		t.Fatalf("Fsync after recovery = (err=%v errno=%d durable=%d), want durable >= %d",
			err, fsyncResponse.GetError(), fsyncResponse.GetDurableWriteToken(), lastToken)
	}
	waitForLocalUploadsComplete(t, volume)
	if server1.Stats().LocalStagingBytes != 0 || volume.Position() <= positionBeforeWrites || countVolumePacksInBackend(t, ctx, backend, volumeID) < 2 {
		t.Fatalf("post-recovery state invalid: staged=%d position=%d(before %d) packs=%d",
			server1.Stats().LocalStagingBytes, volume.Position(), positionBeforeWrites, countVolumePacksInBackend(t, ctx, backend, volumeID))
	}
	if err := server1.Close(); err != nil {
		t.Fatalf("server1.Close failed: %v", err)
	}

	server2 := NewTestServer(t, backend, WithServerMetadataDir(t.TempDir()))
	assertReadFileMatches(t, ctx, server2, volumeID, dataInode, append(preCapExpected, payloads[acceptedPreCap]...))
	assertReadFileMatches(t, ctx, server2, volumeID, rejectedInode, nil)
}

func TestMultiVolume_ConcurrentWriteCompactAndEvict(t *testing.T) {
	ctx := t.Context()
	const (
		volumeCount          = 8
		roundsPerVolume      = 5
		chunkSize            = 64 * 1024
		maxLocalStagingBytes = 512 * 1024
		packCacheTargetBytes = 64 * 1024
	)

	backend := newRecordingBackend(NewMemoryBackend())
	server := NewTestServer(t, backend,
		WithServerMetadataDir(t.TempDir()),
		WithServerMaxLocalStagingBytes(maxLocalStagingBytes),
		WithServerLocalPackCacheTargetBytes(packCacheTargetBytes),
	)

	type volumeFixture struct {
		volumeID      string
		volume        *Volume
		inodeID       uint64
		chunks        [][]byte
		fullData      []byte
		writtenLength atomic.Int64
	}
	fixtures := make([]*volumeFixture, volumeCount)
	for i := range fixtures {
		volumeID := fmt.Sprintf("vol-multi-%d", i)
		volume := createLocalDurabilityVolume(t, ctx, server, volumeID)
		inodeID := mustCreateFile(t, ctx, server, volumeID, "stream.bin")
		chunks := make([][]byte, roundsPerVolume)
		var fullData []byte
		for j := range chunks {
			chunks[j] = makeIncompressiblePayload(chunkSize, uint64(1000*(i+1)+j))
			fullData = append(fullData, chunks[j]...)
		}
		fixtures[i] = &volumeFixture{volumeID: volumeID, volume: volume, inodeID: inodeID, chunks: chunks, fullData: fullData}
	}

	var compactions, maxStagedBytes atomic.Int64
	observeStaging := func() {
		for staged := server.Stats().LocalStagingBytes; ; {
			previous := maxStagedBytes.Load()
			if staged <= previous || maxStagedBytes.CompareAndSwap(previous, staged) {
				return
			}
		}
	}
	compactVolume := func(callCtx context.Context, volumeID string) error {
		response, err := server.CompactPacks(callCtx, &pb.CompactPacksRequest{
			VolumeId: volumeID, MaxInputPackBytes: 256 * 1024, TargetPackBytes: 2 * 1024 * 1024,
		})
		if err != nil {
			return err
		}
		if response.GetOutputPackKey() != "" {
			compactions.Add(1)
		}
		return nil
	}

	writers, writerCtx := errgroup.WithContext(ctx)
	backgroundCancelCtx, stopBackground := context.WithCancel(writerCtx)
	defer stopBackground()
	background, backgroundCtx := errgroup.WithContext(backgroundCancelCtx)

	background.Go(func() error {
		for backgroundCtx.Err() == nil {
			server.runPackCacheEvictionPass(backgroundCtx)
			observeStaging()
			runtime.Gosched()
		}
		return nil
	})
	background.Go(func() error {
		for backgroundCtx.Err() == nil {
			for _, fixture := range fixtures {
				if backgroundCtx.Err() != nil {
					return nil
				}
				if err := compactVolume(backgroundCtx, fixture.volumeID); err != nil {
					if backgroundCtx.Err() != nil {
						return nil
					}
					return fmt.Errorf("CompactPacks(%s): %w", fixture.volumeID, err)
				}
			}
			runtime.Gosched()
		}
		return nil
	})

	for _, fixture := range fixtures {
		writers.Go(func() error {
			for i := 0; i < roundsPerVolume && writerCtx.Err() == nil; i++ {
				offset := int64(i * chunkSize)
				writeResponse, err := server.WriteFile(writerCtx, &pb.WriteFileRequest{
					VolumeId: fixture.volumeID, Inode: fixture.inodeID, Offset: offset, Data: fixture.chunks[i],
				})
				if err != nil || writeResponse.GetError() != 0 {
					return fmt.Errorf("WriteFile(%s, round=%d): err=%v code=%d", fixture.volumeID, i, err, writeResponse.GetError())
				}
				fixture.writtenLength.Store(offset + int64(chunkSize))
				observeStaging()

				fsyncResponse, err := server.Fsync(writerCtx, &pb.FsyncRequest{
					VolumeId: fixture.volumeID, Inode: fixture.inodeID, Blocking: true, Trigger: pb.FsyncRequest_SYNC_TRIGGER_CLIENT_REQUEST,
				})
				if err != nil || fsyncResponse.GetError() != 0 {
					return fmt.Errorf("Fsync(%s, round=%d): err=%v code=%d", fixture.volumeID, i, err, fsyncResponse.GetError())
				}
			}
			return nil
		})
		background.Go(func() error {
			for backgroundCtx.Err() == nil {
				readable := fixture.writtenLength.Load()
				if readable == 0 {
					runtime.Gosched()
					continue
				}
				readResponse, err := server.ReadFile(backgroundCtx, &pb.ReadFileRequest{
					VolumeId: fixture.volumeID, Inode: fixture.inodeID, Offset: 0, Size: readable,
				})
				if err != nil || readResponse.GetError() != 0 {
					if backgroundCtx.Err() != nil {
						return nil
					}
					return fmt.Errorf("ReadFile(%s, len=%d): err=%v code=%d", fixture.volumeID, readable, err, readResponse.GetError())
				}
				if !bytes.Equal(readResponse.GetData(), fixture.fullData[:readable]) {
					return fmt.Errorf("ReadFile(%s, len=%d) content corruption", fixture.volumeID, readable)
				}
			}
			return nil
		})
	}

	writeErr := writers.Wait()
	stopBackground()
	backgroundErr := background.Wait()
	if writeErr != nil {
		t.Fatal(writeErr)
	}
	if backgroundErr != nil {
		t.Fatal(backgroundErr)
	}

	for _, fixture := range fixtures {
		if err := compactVolume(ctx, fixture.volumeID); err != nil {
			t.Fatalf("final CompactPacks(%s): %v", fixture.volumeID, err)
		}
	}
	server.runPackCacheEvictionPass(ctx)

	const stagingUpperBound = maxLocalStagingBytes + volumeCount*(chunkSize+16*1024)
	if compactions.Load() == 0 {
		t.Fatal("expected at least one pack compaction across the 8 volumes")
	}
	if cacheBytes := server.Stats().LocalPackCacheBytes; cacheBytes > packCacheTargetBytes {
		t.Fatalf("LocalPackCacheBytes after eviction = %d, want <= %d", cacheBytes, packCacheTargetBytes)
	}
	if peak := maxStagedBytes.Load(); peak > stagingUpperBound {
		t.Fatalf("peak LocalStagingBytes = %d, exceeded bound %d", peak, stagingUpperBound)
	}
	if staged := server.Stats().LocalStagingBytes; staged != 0 {
		t.Fatalf("LocalStagingBytes after drain = %d, want 0", staged)
	}
	for _, fixture := range fixtures {
		if remaining := fixture.volume.UnuploadedPackBytes(); remaining != 0 {
			t.Fatalf("volume %s UnuploadedPackBytes = %d, want 0", fixture.volumeID, remaining)
		}
		assertReadFileMatches(t, ctx, server, fixture.volumeID, fixture.inodeID, fixture.fullData)
	}

	backend.mu.Lock()
	packGets := backend.packGetCalls
	backend.mu.Unlock()
	if packGets == 0 {
		t.Fatal("expected remote pack GetObject calls after cache eviction")
	}
}
