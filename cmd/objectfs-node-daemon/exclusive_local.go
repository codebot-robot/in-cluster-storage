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

package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	pb "github.com/gke-labs/in-cluster-storage/pkg/api/objectfs/v1alpha1"
	"github.com/gke-labs/in-cluster-storage/pkg/errutil"
	"github.com/gke-labs/in-cluster-storage/pkg/grpcutil"
	"github.com/gke-labs/in-cluster-storage/pkg/objectfs/volumemode"
	"github.com/gke-labs/in-cluster-storage/pkg/scoped"
	"github.com/gke-labs/in-cluster-storage/pkg/tempfile"
	"golang.org/x/sys/unix"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// requestedCheckpointTimeout bounds a controller-requested checkpoint replay
// to match the controller's 60s wait for AckCheckpoint.
const requestedCheckpointTimeout = 60 * time.Second

const (
	mountMetadataFile            = "mount.json"
	legacyModeFile               = "mode"
	legacyVolumeIDFile           = "volume_id"
	legacyCheckpointIntervalFile = "checkpoint_interval"
	legacyTargetPathFile         = "target_path"
)

type mountMetadata struct {
	Mode               string
	VolumeID           string
	TargetPath         string
	CheckpointInterval time.Duration
	HoldGeneration     uint64
}

type mountMetadataRecord struct {
	Mode               string `json:"mode,omitempty"`
	VolumeID           string `json:"volume_id,omitempty"`
	TargetPath         string `json:"target_path,omitempty"`
	CheckpointInterval string `json:"checkpoint_interval,omitempty"`
	HoldGeneration     uint64 `json:"hold_generation,omitempty"`
}

func saveMountMetadata(ctx context.Context, volumeDirectory string, metadata mountMetadata) error {
	record := mountMetadataRecord{
		Mode:               metadata.Mode,
		VolumeID:           metadata.VolumeID,
		TargetPath:         metadata.TargetPath,
		CheckpointInterval: metadata.CheckpointInterval.String(),
		HoldGeneration:     metadata.HoldGeneration,
	}
	data, err := json.MarshalIndent(record, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal mount metadata: %w", err)
	}

	tempFile, err := tempfile.Create(volumeDirectory, ".mount.json.tmp-*")
	if err != nil {
		return fmt.Errorf("create temp mount metadata in %s: %w", volumeDirectory, err)
	}
	defer tempFile.CloseAndLog(ctx)

	if _, err := tempFile.Write(data); err != nil {
		return fmt.Errorf("write temp mount metadata: %w", err)
	}
	if err := tempFile.Chmod(0644); err != nil {
		return fmt.Errorf("chmod temp mount metadata: %w", err)
	}
	if err := tempFile.Sync(); err != nil {
		return fmt.Errorf("sync temp mount metadata: %w", err)
	}

	targetPath := filepath.Join(volumeDirectory, mountMetadataFile)
	if err := tempFile.RenameTo(targetPath); err != nil {
		return fmt.Errorf("rename temp mount metadata to %s: %w", targetPath, err)
	}
	if err := tempFile.Close(); err != nil {
		return fmt.Errorf("close temp mount metadata: %w", err)
	}
	return nil
}

func loadMountMetadata(ctx context.Context, volumeDirectory string) (mountMetadata, bool, error) {
	metadataPath := filepath.Join(volumeDirectory, mountMetadataFile)
	data, err := os.ReadFile(metadataPath)
	if err == nil {
		var record mountMetadataRecord
		if unmarshalErr := json.Unmarshal(data, &record); unmarshalErr != nil {
			return mountMetadata{}, false, fmt.Errorf("unmarshal mount metadata %s: %w", metadataPath, unmarshalErr)
		}
		return mountMetadata{
			Mode:               strings.TrimSpace(record.Mode),
			VolumeID:           strings.TrimSpace(record.VolumeID),
			TargetPath:         strings.TrimSpace(record.TargetPath),
			CheckpointInterval: parseCheckpointInterval(ctx, strings.TrimSpace(record.CheckpointInterval)),
			HoldGeneration:     record.HoldGeneration,
		}, true, nil
	}
	if !os.IsNotExist(err) {
		return mountMetadata{}, false, fmt.Errorf("read mount metadata %s: %w", metadataPath, err)
	}

	// Fall back to legacy individual metadata files created before mount.json consolidation.
	mode := readTrimmedFile(ctx, filepath.Join(volumeDirectory, legacyModeFile))
	volumeID := readTrimmedFile(ctx, filepath.Join(volumeDirectory, legacyVolumeIDFile))
	targetPath := readTrimmedFile(ctx, filepath.Join(volumeDirectory, legacyTargetPathFile))
	rawInterval := readTrimmedFile(ctx, filepath.Join(volumeDirectory, legacyCheckpointIntervalFile))
	if mode == "" && volumeID == "" && targetPath == "" && rawInterval == "" {
		return mountMetadata{}, false, nil
	}
	return mountMetadata{
		Mode:               mode,
		VolumeID:           volumeID,
		TargetPath:         targetPath,
		CheckpointInterval: parseCheckpointInterval(ctx, rawInterval),
	}, true, nil
}

func isExclusiveLocalDir(ctx context.Context, volumeDir string) bool {
	if fi, err := os.Stat(filepath.Join(volumeDir, "upper")); err == nil && fi.IsDir() {
		return true
	}
	metadata, found, err := loadMountMetadata(ctx, volumeDir)
	if err != nil {
		scoped.Log(ctx).Info("failed to load mount metadata while checking volume mode", "path", volumeDir, "err", err)
		return false
	}
	return found && metadata.Mode == volumemode.String(pb.VolumeMode_EXCLUSIVE_LOCAL)
}

func isUpperNonEmpty(upperPath string) (bool, error) {
	f, err := os.Open(upperPath)
	if err != nil {
		if os.IsNotExist(err) {
			return false, nil
		}
		return false, err
	}
	defer errutil.CloseAndLog(f, "upper directory")

	names, err := f.Readdirnames(1)
	if err != nil && err.Error() != "EOF" {
		return false, err
	}
	return len(names) > 0, nil
}

func isNotMountPoint(path string) (bool, error) {
	stat, err := os.Stat(path)
	if err != nil {
		if os.IsNotExist(err) {
			return true, nil
		}
		return false, err
	}
	parentPath := filepath.Dir(path)
	parentStat, err := os.Stat(parentPath)
	if err != nil {
		return false, err
	}
	return stat.Sys().(*syscall.Stat_t).Dev == parentStat.Sys().(*syscall.Stat_t).Dev, nil
}

func unmountTarget(ctx context.Context, targetPath string) error {
	if err := syscall.Unmount(targetPath, 0); err != nil {
		if err == syscall.EBUSY {
			scoped.Log(ctx).Info("target path busy, attempting lazy unmount (MNT_DETACH)", "target", targetPath, "err", err)
			if detachErr := syscall.Unmount(targetPath, syscall.MNT_DETACH); detachErr != nil && detachErr != syscall.EINVAL && detachErr != syscall.ENOENT {
				return fmt.Errorf("failed to lazy unmount %s: %w", targetPath, detachErr)
			}
		} else if err != syscall.EINVAL && err != syscall.ENOENT {
			return fmt.Errorf("failed to unmount %s: %w", targetPath, err)
		}
	}
	return nil
}

// parseMountGroup parses the volume mount group from capability.
// It returns the group ID and true if a valid group was specified, false if unspecified,
// or an InvalidArgument error if the group is not a valid 32-bit unsigned numeric group ID
// or is 4294967295 (which corresponds to -1 in chown).
func parseMountGroup(capability *csi.VolumeCapability) (groupID uint32, present bool, err error) {
	if capability == nil || capability.GetMount() == nil || capability.GetMount().GetVolumeMountGroup() == "" {
		return 0, false, nil
	}
	mountGroup := capability.GetMount().GetVolumeMountGroup()
	parsed, parseErr := strconv.ParseUint(mountGroup, 10, 32)
	if parseErr != nil || parsed == 4294967295 {
		return 0, false, status.Errorf(codes.InvalidArgument, "invalid volume mount group %q", mountGroup)
	}
	return uint32(parsed), true, nil
}

// applyMountGroup changes the group ownership of targetPath to groupID,
// and sets the group-write and setgid permission bits.
//
// CSI specification for VolumeCapability.MountVolume.volume_mount_group
// (https://github.com/container-storage-interface/spec/blob/master/spec.md):
//
//	"If SP has VOLUME_MOUNT_GROUP node capability and CO provides this field then
//	SP MUST ensure that the volume_mount_group parameter is passed as the group
//	identifier to the underlying operating system mount system call, with the
//	understanding that the set of available mount call parameters and/or mount
//	implementations may vary across operating systems. Additionally, new file
//	and/or directory entries written to the underlying filesystem SHOULD be
//	permission-labeled in such a manner, unless otherwise modified by a workload,
//	that they are both readable and writable by said mount group identifier."
//
// An overlay mount has no group option, so the group cannot be passed to the mount
// call. The setgid, group-writable root is how new entries come to be readable and
// writable by the group.
func applyMountGroup(targetPath string, groupID uint32) error {
	if err := os.Chown(targetPath, -1, int(groupID)); err != nil {
		return fmt.Errorf("failed to chown %s to group %d: %w", targetPath, groupID, err)
	}
	fileInfo, err := os.Stat(targetPath)
	if err != nil {
		return fmt.Errorf("failed to stat %s: %w", targetPath, err)
	}
	stat, ok := fileInfo.Sys().(*syscall.Stat_t)
	if !ok {
		return fmt.Errorf("stat %s: failed to get sys Stat_t", targetPath)
	}
	mode := (stat.Mode & 07777) | 0020 | 02000
	if err := unix.Chmod(targetPath, mode); err != nil {
		return fmt.Errorf("failed to chmod %s: %w", targetPath, err)
	}
	return nil
}

func (d *objectFSDriver) publishExclusiveLocal(ctx context.Context, req *csi.NodePublishVolumeRequest, volumeID string) (*csi.NodePublishVolumeResponse, error) {
	log := scoped.Log(ctx).WithValues("volume", volumeID)
	ctx = scoped.WithLog(ctx, log)
	targetPath := req.GetTargetPath()
	mountID := targetPath
	log.Info("publishing ObjectFS volume in exclusive-local mode", "target", targetPath)

	notMnt, err := isNotMountPoint(targetPath)
	if err != nil {
		return nil, fmt.Errorf("failed to check if %s is a mount point: %w", targetPath, err)
	}
	if !notMnt {
		log.Info("volume already mounted", "target", targetPath)
		return &csi.NodePublishVolumeResponse{}, nil
	}

	groupID, groupPresent, err := parseMountGroup(req.GetVolumeCapability())
	if err != nil {
		return nil, err
	}

	volumeDir := filepath.Join(d.cacheDir, volumeID)
	lowerPath := filepath.Join(volumeDir, "lower")
	upperPath := filepath.Join(volumeDir, "upper")
	workPath := filepath.Join(volumeDir, "work")

	client, err := d.getClient(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to get controller client: %w", err)
	}

	// 1. Acquire exclusive hold from controller before touching local state or materialising.
	// If another node holds the lease, controller returns codes.Aborted, which we surface as
	// a retryable CSI error so kubelet retries publish with backoff.
	acquireRequest := &pb.AcquireExclusiveRequest{
		VolumeId: volumeID,
		NodeId:   d.nodeID,
		MountId:  mountID,
	}
	acqResp, err := grpcutil.Retry(ctx, func(ctx context.Context) (*pb.AcquireExclusiveResponse, error) {
		return client.AcquireExclusive(ctx, acquireRequest)
	})
	if err != nil {
		st, ok := status.FromError(err)
		if ok && st.Code() == codes.Aborted {
			log.Info("volume is held by another node, retrying publish", "err", err)
			return nil, err
		}
		return nil, fmt.Errorf("failed to acquire exclusive hold for volume %s: %w", volumeID, err)
	}
	holdGeneration := acqResp.GetHold().GetGeneration()
	log.Info("acquired exclusive hold",
		"node", d.nodeID, "mount", mountID, "generation", holdGeneration,
		"leaseExpiry", acqResp.GetHold().GetLeaseExpiry().AsTime().Format(time.RFC3339))

	var publishSuccess bool
	defer func() {
		if !publishSuccess {
			relCtx, relCancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer relCancel()
			releaseRequest := &pb.ReleaseExclusiveRequest{
				VolumeId:       volumeID,
				NodeId:         d.nodeID,
				MountId:        mountID,
				HoldGeneration: holdGeneration,
			}
			if _, relErr := grpcutil.Retry(relCtx, func(ctx context.Context) (*pb.ReleaseExclusiveResponse, error) {
				return client.ReleaseExclusive(ctx, releaseRequest)
			}); relErr != nil {
				log.Info("failed to release hold on publish failure", "mount", mountID, "err", relErr)
			}
		}
	}()

	// Check if a previous session left an uncommitted upper layer (e.g. from a failed checkpoint)
	if hasLeftover, err := isUpperNonEmpty(upperPath); err != nil {
		return nil, fmt.Errorf("failed to inspect upper directory at %s: %w", upperPath, err)
	} else if hasLeftover {
		log.Info("found non-empty upper directory from previous uncommitted session, replaying checkpoint first", "path", upperPath)
		if _, commitErr := commitUpper(ctx, client, volumeID, volumeDir, holdGeneration); commitErr != nil {
			// On failure, leave upper intact and fail publish naming upperPath
			return nil, fmt.Errorf("failed to recover and commit leftover upper layer from previous session at %s: %w", upperPath, commitErr)
		}
		log.Info("successfully recovered and committed leftover upper layer from previous session")
		// After successful recovery, wipe volumeDir clean to materialise fresh
		if err := os.RemoveAll(volumeDir); err != nil {
			return nil, fmt.Errorf("failed to cleanup volume directory %s after recovery: %w", volumeDir, err)
		}
	}

	if err := os.MkdirAll(lowerPath, 0755); err != nil {
		return nil, fmt.Errorf("failed to create lower path %s: %w", lowerPath, err)
	}
	if err := os.MkdirAll(upperPath, 0755); err != nil {
		return nil, fmt.Errorf("failed to create upper path %s: %w", upperPath, err)
	}
	if err := os.MkdirAll(workPath, 0755); err != nil {
		return nil, fmt.Errorf("failed to create work path %s: %w", workPath, err)
	}

	// Parse checkpointInterval from volume context (e.g. "10s", "1m"). Default off (0).
	var checkpointInterval time.Duration
	if intervalString, ok := req.GetVolumeContext()["checkpointInterval"]; ok && intervalString != "" {
		if parsed, parseErr := time.ParseDuration(intervalString); parseErr == nil && parsed > 0 {
			checkpointInterval = parsed
		} else if parseErr != nil {
			log.Info("invalid checkpointInterval", "checkpointInterval", intervalString, "err", parseErr)
		}
	}

	if err := saveMountMetadata(ctx, volumeDir, mountMetadata{
		Mode:               volumemode.String(pb.VolumeMode_EXCLUSIVE_LOCAL),
		VolumeID:           volumeID,
		TargetPath:         targetPath,
		CheckpointInterval: checkpointInterval,
		HoldGeneration:     holdGeneration,
	}); err != nil {
		return nil, fmt.Errorf("failed to write mount metadata: %w", err)
	}

	if err := d.materialiseVolume(ctx, client, volumeID, lowerPath); err != nil {
		return nil, fmt.Errorf("failed to materialise volume %s: %w", volumeID, err)
	}

	if err := os.MkdirAll(targetPath, 0755); err != nil {
		return nil, fmt.Errorf("failed to create target path %s: %w", targetPath, err)
	}

	opts := fmt.Sprintf("lowerdir=%s,upperdir=%s,workdir=%s", lowerPath, upperPath, workPath)
	if err := syscall.Mount("overlay", targetPath, "overlay", 0, opts); err != nil {
		return nil, fmt.Errorf("failed to mount overlayfs at %s: %w", targetPath, err)
	}

	if groupPresent {
		if err := applyMountGroup(targetPath, groupID); err != nil {
			if unmountErr := unmountTarget(ctx, targetPath); unmountErr != nil {
				log.Error(unmountErr, "failed to unmount target after mount group failure", "target", targetPath)
			}
			return nil, err
		}
	}

	d.registerExclusiveLocalMount(client, volumeID, targetPath, volumeDir, mountID, checkpointInterval, holdGeneration)
	publishSuccess = true

	log.Info("successfully mounted ObjectFS exclusive-local volume", "target", targetPath)
	return &csi.NodePublishVolumeResponse{}, nil
}

func (d *objectFSDriver) registerExclusiveLocalMount(
	client pb.ObjectFSControllerClient,
	volumeID, targetPath, volumeDir, mountID string,
	checkpointInterval time.Duration,
	holdGeneration uint64,
) {
	var syncWg sync.WaitGroup
	mountLogger := scoped.Log(context.Background()).WithValues("volume", volumeID, "target", targetPath)
	watchCtx, cancel := context.WithCancel(scoped.WithLog(context.Background(), mountLogger))
	var renewWg sync.WaitGroup
	renewCtx, renewCancel := context.WithCancel(scoped.WithLog(context.Background(), mountLogger))
	d.startExclusiveLocalSync(watchCtx, &syncWg, renewCtx, &renewWg, client, volumeID, volumeDir, mountID, checkpointInterval, holdGeneration)

	d.mu.Lock()
	if old, ok := d.mounts[targetPath]; ok {
		if old.cancelFunc != nil {
			old.cancelFunc()
		}
		if old.syncWg != nil {
			old.syncWg.Wait()
		}
		if old.renewCancel != nil {
			old.renewCancel()
		}
		if old.renewWg != nil {
			old.renewWg.Wait()
		}
		if old.server != nil {
			if unmountErr := old.server.Unmount(); unmountErr != nil {
				mountLogger.Info("failed to unmount previous mount", "err", unmountErr)
			}
		}
	}
	d.mounts[targetPath] = &activeMount{
		volumeID:       volumeID,
		mode:           volumemode.String(pb.VolumeMode_EXCLUSIVE_LOCAL),
		volumeDir:      volumeDir,
		mountID:        mountID,
		holdGeneration: holdGeneration,
		cancelFunc:     cancel,
		syncWg:         &syncWg,
		renewCancel:    renewCancel,
		renewWg:        &renewWg,
	}
	d.mu.Unlock()
}

func readTrimmedFile(ctx context.Context, path string) string {
	data, err := os.ReadFile(path)
	if err != nil {
		if !os.IsNotExist(err) {
			scoped.Log(ctx).Info("failed to read volume metadata file", "path", path, "err", err)
		}
		return ""
	}
	return strings.TrimSpace(string(data))
}

func parseCheckpointInterval(ctx context.Context, raw string) time.Duration {
	if raw == "" {
		return 0
	}
	interval, err := time.ParseDuration(raw)
	if err != nil || interval < 0 {
		scoped.Log(ctx).Info("invalid persisted checkpoint_interval, defaulting to 0", "checkpointInterval", raw, "err", err)
		return 0
	}
	return interval
}

// readoptExclusiveLocalMounts walks the cache directory for exclusive-local
// volumes whose target path is still mounted, re-acquires each exclusive hold,
// and restarts the checkpoint and hold-renewal loops. Mounts whose hold is
// owned by another node (codes.Aborted) are not adopted; unpublish behaves as
// before this change. On transient errors the mount is still adopted so the
// renewal loop can re-establish the hold once the controller is reachable.
func (d *objectFSDriver) readoptExclusiveLocalMounts(ctx context.Context) (err error) {
	ctx, span := scoped.StartSpan(ctx, spanReadoptExclusiveLocal)
	defer scoped.EndSpan(span, &err)

	entries, err := os.ReadDir(d.cacheDir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return fmt.Errorf("read cache dir %s: %w", d.cacheDir, err)
	}

	var client pb.ObjectFSControllerClient
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		volumeID := entry.Name()
		volumeDir := filepath.Join(d.cacheDir, volumeID)
		metadata, found, metadataErr := loadMountMetadata(ctx, volumeDir)
		if metadataErr != nil {
			scoped.Log(ctx).Info("failed to load mount metadata during re-adoption", "volume", volumeID, "path", volumeDir, "err", metadataErr)
			continue
		}
		if !found || metadata.Mode != volumemode.String(pb.VolumeMode_EXCLUSIVE_LOCAL) {
			continue
		}
		targetPath := metadata.TargetPath
		if targetPath == "" {
			continue
		}
		notMount, mountErr := isNotMountPoint(targetPath)
		if mountErr != nil {
			scoped.Log(ctx).Info("failed to check mount point during re-adoption", "volume", volumeID, "target", targetPath, "err", mountErr)
			continue
		}
		if notMount {
			continue
		}

		if client == nil {
			client, err = d.getClient(ctx)
			if err != nil {
				return fmt.Errorf("failed to get controller client: %w", err)
			}
		}

		mountLogger := scoped.Log(ctx).WithValues("volume", volumeID, "target", targetPath)
		mountCtx := scoped.WithLog(ctx, mountLogger)

		acquireCtx, acquireCancel := context.WithTimeout(mountCtx, d.rpcTimeout)
		acquireRequest := &pb.AcquireExclusiveRequest{
			VolumeId: volumeID,
			NodeId:   d.nodeID,
			MountId:  targetPath,
		}
		acquireResponse, acquireErr := grpcutil.Retry(acquireCtx, func(ctx context.Context) (*pb.AcquireExclusiveResponse, error) {
			return client.AcquireExclusive(ctx, acquireRequest)
		})
		acquireCancel()
		if acquireErr != nil {
			if status.Code(acquireErr) == codes.Aborted {
				mountLogger.Error(acquireErr, "skipping re-adoption of exclusive-local mount: hold is owned by another node")
				continue
			}
			mountLogger.Info("failed to re-acquire exclusive hold at startup; adopting mount so renewal loop can re-establish hold", "err", acquireErr)
		}

		holdGeneration := metadata.HoldGeneration
		if acquireErr == nil {
			acquiredGeneration := acquireResponse.GetHold().GetGeneration()
			if holdGeneration == 0 && acquiredGeneration != 0 {
				holdGeneration = acquiredGeneration
				metadata.HoldGeneration = holdGeneration
				if metadata.VolumeID == "" {
					metadata.VolumeID = volumeID
				}
				if saveErr := saveMountMetadata(mountCtx, volumeDir, metadata); saveErr != nil {
					mountLogger.Error(saveErr, "failed to persist re-adopted hold generation in mount metadata", "generation", holdGeneration)
				}
			}
		}

		checkpointInterval := metadata.CheckpointInterval
		d.registerExclusiveLocalMount(client, volumeID, targetPath, volumeDir, targetPath, checkpointInterval, holdGeneration)
		if acquireErr == nil {
			mountLogger.Info("re-adopted exclusive-local mount",
				"checkpointInterval", checkpointInterval,
				"generation", holdGeneration,
				"leaseExpiry", acquireResponse.GetHold().GetLeaseExpiry().AsTime().Format(time.RFC3339))
		}
	}
	return nil
}

func (d *objectFSDriver) startExclusiveLocalSync(
	ctx context.Context, wg *sync.WaitGroup,
	renewCtx context.Context, renewWg *sync.WaitGroup,
	client pb.ObjectFSControllerClient,
	volumeID, volumeDir, mountID string,
	interval time.Duration,
	holdGeneration uint64,
) {
	if mountID == "" {
		mountID = filepath.Join(volumeDir, "mount")
	}
	var checkpointMu sync.Mutex

	doCheckpoint := func(checkpointCtx context.Context) (uint64, error) {
		checkpointMu.Lock()
		defer checkpointMu.Unlock()
		return commitUpper(checkpointCtx, client, volumeID, volumeDir, holdGeneration)
	}

	// 1. Periodic interval checkpoint
	if interval > 0 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			scoped.Log(ctx).Info("starting periodic checkpoint loop", "interval", interval)
			ticker := time.NewTicker(interval)
			defer ticker.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
					if ctx.Err() != nil {
						return
					}
					checkpointCtx, checkpointCancel := context.WithTimeout(ctx, interval)
					_, err := doCheckpoint(checkpointCtx)
					checkpointCancel()
					if err != nil {
						if ctx.Err() != nil {
							return
						}
						scoped.Log(ctx).Info("periodic checkpoint failed", "err", err)
					} else {
						scoped.Log(ctx).V(4).Info("periodic checkpoint committed successfully")
					}
				}
			}
		}()
	}

	// 2. Explicit checkpoint requests over WatchVolume stream
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-ctx.Done():
				return
			default:
			}

			stream, err := client.WatchVolume(ctx, &pb.WatchVolumeRequest{
				VolumeId: volumeID,
				NodeId:   d.nodeID,
			})
			if err != nil {
				select {
				case <-ctx.Done():
					return
				case <-time.After(1 * time.Second):
					continue
				}
			}

			for {
				ev, err := stream.Recv()
				if err != nil {
					break // reconnect loop or stream canceled
				}
				if ev.GetEventType() == pb.WatchEventType_EVENT_BOOKMARK {
					continue
				}
				if ev.GetEventType() == pb.WatchEventType_EVENT_CHECKPOINT_REQUEST {
					requestID := ev.GetCheckpointRequestId()
					scoped.Log(ctx).Info("received EVENT_CHECKPOINT_REQUEST, executing checkpoint", "requestID", requestID)
					checkpointCtx, checkpointCancel := context.WithTimeout(ctx, requestedCheckpointTimeout)
					commitSeq, cpErr := doCheckpoint(checkpointCtx)
					checkpointCancel()
					if cpErr != nil {
						if ctx.Err() != nil {
							return
						}
						scoped.Log(ctx).Error(cpErr, "checkpoint execution failed")
						continue
					}
					// Acknowledge checkpoint commit with stream_position
					_, ackErr := client.AckCheckpoint(ctx, &pb.AckCheckpointRequest{
						VolumeId:       volumeID,
						RequestId:      requestID,
						StreamPosition: commitSeq,
					})
					if ackErr != nil {
						scoped.Log(ctx).Error(ackErr, "failed to acknowledge checkpoint")
					} else {
						scoped.Log(ctx).Info("checkpoint acknowledged", "position", commitSeq)
					}
				}
			}

			select {
			case <-ctx.Done():
				return
			case <-time.After(1 * time.Second):
			}
		}
	}()

	// 3. Periodic lease renewal for exclusive-local hold (renew well inside 30s lease)
	if renewCtx != nil && renewWg != nil {
		renewWg.Add(1)
		go func() {
			defer renewWg.Done()
			ticker := time.NewTicker(10 * time.Second)
			defer ticker.Stop()
			for {
				select {
				case <-renewCtx.Done():
					return
				case <-ticker.C:
					ctxTimeout, cancel := context.WithTimeout(context.Background(), 5*time.Second)
					renewRequest := &pb.RenewExclusiveRequest{
						VolumeId:       volumeID,
						NodeId:         d.nodeID,
						MountId:        mountID,
						HoldGeneration: holdGeneration,
					}
					resp, err := grpcutil.Retry(ctxTimeout, func(ctx context.Context) (*pb.RenewExclusiveResponse, error) {
						return client.RenewExclusive(ctx, renewRequest)
					})
					cancel()
					if err != nil {
						st, ok := status.FromError(err)
						if ok && (st.Code() == codes.FailedPrecondition || st.Code() == codes.Aborted) {
							scoped.Log(renewCtx).Error(err, "lost exclusive hold to another node while still mounted (split hand-off)")
						} else {
							scoped.Log(renewCtx).Info("failed to renew exclusive hold", "err", err)
						}
					} else if resp.GetHold() != nil {
						scoped.Log(renewCtx).V(4).Info("renewed exclusive hold",
							"leaseExpiry", resp.GetHold().GetLeaseExpiry().AsTime().Format(time.RFC3339))
					}
				}
			}
		}()
	}
}

func (d *objectFSDriver) unpublishExclusiveLocal(ctx context.Context, req *csi.NodeUnpublishVolumeRequest, volumeID, volumeDir string, mountInfo *activeMount) (*csi.NodeUnpublishVolumeResponse, error) {
	log := scoped.Log(ctx).WithValues("volume", volumeID)
	ctx = scoped.WithLog(ctx, log)
	targetPath := req.GetTargetPath()
	log.Info("unpublishing ObjectFS exclusive-local volume", "target", targetPath)

	mountID := targetPath
	var holdGeneration uint64
	if mountInfo != nil {
		if mountInfo.mountID != "" {
			mountID = mountInfo.mountID
		}
		holdGeneration = mountInfo.holdGeneration
	}
	if holdGeneration == 0 {
		metadata, found, metadataErr := loadMountMetadata(ctx, volumeDir)
		if metadataErr != nil {
			log.Info("failed to load mount metadata during unpublish", "path", volumeDir, "err", metadataErr)
		} else if found {
			holdGeneration = metadata.HoldGeneration
		}
	}

	client, err := d.getClient(ctx)
	if err != nil {
		log.Error(err, "failed to connect to controller for checkpoint, leaving upper layer intact")
		return nil, fmt.Errorf("failed to get controller client: %w", err)
	}

	// Unpublish ordering:
	// The hold must be live for as long as there are uncommitted bytes in upper/;
	// it is released by a successful final checkpoint or by node death, never by time while the node is alive.
	//
	// Synchronously renew the hold at the top of unpublish so the lease is immediately fresh.
	renewCtx, renewCancel := context.WithTimeout(context.Background(), 5*time.Second)
	renewRequest := &pb.RenewExclusiveRequest{
		VolumeId:       volumeID,
		NodeId:         d.nodeID,
		MountId:        mountID,
		HoldGeneration: holdGeneration,
	}
	if resp, renewErr := grpcutil.Retry(renewCtx, func(ctx context.Context) (*pb.RenewExclusiveResponse, error) {
		return client.RenewExclusive(ctx, renewRequest)
	}); renewErr != nil {
		st, ok := status.FromError(renewErr)
		if ok && (st.Code() == codes.FailedPrecondition || st.Code() == codes.Aborted) {
			log.Error(renewErr, "lost exclusive hold to another node while unpublishing (split hand-off)")
		} else {
			log.Info("failed to renew exclusive hold at start of unpublish", "err", renewErr)
		}
	} else if resp.GetHold() != nil {
		log.V(4).Info("renewed exclusive hold for unpublish",
			"leaseExpiry", resp.GetHold().GetLeaseExpiry().AsTime().Format(time.RFC3339))
	}
	renewCancel()

	// 1. Cancel background watcher and checkpoint ticker.
	// NOTE: We do NOT cancel the background renew ticker here. It must keep renewing the hold
	// while unmount, scan, and replay are in progress, and while retries occur if replay fails.
	if mountInfo != nil && mountInfo.cancelFunc != nil {
		mountInfo.cancelFunc()
	}

	// 2. Wait for background watcher and checkpoint goroutines to finish cleanly
	if mountInfo != nil && mountInfo.syncWg != nil {
		mountInfo.syncWg.Wait()
	}

	// 3. Unmount overlay from targetPath
	if err := unmountTarget(ctx, targetPath); err != nil {
		return nil, fmt.Errorf("failed to unmount overlay at %s: %w", targetPath, err)
	}

	// 4. Commit final unmount checkpoint from upper layer to controller
	if _, err := commitUpper(ctx, client, volumeID, volumeDir, holdGeneration); err != nil {
		log.Error(err, "failed to commit final checkpoint, leaving upper layer intact")
		return nil, fmt.Errorf("final checkpoint commit failed: %w", err)
	}

	// 5. On SUCCESS only, clean up volumeDir
	if err := os.RemoveAll(volumeDir); err != nil {
		log.Info("failed to cleanup volume directory after checkpoint", "path", volumeDir, "err", err)
	}

	// 6. Release exclusive hold AFTER the final checkpoint has committed, never before.
	relCtx, relCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer relCancel()
	releaseRequest := &pb.ReleaseExclusiveRequest{
		VolumeId:       volumeID,
		NodeId:         d.nodeID,
		MountId:        mountID,
		HoldGeneration: holdGeneration,
	}
	if _, relErr := grpcutil.Retry(relCtx, func(ctx context.Context) (*pb.ReleaseExclusiveResponse, error) {
		return client.ReleaseExclusive(ctx, releaseRequest)
	}); relErr != nil {
		log.Info("failed to release exclusive hold after checkpoint", "err", relErr)
	} else {
		log.Info("released exclusive hold", "node", d.nodeID, "mount", mountID)
	}

	// 7. Now that ReleaseExclusive has completed, stop the background renew ticker.
	if mountInfo != nil && mountInfo.renewCancel != nil {
		mountInfo.renewCancel()
		if mountInfo.renewWg != nil {
			mountInfo.renewWg.Wait()
		}
	}

	log.Info("successfully unpublished and checkpointed ObjectFS volume")
	return &csi.NodeUnpublishVolumeResponse{}, nil
}
