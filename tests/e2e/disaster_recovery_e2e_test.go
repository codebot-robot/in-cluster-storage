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

package e2e

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sync"
	"testing"
	"time"

	objectfspb "github.com/gke-labs/in-cluster-storage/pkg/api/objectfs/v1alpha1"
	"github.com/gke-labs/in-cluster-storage/pkg/errutil"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func buildControllerBinary(t *testing.T) string {
	t.Helper()
	_, thisFile, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("runtime.Caller failed")
	}
	binaryPath := filepath.Join(t.TempDir(), "objectfs-controller")
	command := exec.Command("go", "build", "-o", binaryPath, "./cmd/objectfs-controller")
	command.Dir = filepath.Join(filepath.Dir(thisFile), "..", "..")
	if output, err := command.CombinedOutput(); err != nil {
		t.Fatalf("build cmd/objectfs-controller: %v: %s", err, output)
	}
	return binaryPath
}

func startReadyProcess(t *testing.T, ctx context.Context, readyURL, binaryPath string, arguments ...string) func() {
	t.Helper()
	name, logs := filepath.Base(binaryPath), &synchronizedLogBuffer{}
	command := exec.Command(binaryPath, arguments...)
	command.Stdout, command.Stderr = logs, logs
	if err := command.Start(); err != nil {
		t.Fatalf("start %s: %v", name, err)
	}
	done := make(chan error, 1)
	go func() { done <- command.Wait() }()
	var stopOnce sync.Once
	stop := func() {
		stopOnce.Do(func() {
			if err := command.Process.Kill(); err != nil && !errors.Is(err, os.ErrProcessDone) {
				t.Errorf("kill %s: %v", name, err)
			}
			<-done
		})
	}
	t.Cleanup(stop)
	httpClient, ticker := &http.Client{Timeout: 500 * time.Millisecond}, time.NewTicker(50*time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case err := <-done:
			t.Fatalf("%s exited before ready: %v; logs: %s", name, err, logs.String())
		case <-ctx.Done():
			t.Fatalf("waiting for %s (%s): %v; logs: %s", name, readyURL, ctx.Err(), logs.String())
		case <-ticker.C:
			request, err := http.NewRequestWithContext(ctx, http.MethodGet, readyURL, nil)
			if err != nil {
				t.Fatalf("readyz request: %v", err)
			}
			response, err := httpClient.Do(request)
			if err != nil {
				continue
			}
			_, copyErr := io.Copy(io.Discard, response.Body)
			if closeErr := response.Body.Close(); copyErr == nil && closeErr == nil && response.StatusCode == http.StatusOK {
				return stop
			}
		}
	}
}

func writeKeyRingFile(t *testing.T, primaryKeyID string, keys map[string]byte) string {
	t.Helper()
	encoded := make(map[string]string, len(keys))
	for keyID, fill := range keys {
		encoded[keyID] = base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{fill}, 32))
	}
	payload, err := json.Marshal(map[string]any{"primary_key_id": primaryKeyID, "keys": encoded})
	if err != nil {
		t.Fatalf("marshal key ring: %v", err)
	}
	path := filepath.Join(t.TempDir(), primaryKeyID+".json")
	if err := os.WriteFile(path, payload, 0600); err != nil {
		t.Fatalf("write key ring %s: %v", path, err)
	}
	return path
}

func startColdBucketCluster(t *testing.T, ctx context.Context, streamBinary, controllerBinary, backendURL, keyFile string) (objectfspb.ObjectFSControllerClient, string, func()) {
	t.Helper()
	ports := reserveLocalTCPPorts(t, 4)
	streamAddress := fmt.Sprintf("127.0.0.1:%d", ports[0])
	stopStream := startReadyProcess(t, ctx, fmt.Sprintf("http://127.0.0.1:%d/readyz", ports[1]), streamBinary,
		fmt.Sprintf("--port=%d", ports[0]), fmt.Sprintf("--health-address=127.0.0.1:%d", ports[1]),
		"--data-dir="+t.TempDir(), "--backend="+backendURL, "--flush-interval=1h", "--insecure")
	arguments := []string{
		fmt.Sprintf("--port=%d", ports[2]), fmt.Sprintf("--health-address=127.0.0.1:%d", ports[3]),
		"--backend=" + backendURL, "--wal-dir=" + t.TempDir(), "--metadata-dir=" + t.TempDir(),
		"--wal-target=" + streamAddress, "--wal-durability=witness",
		"--max-local-staging-bytes=0", "--local-pack-cache-target-bytes=0", "--insecure",
	}
	if keyFile != "" {
		arguments = append(arguments, "--encryption-key-file="+keyFile)
	}
	stopController := startReadyProcess(t, ctx, fmt.Sprintf("http://127.0.0.1:%d/readyz", ports[3]), controllerBinary, arguments...)
	connection, err := grpc.NewClient(fmt.Sprintf("127.0.0.1:%d", ports[2]), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("dial objectfs-controller: %v", err)
	}
	return objectfspb.NewObjectFSControllerClient(connection), streamAddress, func() {
		errutil.CloseAndLog(connection, "objectfs-controller gRPC connection")
		stopController()
		stopStream()
	}
}

func TestObjectFSColdBucketDisasterRecoveryE2E(t *testing.T) {
	requireE2EGroup(t, "core")
	streamBinary, controllerBinary := buildWALBufferBinary(t), buildControllerBinary(t)

	for _, scenario := range []struct {
		name      string
		encrypted bool
	}{{"plaintext", false}, {"encrypted", true}} {
		t.Run(scenario.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
			defer cancel()
			requireOK := func(operation string, err error, errno int32) {
				t.Helper()
				if err != nil || errno != 0 {
					t.Fatalf("%s: err=%v errno=%d", operation, err, errno)
				}
			}
			createFile := func(client objectfspb.ObjectFSControllerClient, volumeID string, parent uint64, name string, mode uint32, data []byte) uint64 {
				t.Helper()
				response, err := client.CreateFile(ctx, &objectfspb.CreateFileRequest{VolumeId: volumeID, ParentInode: parent, Name: name, Mode: mode, InitialContent: data})
				requireOK("CreateFile("+name+")", err, response.GetError())
				return response.GetAttr().GetInode().GetIno()
			}
			readFile := func(client objectfspb.ObjectFSControllerClient, volumeID string, inode uint64, size int64) []byte {
				t.Helper()
				response, err := client.ReadFile(ctx, &objectfspb.ReadFileRequest{VolumeId: volumeID, Inode: inode, Size: size})
				requireOK("ReadFile", err, response.GetError())
				return response.GetData()
			}
			lookup := func(client objectfspb.ObjectFSControllerClient, volumeID string, parent uint64, name string) *objectfspb.Inode {
				t.Helper()
				response, err := client.Lookup(ctx, &objectfspb.LookupRequest{VolumeId: volumeID, ParentInode: parent, Name: name})
				requireOK("Lookup("+name+")", err, response.GetError())
				return response.GetAttr().GetInode()
			}

			var backendURL string
			if externalURL, _, enabled := prepareExternalBackend(t, "dr-"+scenario.name); enabled {
				backendURL = externalURL
			} else {
				bucket := "dr-" + scenario.name
				backendURL = fmt.Sprintf("s3://%s?endpoint=%s&region=us-east-1&s3ForcePathStyle=true", bucket, startFakeS3(t, bucket))
			}
			var initialKeyFile, rotatedKeyFile string
			if scenario.encrypted {
				initialKeyFile = writeKeyRingFile(t, "kek-v1", map[string]byte{"kek-v1": 0x11})
				rotatedKeyFile = writeKeyRingFile(t, "kek-v2", map[string]byte{"kek-v1": 0x11, "kek-v2": 0x22})
			}

			client, streamAddress, destroy := startColdBucketCluster(t, ctx, streamBinary, controllerBinary, backendURL, initialKeyFile)
			volumeID, snapshotName := "dr-volume", "release-v1"
			largePayload := bytes.Repeat([]byte("cold-bucket-pack-payload-"), 300) // > 4 KiB inline threshold
			directory, err := client.Mkdir(ctx, &objectfspb.MkdirRequest{VolumeId: volumeID, ParentInode: 1, Name: "docs", Mode: 0750})
			requireOK("Mkdir", err, directory.GetError())
			noteInode := createFile(client, volumeID, directory.GetAttr().GetInode().GetIno(), "note.txt", 0640, []byte("v1-inline"))
			xattrSet, err := client.SetXAttr(ctx, &objectfspb.SetXAttrRequest{VolumeId: volumeID, Inode: noteInode, Name: "user.tag", Value: []byte("important")})
			requireOK("SetXAttr", err, xattrSet.GetError())
			createFile(client, volumeID, 1, "blob.bin", 0644, largePayload)
			if _, err := client.CreateSnapshot(ctx, &objectfspb.CreateSnapshotRequest{VolumeId: volumeID, Name: snapshotName}); err != nil {
				t.Fatalf("CreateSnapshot: %v", err)
			}
			overwrite, err := client.WriteFile(ctx, &objectfspb.WriteFileRequest{VolumeId: volumeID, Inode: noteInode, Offset: 0, Data: []byte("v2-mutated")})
			requireOK("WriteFile(v2)", err, overwrite.GetError())
			fsyncResponse, err := client.Fsync(ctx, &objectfspb.FsyncRequest{VolumeId: volumeID, Inode: noteInode, Blocking: true})
			requireOK("Fsync", err, fsyncResponse.GetError())
			if err := callBufferFlush(ctx, streamAddress); err != nil {
				t.Fatalf("streamserver Flush: %v", err)
			}

			// Destroy both processes and discard all local state; rebuild solely from object storage (+ rotated key ring).
			destroy()
			recoveryStart := time.Now()
			recovered, _, destroyRecovered := startColdBucketCluster(t, ctx, streamBinary, controllerBinary, backendURL, rotatedKeyFile)
			defer destroyRecovered()

			if volumes, err := recovered.ListVolumes(ctx, &objectfspb.ListVolumesRequest{}); err != nil || len(volumes.GetVolumes()) != 1 || volumes.GetVolumes()[0].GetVolumeId() != volumeID {
				t.Fatalf("ListVolumes = (%v, %v), want [%s]", volumes.GetVolumes(), err, volumeID)
			}
			recoveredDirectory := lookup(recovered, volumeID, 1, "docs")
			t.Logf("cold-bucket recovery (%s) elapsed: %v", scenario.name, time.Since(recoveryStart).Round(time.Millisecond))
			if recoveredDirectory.GetMode()&0777 != 0750 {
				t.Fatalf("docs mode = %o, want 0750", recoveredDirectory.GetMode()&0777)
			}
			recoveredNote := lookup(recovered, volumeID, recoveredDirectory.GetIno(), "note.txt")
			if recoveredNote.GetMode()&0777 != 0640 {
				t.Fatalf("note.txt mode = %o, want 0640", recoveredNote.GetMode()&0777)
			}
			if got := string(readFile(recovered, volumeID, recoveredNote.GetIno(), 64)); got != "v2-mutated" {
				t.Fatalf("note.txt = %q, want v2-mutated", got)
			}
			if xattr, err := recovered.GetXAttr(ctx, &objectfspb.GetXAttrRequest{VolumeId: volumeID, Inode: recoveredNote.GetIno(), Name: "user.tag"}); err != nil || string(xattr.GetValue()) != "important" {
				t.Fatalf("GetXAttr(user.tag) = (%q, %v), want important", xattr.GetValue(), err)
			}
			recoveredBlob := lookup(recovered, volumeID, 1, "blob.bin")
			if !bytes.Equal(readFile(recovered, volumeID, recoveredBlob.GetIno(), int64(len(largePayload))), largePayload) {
				t.Fatalf("blob.bin payload mismatch after cold-bucket recovery")
			}
			if snapshots, err := recovered.ListSnapshots(ctx, &objectfspb.ListSnapshotsRequest{VolumeId: volumeID}); err != nil || len(snapshots.GetSnapshots()) == 0 || snapshots.GetSnapshots()[0].GetName() != snapshotName {
				t.Fatalf("ListSnapshots = (%v, %v), want %s", snapshots.GetSnapshots(), err, snapshotName)
			}
			verifyResponse, err := recovered.VerifyVolume(ctx, &objectfspb.VerifyVolumeRequest{VolumeId: volumeID, IncludeSnapshots: true})
			if err != nil || !verifyResponse.GetHealthy() || verifyResponse.GetSnapshotsChecked() < 1 || verifyResponse.GetBlobsVerified() < 1 {
				t.Fatalf("VerifyVolume(%s) = (%v, %v), want healthy with snapshots and blobs verified", volumeID, verifyResponse, err)
			}
			if _, err := recovered.RestoreSnapshot(ctx, &objectfspb.RestoreSnapshotRequest{VolumeId: volumeID, SnapshotName: snapshotName}); err != nil {
				t.Fatalf("RestoreSnapshot(%s): %v", snapshotName, err)
			}
			if got := string(readFile(recovered, volumeID, recoveredNote.GetIno(), 64)); got != "v1-inline" {
				t.Fatalf("note.txt after restore = %q, want v1-inline", got)
			}
			postInode := createFile(recovered, volumeID, 1, "post-recovery.txt", 0644, []byte("new-write-ok"))
			if got := string(readFile(recovered, volumeID, postInode, 64)); got != "new-write-ok" {
				t.Fatalf("post-recovery.txt = %q, want new-write-ok", got)
			}
			createFile(recovered, "dr-volume-post-rotation", 1, "fresh.txt", 0644, []byte("rotated-kek-ok"))
		})
	}
}
