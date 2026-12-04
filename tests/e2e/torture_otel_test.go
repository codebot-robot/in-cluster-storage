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
	"context"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gke-labs/in-cluster-storage/pkg/errutil"
)

const (
	otelObservabilityRepo   = "https://github.com/gke-labs/in-cluster-observability.git"
	otelObservabilityCommit = "04193ea096029fbf4c3b5b08251f65fc808d62c7"
	otelNodeAgentImage      = "images.local/opentelemetry-node-agent:04193ea09602"
	tortureOTLPEndpoint     = "http://opentelemetry-node-agent.observability-system.svc:4318"
)

func tortureOTelNodeAgentManifest(image string) string {
	return fmt.Sprintf(`apiVersion: v1
kind: Namespace
metadata:
  name: observability-system
---
apiVersion: apps/v1
kind: DaemonSet
metadata:
  name: opentelemetry-node-agent
  namespace: observability-system
spec:
  selector:
    matchLabels:
      app: opentelemetry-node-agent
  template:
    metadata:
      labels:
        app: opentelemetry-node-agent
    spec:
      containers:
      - name: opentelemetry-node-agent
        image: %s
        imagePullPolicy: Never
        args: ["--path", "/var/log/otel-data"]
        ports:
        - {containerPort: 4317, name: otlp-grpc}
        - {containerPort: 4318, name: otlp-http}
        volumeMounts:
        - {name: varlog, mountPath: /var/log}
      volumes:
      - name: varlog
        hostPath: {path: /var/log}
---
apiVersion: v1
kind: Service
metadata:
  name: opentelemetry-node-agent
  namespace: observability-system
spec:
  selector:
    app: opentelemetry-node-agent
  ports:
  - {port: 4317, targetPort: 4317, name: otlp-grpc}
  - {port: 4318, targetPort: 4318, name: otlp-http}
`, image)
}

func injectTortureOTLPEndpoint(objectfsManifest, walManifest, endpoint string) (string, string) {
	entry := fmt.Sprintf(`            - name: OTEL_EXPORTER_OTLP_ENDPOINT
              value: %q
`, endpoint)
	objectfsManifest = strings.Replace(objectfsManifest, "            - name: OBJECT_STORAGE_BACKEND", entry+"            - name: OBJECT_STORAGE_BACKEND", 1)
	objectfsManifest = strings.Replace(objectfsManifest, "            - name: NODE_ID", entry+"            - name: NODE_ID", 1)
	walManifest = strings.Replace(walManifest, "            - name: OBJECT_STORAGE_BACKEND", entry+"            - name: OBJECT_STORAGE_BACKEND", 1)
	return objectfsManifest, walManifest
}

func runBoundedCommand(timeout time.Duration, stdin, name string, args ...string) (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	command := exec.CommandContext(ctx, name, args...)
	if stdin != "" {
		command.Stdin = strings.NewReader(stdin)
	}
	output, err := command.CombinedOutput()
	return strings.TrimSpace(string(output)), err
}

// deployTortureOTelNodeAgent builds (if needed), kind-loads, and deploys the
// opentelemetry-node-agent DaemonSet and Service on a best-effort basis so the
// torture test never depends on the receiver. It reports whether the receiver
// is deployed and ready.
func deployTortureOTelNodeAgent(t *testing.T, clusterName string) bool {
	t.Helper()
	if _, err := runBoundedCommand(15*time.Second, "", "docker", "image", "inspect", otelNodeAgentImage); err != nil {
		sourceDirectory := t.TempDir()
		dockerfile := filepath.Join(sourceDirectory, "opentelemetry", "images", "opentelemetry-node-agent", "Dockerfile")
		for _, step := range [][]string{
			{"git", "init", sourceDirectory},
			{"git", "-C", sourceDirectory, "fetch", "--depth=1", otelObservabilityRepo, otelObservabilityCommit},
			{"git", "-C", sourceDirectory, "checkout", "FETCH_HEAD"},
			{"docker", "build", "-t", otelNodeAgentImage, "-f", dockerfile, sourceDirectory},
		} {
			if output, stepErr := runBoundedCommand(5*time.Minute, "", step[0], step[1:]...); stepErr != nil {
				t.Logf("Warning: skipping OpenTelemetry node agent (%s failed): %v (%s)", step[0], stepErr, output)
				return false
			}
		}
	}
	if output, err := runBoundedCommand(2*time.Minute, "", "kind", "load", "docker-image", "--name", clusterName, otelNodeAgentImage); err != nil {
		t.Logf("Warning: skipping OpenTelemetry node agent (kind load failed): %v (%s)", err, output)
		return false
	}
	if output, err := runBoundedCommand(30*time.Second, tortureOTelNodeAgentManifest(otelNodeAgentImage), "kubectl", "apply", "-f", "-"); err != nil {
		t.Logf("Warning: skipping OpenTelemetry node agent (kubectl apply failed): %v (%s)", err, output)
		return false
	}
	if output, err := runBoundedCommand(60*time.Second, "", "kubectl", "rollout", "status", "daemonset/opentelemetry-node-agent", "-n", "observability-system", "--timeout=60s"); err != nil {
		t.Logf("Warning: OpenTelemetry node agent not ready (continuing): %v (%s)", err, output)
		return false
	}
	t.Logf("Deployed opentelemetry-node-agent (%s) in observability-system", otelNodeAgentImage)
	return true
}

func tortureOTelDirectory(repositoryRoot string) string {
	artifactsDirectory := os.Getenv("ARTIFACTS")
	if artifactsDirectory == "" {
		artifactsDirectory = filepath.Join(repositoryRoot, ".artifacts")
	}
	return filepath.Join(artifactsDirectory, "torture-otel-data")
}

func copyShardFile(sourcePath, destinationPath string) (written int64, err error) {
	sourceFile, err := os.Open(sourcePath)
	if err != nil {
		return 0, err
	}
	defer errutil.CloseAndLog(sourceFile, "otel shard source")
	destinationFile, err := os.Create(destinationPath)
	if err != nil {
		return 0, err
	}
	defer errutil.CloseWithErr(destinationFile, &err)
	return io.Copy(destinationFile, sourceFile)
}

func copyOTelShardFiles(sourceDirectory, destinationDirectory string) (int, int64, error) {
	entries, err := os.ReadDir(sourceDirectory)
	if err != nil {
		return 0, 0, err
	}
	var fileCount int
	var totalBytes int64
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasPrefix(name, "shard-") || !strings.HasSuffix(name, ".bin") {
			continue
		}
		if fileCount == 0 {
			if err := os.MkdirAll(destinationDirectory, 0755); err != nil {
				return 0, 0, err
			}
		}
		written, copyErr := copyShardFile(filepath.Join(sourceDirectory, name), filepath.Join(destinationDirectory, name))
		if copyErr != nil {
			return fileCount, totalBytes, copyErr
		}
		fileCount++
		totalBytes += written
	}
	return fileCount, totalBytes, nil
}

// saveTortureOTelArtifacts copies /var/log/otel-data shards from every kind
// node into ARTIFACTS/torture-otel-data/<node>/ on a best-effort basis.
func saveTortureOTelArtifacts(t *testing.T, h *Harness) {
	t.Helper()
	destinationDirectory := tortureOTelDirectory(h.GetGitRoot())
	var totalFiles int
	var totalBytes int64
	for _, node := range h.GetNodeNames() {
		nodeDirectory := t.TempDir()
		output, err := runBoundedCommand(30*time.Second, "", "docker", "cp", node+":/var/log/otel-data/.", nodeDirectory)
		if err != nil {
			if !strings.Contains(output, "Could not find the file") && !strings.Contains(output, "No such") {
				t.Logf("Warning: failed to copy OTel data from node %s: %v (%s)", node, err, output)
			}
			continue
		}
		files, bytesCopied, copyErr := copyOTelShardFiles(nodeDirectory, filepath.Join(destinationDirectory, node))
		if copyErr != nil {
			t.Logf("Warning: failed to save OTel shards from node %s: %v", node, copyErr)
			continue
		}
		totalFiles += files
		totalBytes += bytesCopied
	}
	if totalFiles == 0 {
		t.Logf("Warning: no OpenTelemetry shard files were collected into %s", destinationDirectory)
		return
	}
	t.Logf("Saved %d OpenTelemetry shard files (%d bytes) to %s", totalFiles, totalBytes, destinationDirectory)
}
