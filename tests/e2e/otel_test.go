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
	"regexp"
	"strings"
	"time"

	"github.com/gke-labs/in-cluster-storage/pkg/errutil"
)

const (
	otelObservabilityRepo   = "https://github.com/gke-labs/in-cluster-observability.git"
	otelObservabilityCommit = "04193ea096029fbf4c3b5b08251f65fc808d62c7"
	otelNodeAgentImage      = "images.local/opentelemetry-node-agent:04193ea09602"
	otelEndpoint            = "http://opentelemetry-node-agent.observability-system.svc:4318"
)

const (
	otelMetricExportIntervalMilliseconds = "5000"
	otelFlushWait                        = 6 * time.Second
)

func otelNodeAgentManifest(image string) string {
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

func prependEnvBefore(manifest, anchorName string, entries [][2]string) string {
	pattern := regexp.MustCompile(`(?m)^([ \t]*)- name: ` + regexp.QuoteMeta(anchorName) + `$`)
	jobKindPattern := regexp.MustCompile(`(?m)^kind:\s*Job\s*$`)
	documents := splitYAMLDocuments(manifest)
	for i, document := range documents {
		if anchorName == "POD_NAMESPACE" && jobKindPattern.MatchString(document) {
			continue
		}
		replaced := false
		documents[i] = pattern.ReplaceAllStringFunc(document, func(match string) string {
			if replaced {
				return match
			}
			replaced = true
			indent := match[:strings.Index(match, "- name:")]
			var builder strings.Builder
			for _, pair := range entries {
				fmt.Fprintf(&builder, "%s- name: %s\n%s  value: %q\n", indent, pair[0], indent, pair[1])
			}
			builder.WriteString(match)
			return builder.String()
		})
	}
	return strings.Join(documents, "\n---\n")
}

func injectOTelEnvironment(objectfsManifest, walManifest, endpoint string) (string, string) {
	entries := [][2]string{
		{"OTEL_EXPORTER_OTLP_ENDPOINT", endpoint},
		{"OTEL_METRIC_EXPORT_INTERVAL", otelMetricExportIntervalMilliseconds},
	}
	objectfsManifest = prependEnvBefore(objectfsManifest, "POD_NAMESPACE", entries)
	objectfsManifest = prependEnvBefore(objectfsManifest, "NODE_ID", entries)
	walManifest = prependEnvBefore(walManifest, "POD_NAMESPACE", entries)
	return objectfsManifest, walManifest
}

var runBoundedCommand = func(timeout time.Duration, stdin, name string, args ...string) (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	command := exec.CommandContext(ctx, name, args...)
	if stdin != "" {
		command.Stdin = strings.NewReader(stdin)
	}
	output, err := command.CombinedOutput()
	return strings.TrimSpace(string(output)), err
}

func otelArtifactsDirectory(clusterName string) string {
	artifactsDirectory := strings.TrimSpace(os.Getenv("ARTIFACTS"))
	if artifactsDirectory == "" {
		return ""
	}
	return filepath.Join(artifactsDirectory, "otel-data", clusterName)
}

// deployOTelNodeAgent builds (if needed), kind-loads, and deploys the
// opentelemetry-node-agent DaemonSet and Service on a best-effort basis when
// ARTIFACTS is set. It reports whether the receiver is deployed and ready.
func deployOTelNodeAgent(logf func(string, ...any), clusterName string) bool {
	if otelArtifactsDirectory(clusterName) == "" {
		return false
	}
	var buildDuration time.Duration
	if _, err := runBoundedCommand(15*time.Second, "", "docker", "image", "inspect", otelNodeAgentImage); err != nil {
		buildStart := time.Now()
		sourceDirectory, tempDirectoryErr := os.MkdirTemp("", "otel-node-agent-*")
		if tempDirectoryErr != nil {
			logf("Warning: skipping OpenTelemetry node agent (create temp dir failed): %v", tempDirectoryErr)
			return false
		}
		defer func() {
			if removeErr := os.RemoveAll(sourceDirectory); removeErr != nil {
				logf("Warning: failed to remove OTel build directory %s: %v", sourceDirectory, removeErr)
			}
		}()
		dockerfile := filepath.Join(sourceDirectory, "opentelemetry", "images", "opentelemetry-node-agent", "Dockerfile")
		for _, step := range [][]string{
			{"git", "init", sourceDirectory},
			{"git", "-C", sourceDirectory, "fetch", "--depth=1", otelObservabilityRepo, otelObservabilityCommit},
			{"git", "-C", sourceDirectory, "checkout", "FETCH_HEAD"},
			{"docker", "build", "-t", otelNodeAgentImage, "-f", dockerfile, sourceDirectory},
		} {
			if output, stepErr := runBoundedCommand(5*time.Minute, "", step[0], step[1:]...); stepErr != nil {
				logf("Warning: skipping OpenTelemetry node agent (%s failed): %v (%s)", step[0], stepErr, output)
				return false
			}
		}
		buildDuration = time.Since(buildStart)
	}
	loadStart := time.Now()
	if output, err := runBoundedCommand(2*time.Minute, "", "kind", "load", "docker-image", "--name", clusterName, otelNodeAgentImage); err != nil {
		logf("Warning: skipping OpenTelemetry node agent (kind load failed): %v (%s)", err, output)
		return false
	}
	loadDuration := time.Since(loadStart)
	deployStart := time.Now()
	kubeContext := "kind-" + clusterName
	if output, err := runBoundedCommand(30*time.Second, otelNodeAgentManifest(otelNodeAgentImage), "kubectl", "--context", kubeContext, "apply", "-f", "-"); err != nil {
		logf("Warning: skipping OpenTelemetry node agent (kubectl apply failed): %v (%s)", err, output)
		return false
	}
	if output, err := runBoundedCommand(60*time.Second, "", "kubectl", "--context", kubeContext, "rollout", "status", "daemonset/opentelemetry-node-agent", "-n", "observability-system", "--timeout=60s"); err != nil {
		logf("Warning: OpenTelemetry node agent not ready (continuing): %v (%s)", err, output)
		return false
	}
	logf("Deployed opentelemetry-node-agent (%s) in observability-system (build=%s, load=%s, deploy=%s)",
		otelNodeAgentImage, buildDuration.Round(time.Millisecond), loadDuration.Round(time.Millisecond), time.Since(deployStart).Round(time.Millisecond))
	return true
}

func enableClusterOTel(logf func(string, ...any), clusterName, objectfsManifest, walManifest string) (string, string, bool) {
	if !deployOTelNodeAgent(logf, clusterName) {
		return objectfsManifest, walManifest, false
	}
	objectfsManifest, walManifest = injectOTelEnvironment(objectfsManifest, walManifest, otelEndpoint)
	return objectfsManifest, walManifest, true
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

// saveOTelArtifacts waits one export interval for running workloads to flush
// pending spans and metrics, then copies /var/log/otel-data shards from every
// kind node into ARTIFACTS/otel-data/<cluster>/<node>/ on a best-effort basis.
func saveOTelArtifacts(logf func(string, ...any), clusterName string) {
	destinationDirectory := otelArtifactsDirectory(clusterName)
	if destinationDirectory == "" {
		return
	}
	time.Sleep(otelFlushWait)
	nodesOutput, err := runBoundedCommand(15*time.Second, "", "kind", "get", "nodes", "--name", clusterName)
	if err != nil {
		logf("Warning: failed to list kind nodes for OTel collection in %s: %v (%s)", clusterName, err, nodesOutput)
		return
	}
	var totalFiles int
	var totalBytes int64
	for _, node := range strings.Fields(nodesOutput) {
		func(node string) {
			nodeDirectory, tempDirectoryErr := os.MkdirTemp("", "otel-node-*")
			if tempDirectoryErr != nil {
				logf("Warning: failed to create temp dir for node %s OTel data: %v", node, tempDirectoryErr)
				return
			}
			defer func() {
				if removeErr := os.RemoveAll(nodeDirectory); removeErr != nil {
					logf("Warning: failed to remove temp dir %s: %v", nodeDirectory, removeErr)
				}
			}()
			output, copyCommandErr := runBoundedCommand(30*time.Second, "", "docker", "cp", node+":/var/log/otel-data/.", nodeDirectory)
			if copyCommandErr != nil {
				if !strings.Contains(output, "Could not find the file") && !strings.Contains(output, "No such") {
					logf("Warning: failed to copy OTel data from node %s: %v (%s)", node, copyCommandErr, output)
				}
				return
			}
			files, bytesCopied, copyErr := copyOTelShardFiles(nodeDirectory, filepath.Join(destinationDirectory, node))
			if copyErr != nil {
				logf("Warning: failed to save OTel shards from node %s: %v", node, copyErr)
				return
			}
			totalFiles += files
			totalBytes += bytesCopied
		}(node)
	}
	if totalFiles == 0 {
		logf("Warning: no OpenTelemetry shard files were collected into %s", destinationDirectory)
		return
	}
	logf("Saved %d OpenTelemetry shard files (%d bytes) to %s", totalFiles, totalBytes, destinationDirectory)
}
