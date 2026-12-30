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
	"cmp"
	"context"
	"encoding/base64"
	"encoding/xml"
	"fmt"
	"maps"
	"math"
	"math/rand"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

const stepDeadline = 60 * time.Second

type outageWindow struct {
	start time.Time
	end   time.Time
}

type outageTracker struct {
	mu                sync.RWMutex
	inOutage          bool
	outageStart       time.Time
	outageEnd         time.Time
	recoveryWindowEnd time.Time
	completedWindows  []outageWindow
	eioDuringOutage   int
	unexpectedErrors  []string
}

func (ot *outageTracker) StartOutage() {
	ot.startOutageAt(time.Now())
}

func (ot *outageTracker) startOutageAt(now time.Time) {
	ot.mu.Lock()
	defer ot.mu.Unlock()
	ot.inOutage = true
	ot.outageStart = now
}

func (ot *outageTracker) EndOutage(recoveryBound time.Duration) {
	ot.endOutageAt(time.Now(), recoveryBound)
}

func (ot *outageTracker) endOutageAt(now time.Time, recoveryBound time.Duration) {
	ot.mu.Lock()
	defer ot.mu.Unlock()
	if ot.inOutage {
		ot.completedWindows = append(ot.completedWindows, outageWindow{
			start: ot.outageStart,
			end:   now,
		})
	}
	ot.inOutage = false
	ot.outageEnd = now
	ot.recoveryWindowEnd = now.Add(recoveryBound)
}

// DowntimeSince returns the total injected downtime between since and now,
// counting both completed outage windows and any currently open outage window
// clipped to [since, now].
func (ot *outageTracker) DowntimeSince(since, now time.Time) time.Duration {
	if ot == nil || !now.After(since) {
		return 0
	}
	ot.mu.RLock()
	defer ot.mu.RUnlock()

	var total time.Duration
	for _, window := range ot.completedWindows {
		total += overlapDuration(window.start, window.end, since, now)
	}
	if ot.inOutage {
		total += overlapDuration(ot.outageStart, now, since, now)
	}
	return total
}

func overlapDuration(windowStart, windowEnd, rangeStart, rangeEnd time.Time) time.Duration {
	start := windowStart
	if start.Before(rangeStart) {
		start = rangeStart
	}
	end := windowEnd
	if end.After(rangeEnd) {
		end = rangeEnd
	}
	if !end.After(start) {
		return 0
	}
	return end.Sub(start)
}

// isStepHung reports whether a workload step started at stepStart has run for
// more than baseDeadline plus any injected downtime that overlapped
// [stepStart, now].
func isStepHung(tracker *outageTracker, stepStart, now time.Time, baseDeadline time.Duration) (hung bool, elapsed, allowedDowntime time.Duration) {
	elapsed = now.Sub(stepStart)
	allowedDowntime = tracker.DowntimeSince(stepStart, now)
	return elapsed > baseDeadline+allowedDowntime, elapsed, allowedDowntime
}

func (ot *outageTracker) IsInOutageWindow() bool {
	ot.mu.RLock()
	defer ot.mu.RUnlock()
	now := time.Now()
	if ot.inOutage {
		return true
	}
	if !ot.outageEnd.IsZero() && now.Before(ot.recoveryWindowEnd) {
		return true
	}
	return false
}

// RecordResult classifies a workload step error against the current outage
// window. Only EIO during an outage window (plus recovery bound) is tolerated;
// any other error is recorded as unexpected and returned for logging.
func (ot *outageTracker) RecordResult(stepName, out string, err error) string {
	return ot.recordResultAt(time.Now(), stepName, out, err)
}

func (ot *outageTracker) recordResultAt(now time.Time, stepName, out string, err error) string {
	if err == nil {
		return ""
	}
	isEIO := strings.Contains(err.Error(), "Input/output error") ||
		strings.Contains(out, "Input/output error") ||
		strings.Contains(err.Error(), "I/O error") ||
		strings.Contains(out, "I/O error") ||
		strings.Contains(err.Error(), "exit status 5") ||
		strings.Contains(err.Error(), "EIO") ||
		strings.Contains(out, "EIO")

	ot.mu.Lock()
	defer ot.mu.Unlock()
	inWindow := ot.inOutage || (!ot.outageEnd.IsZero() && now.Before(ot.recoveryWindowEnd))
	if inWindow && isEIO {
		ot.eioDuringOutage++
		return ""
	}
	detail := fmt.Sprintf("%s at %s (in_outage=%t): %v (out: %s)", stepName, now.Format(time.RFC3339), inWindow, err, strings.TrimSpace(out))
	ot.unexpectedErrors = append(ot.unexpectedErrors, detail)
	return detail
}

var transientKubectlExecErrors = []string{
	"etcdserver: request timed out",
	"etcdserver: leader changed",
	"the server is currently unable to handle the request",
	"the server was unable to return a response in the time allotted",
	"TLS handshake timeout",
	"unable to upgrade connection",
	"Unable to connect to the server",
	"apiserver not ready",
	"Internal error occurred: error dialing backend",
}

func isTransientKubectlExecError(output string, err error) bool {
	if err == nil || strings.TrimSpace(output) != "" || strings.Contains(err.Error(), "command terminated with exit code") {
		return false
	}
	return slices.ContainsFunc(transientKubectlExecErrors, func(substring string) bool {
		return strings.Contains(err.Error(), substring)
	})
}

func runInPodWithDeadline(ctx context.Context, h *Harness, pod, stepName string, timeout time.Duration, tracker *outageTracker, cmd ...string) (string, error) {
	var logf func(string, ...any)
	if h != nil && h.t != nil {
		logf = h.t.Logf
	}
	return runWithDeadlineAndTransientRetry(ctx, stepName, timeout, tracker, 4, 500*time.Millisecond, logf, func(stepCtx context.Context) (string, error) {
		return h.RunInPodContext(stepCtx, pod, "default", cmd...)
	})
}

func runWithDeadlineAndTransientRetry(ctx context.Context, stepName string, timeout time.Duration, tracker *outageTracker, maxAttempts int, initialBackoff time.Duration, logf func(string, ...any), run func(context.Context) (string, error)) (string, error) {
	stepStart := time.Now()
	stepCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	done := make(chan struct{})
	watcherDone := make(chan struct{})
	var hung bool
	var hungElapsed time.Duration
	var hungDowntime time.Duration

	go func() {
		defer close(watcherDone)
		timer := time.NewTimer(timeout)
		defer timer.Stop()
		for {
			select {
			case <-done:
				return
			case <-ctx.Done():
				return
			case <-timer.C:
				if ctx.Err() != nil {
					return
				}
				now := time.Now()
				hungNow, elapsed, downtime := isStepHung(tracker, stepStart, now, timeout)
				remaining := timeout + downtime - elapsed
				if hungNow || remaining <= 0 {
					hung = true
					hungElapsed = elapsed
					hungDowntime = downtime
					cancel()
					return
				}
				timer.Reset(remaining)
			}
		}
	}()

	attempts := max(1, maxAttempts)
	backoff := initialBackoff
	var outputString string
	var err error
retryLoop:
	for attempt := 1; attempt <= attempts; attempt++ {
		outputString, err = run(stepCtx)
		if err == nil || stepCtx.Err() != nil || attempt == attempts || !isTransientKubectlExecError(outputString, err) {
			break
		}
		if logf != nil {
			logf("[%s] Transient kubectl exec error in step %q (attempt %d/%d), retrying in %v: %v",
				time.Now().Format("15:04:05"), stepName, attempt, attempts, backoff, err)
		}
		retryTimer := time.NewTimer(backoff)
		select {
		case <-stepCtx.Done():
			retryTimer.Stop()
			break retryLoop
		case <-retryTimer.C:
		}
		backoff *= 2
	}
	close(done)
	<-watcherDone

	if err != nil && hung && ctx.Err() == nil {
		return outputString, fmt.Errorf("HANG_DETECTED: step %q timed out after %v (deadline %v + %v injected downtime)", stepName, hungElapsed.Round(time.Millisecond), timeout, hungDowntime.Round(time.Millisecond))
	}
	return outputString, err
}

func getPodUID(podName, namespace string) string {
	out, err := exec.Command("kubectl", "get", "pod", podName, "-n", namespace, "-o", "jsonpath={.metadata.uid}").Output()
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(out))
}

var tortureMonitoredContainers = []string{
	"objectfs-controller",
	"streamserver",
	"objectfs-node-daemon",
	"objectfs-fuse-holder",
}

type containerKey struct {
	pod       string
	container string
}

type containerState struct {
	uid          string
	restartCount int
}

func getContainerStates(namespace string, containers []string) (map[containerKey]containerState, error) {
	states := make(map[containerKey]containerState)
	for _, container := range containers {
		query := fmt.Sprintf(`jsonpath={range .items[*]}{.metadata.name}{"\t"}{.metadata.uid}{"\t"}{.status.containerStatuses[?(@.name==%q)].restartCount}{"\n"}{end}`, container)
		command := exec.Command("kubectl", "get", "pods", "-n", namespace, "-l", "app="+container, "-o", query)
		var stderr strings.Builder
		command.Stderr = &stderr
		output, err := command.Output()
		if err != nil {
			return nil, fmt.Errorf("kubectl get pods -l app=%s: %w (%s)", container, err, strings.TrimSpace(stderr.String()))
		}
		found := 0
		for _, line := range strings.Split(strings.TrimRight(string(output), "\n"), "\n") {
			if line == "" {
				continue
			}
			fields := strings.Split(line, "\t")
			if len(fields) != 3 || fields[0] == "" || fields[1] == "" || fields[2] == "" {
				return nil, fmt.Errorf("container %q status missing: %q", container, line)
			}
			restartCount, err := strconv.Atoi(fields[2])
			if err != nil {
				return nil, fmt.Errorf("parse restart count %q for %s/%s: %w", fields[2], fields[0], container, err)
			}
			states[containerKey{pod: fields[0], container: container}] = containerState{uid: fields[1], restartCount: restartCount}
			found++
		}
		if found == 0 {
			return nil, fmt.Errorf("no pods found for app=%s", container)
		}
	}
	return states, nil
}

func compareContainerStates(expected, current map[containerKey]containerState) map[containerKey]string {
	mismatches := make(map[containerKey]string)
	for key, want := range expected {
		got, ok := current[key]
		if !ok {
			mismatches[key] = fmt.Sprintf("pod UID %s disappeared", want.uid)
			continue
		}
		if got.uid != want.uid {
			mismatches[key] = fmt.Sprintf("pod UID changed from %s to %s (restartCount=%d)", want.uid, got.uid, got.restartCount)
		} else if got.restartCount != want.restartCount {
			mismatches[key] = fmt.Sprintf("restartCount changed from %d to %d in pod UID %s", want.restartCount, got.restartCount, got.uid)
		}
	}
	for key, got := range current {
		if _, ok := expected[key]; !ok {
			mismatches[key] = fmt.Sprintf("unexpected pod UID %s appeared (restartCount=%d)", got.uid, got.restartCount)
		}
	}
	return mismatches
}

func recordExpectedPodReplacement(expected map[containerKey]containerState, oldPod, newPod, containerName, newUID string) error {
	oldKey := containerKey{pod: oldPod, container: containerName}
	previous, exists := expected[oldKey]
	if !exists {
		return fmt.Errorf("missing baseline state for %s/%s", oldPod, containerName)
	}
	if newPod == "" || newUID == "" || newUID == previous.uid {
		return fmt.Errorf("invalid replacement pod for %s/%s (old=%s/%q, new=%s/%q)", oldPod, containerName, oldPod, previous.uid, newPod, newUID)
	}
	if oldPod != newPod {
		delete(expected, oldKey)
	}
	expected[containerKey{pod: newPod, container: containerName}] = containerState{uid: newUID, restartCount: 0}
	return nil
}

type daemonPodInfo struct {
	name  string
	uid   string
	ready bool
}

func parseDaemonPodList(output string) ([]daemonPodInfo, error) {
	var pods []daemonPodInfo
	for _, line := range strings.Split(strings.TrimRight(output, "\n"), "\n") {
		if line == "" {
			continue
		}
		fields := strings.Split(line, "\t")
		if len(fields) != 3 || fields[0] == "" || fields[1] == "" {
			return nil, fmt.Errorf("unexpected daemon pod entry %q", line)
		}
		pods = append(pods, daemonPodInfo{name: fields[0], uid: fields[1], ready: fields[2] == "True"})
	}
	return pods, nil
}

func listDaemonPodsOnNode(nodeName, namespace, appLabel string) ([]daemonPodInfo, error) {
	query := `jsonpath={range .items[*]}{.metadata.name}{"\t"}{.metadata.uid}{"\t"}{.status.conditions[?(@.type=="Ready")].status}{"\n"}{end}`
	command := exec.Command("kubectl", "get", "pods", "-n", namespace, "-l", "app="+appLabel, "--field-selector", "spec.nodeName="+nodeName, "-o", query)
	var stderr strings.Builder
	command.Stderr = &stderr
	output, err := command.Output()
	if err != nil {
		return nil, fmt.Errorf("kubectl get pods -l app=%s on %s: %w (%s)", appLabel, nodeName, err, strings.TrimSpace(stderr.String()))
	}
	return parseDaemonPodList(string(output))
}

func waitForDaemonPodReplacedAndReady(t *testing.T, nodeName, namespace, appLabel, oldPodName, oldUID string, timeout time.Duration) (string, string, error) {
	t.Helper()
	t.Logf("Waiting up to %v for %s pod on %s to be replaced (old=%s/%s) and ready", timeout, appLabel, nodeName, oldPodName, oldUID)
	for deadline := time.Now().Add(timeout); time.Now().Before(deadline); time.Sleep(500 * time.Millisecond) {
		pods, err := listDaemonPodsOnNode(nodeName, namespace, appLabel)
		if err == nil && len(pods) == 1 && pods[0].name != oldPodName && pods[0].uid != oldUID && pods[0].ready {
			t.Logf("DaemonSet pod %s on %s replaced and ready as %s (UID: %s)", oldPodName, nodeName, pods[0].name, pods[0].uid)
			return pods[0].name, pods[0].uid, nil
		}
	}
	return "", "", fmt.Errorf("timed out waiting %v for %s pod on %s to be replaced and ready (old=%s/%s)", timeout, appLabel, nodeName, oldPodName, oldUID)
}

func waitForNewPodReady(t *testing.T, h *Harness, podName, namespace, oldUID string, timeout time.Duration) error {
	t.Helper()
	t.Logf("Waiting up to %v for pod %s to be replaced (new UID != %q) and ready in namespace %s", timeout, podName, oldUID, namespace)
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		uid := getPodUID(podName, namespace)
		if uid != "" && uid != oldUID {
			out, err := exec.Command("kubectl", "get", "pod", podName, "-n", namespace, "-o", "jsonpath={.status.conditions[?(@.type==\"Ready\")].status}").Output()
			if err == nil && strings.TrimSpace(string(out)) == "True" {
				t.Logf("Pod %s successfully replaced and ready (UID: %s)", podName, uid)
				return nil
			}
		}
		time.Sleep(500 * time.Millisecond)
	}
	return fmt.Errorf("timed out waiting %v for pod %s to be replaced and ready (old UID: %s)", timeout, podName, oldUID)
}

// waitForFsyncRecovery writes, fsyncs, and reads back a small probe file
// (> 4 KiB inline threshold) until it succeeds with matching SHA256, confirming
// the mount, controller, stream server, and object store have recovered before
// another disruption may start.
func waitForFsyncRecovery(ctx context.Context, t *testing.T, h *Harness, podName string, timeout time.Duration) (time.Duration, error) {
	t.Helper()
	const probeScript = `set -e
dd if=/dev/urandom of=/tmp/recovery_probe.src bs=4k count=2 status=none
expected=$(sha256sum /tmp/recovery_probe.src | awk '{print $1}')
dd if=/tmp/recovery_probe.src of=/data/.recovery_probe bs=4k conv=fsync status=none
dd if=/data/.recovery_probe of=/tmp/recovery_probe.dst bs=4k status=none
actual=$(sha256sum /tmp/recovery_probe.dst | awk '{print $1}')
rm -f /tmp/recovery_probe.src /tmp/recovery_probe.dst
[ "$expected" = "$actual" ]`
	start := time.Now()
	deadline := start.Add(timeout)
	var lastError error
	var lastOutput string
	for time.Now().Before(deadline) {
		if ctx.Err() != nil {
			return time.Since(start), ctx.Err()
		}
		attemptTimeout := 30 * time.Second
		if remaining := time.Until(deadline); remaining < attemptTimeout {
			attemptTimeout = remaining
		}
		output, err := runInPodWithDeadline(ctx, h, podName, "recovery_fsync_probe", attemptTimeout, nil, "/bin/sh", "-c", probeScript)
		if err == nil {
			return time.Since(start), nil
		}
		lastError = err
		lastOutput = strings.TrimSpace(output)
		select {
		case <-ctx.Done():
			return time.Since(start), ctx.Err()
		case <-time.After(500 * time.Millisecond):
		}
	}
	return time.Since(start), fmt.Errorf("timed out after %v waiting for fsync recovery (last error: %v, output: %s)", timeout, lastError, lastOutput)
}

func tortureLogDirectory(repositoryRoot string) string {
	artifactsDirectory := os.Getenv("ARTIFACTS")
	if artifactsDirectory == "" {
		artifactsDirectory = filepath.Join(repositoryRoot, ".artifacts")
	}
	return filepath.Join(artifactsDirectory, "torture-controller-logs")
}

func tortureFsxLogDirectory(repositoryRoot string) string {
	return filepath.Join(filepath.Dir(tortureLogDirectory(repositoryRoot)), "torture-fsx-logs")
}

func writeFsxArtifact(t *testing.T, repositoryRoot, fileName, content string) string {
	t.Helper()
	logDirectory := tortureFsxLogDirectory(repositoryRoot)
	if err := os.MkdirAll(logDirectory, 0755); err != nil {
		t.Logf("Warning: failed to create fsx log directory %s: %v", logDirectory, err)
		return ""
	}
	artifactPath := filepath.Join(logDirectory, fileName)
	if err := os.WriteFile(artifactPath, []byte(content), 0644); err != nil {
		t.Logf("Warning: failed to write fsx artifact %s: %v", artifactPath, err)
		return ""
	}
	return artifactPath
}

func readOptionalPodFile(t *testing.T, h *Harness, pod, path string) string {
	t.Helper()
	output, err := h.RunInPod(pod, "default", "/bin/sh", "-c", fmt.Sprintf("if [ -f %s ]; then cat %s; fi", path, path))
	if err != nil {
		t.Logf("Warning: failed to read %s on %s: %v", path, pod, err)
		return ""
	}
	return output
}

type fsxInstance struct {
	name     string
	pod      string
	instance int
	seed     int64
	fileName string
}

func (f fsxInstance) logFile() string        { return fmt.Sprintf("/tmp/%s.log", f.name) }
func (f fsxInstance) pidFile() string        { return fmt.Sprintf("/tmp/%s.pid", f.name) }
func (f fsxInstance) exitFile() string       { return fmt.Sprintf("/tmp/%s.exit", f.name) }
func (f fsxInstance) operationsFile() string { return fmt.Sprintf("/tmp/%s.bin.fsxops", f.name) }

func lastLines(content string, maxLines int) string {
	trimmed := strings.TrimRight(content, "\n")
	if trimmed == "" {
		return ""
	}
	lines := strings.Split(trimmed, "\n")
	if len(lines) <= maxLines {
		return trimmed
	}
	return strings.Join(lines[len(lines)-maxLines:], "\n")
}

// fsxErrorBlock returns fsx's failure details printed immediately before
// "LOG DUMP (" (such as READ BAD DATA offset/good/bad tables, size errors,
// or syscall errors), or the trailing lines when no log dump is present.
func fsxErrorBlock(logOutput string) string {
	if before, _, found := strings.Cut(logOutput, "\nLOG DUMP ("); found {
		if block := lastLines(before, 50); block != "" {
			return block
		}
	}
	return lastLines(logOutput, 50)
}

func formatFsxFailureDetail(instance fsxInstance, exitDescription, logOutput, operationsDump string) string {
	var builder strings.Builder
	fmt.Fprintf(&builder, "%s (%s, seed=%d, file=%s, exit=%s):",
		instance.name, instance.pod, instance.seed, instance.fileName, exitDescription)
	errorBlock := fsxErrorBlock(logOutput)
	tail := lastLines(logOutput, 50)
	if errorBlock != "" && errorBlock != tail {
		fmt.Fprintf(&builder, "\n--- error block ---\n%s", errorBlock)
	}
	fmt.Fprintf(&builder, "\n--- last log lines ---\n%s", tail)
	if strings.TrimSpace(operationsDump) != "" {
		fmt.Fprintf(&builder, "\n--- %s ---\n%s", filepath.Base(instance.operationsFile()), strings.TrimRight(operationsDump, "\n"))
	}
	return builder.String()
}

func startFsxInstance(ctx context.Context, h *Harness, instance fsxInstance, durationSeconds int, timeout time.Duration) error {
	startCommand := fmt.Sprintf(
		"rm -f %s %s %s %s %s.tmp %s /tmp/%s.bin.fsxgood /tmp/%s.bin.fsxlog; ("+
			"/usr/local/bin/fsx -P /tmp --duration=%d -S %d -l 16777216 -o 65536 -p 200 -C -I -0 -B -J -E %s > %s 2>&1 & "+
			"pid=$!; echo \"$pid\" > %s; wait \"$pid\"; rc=$?; printf '%%d\\n' \"$rc\" > %s.tmp && mv %s.tmp %s"+
			") </dev/null >/dev/null 2>&1 & "+
			"i=0; while [ ! -s %s ] && [ \"$i\" -lt 50 ]; do sleep 0.1 || sleep 1; i=$((i + 1)); done; [ -s %s ]",
		instance.fileName, instance.logFile(), instance.pidFile(), instance.exitFile(), instance.exitFile(),
		instance.operationsFile(), instance.name, instance.name,
		durationSeconds, instance.seed, instance.fileName, instance.logFile(),
		instance.pidFile(), instance.exitFile(), instance.exitFile(), instance.exitFile(),
		instance.pidFile(), instance.pidFile(),
	)
	_, err := runInPodWithDeadline(ctx, h, instance.pod, fmt.Sprintf("start_fsx_%s_%d", instance.pod, instance.instance), timeout, nil, "/bin/sh", "-c", startCommand)
	return err
}

func waitForFsxExit(h *Harness, instance fsxInstance, deadline time.Time) (int, bool, bool) {
	checkCommand := fmt.Sprintf(
		"if [ -s %s ]; then cat %s; elif kill -0 \"$(cat %s 2>/dev/null)\" 2>/dev/null; then echo RUNNING; else echo MISSING; fi",
		instance.exitFile(), instance.exitFile(), instance.pidFile(),
	)
	var missingSince time.Time
	for {
		output, err := h.RunInPod(instance.pod, "default", "/bin/sh", "-c", checkCommand)
		status := strings.TrimSpace(output)
		if err == nil {
			if exitCode, parseErr := strconv.Atoi(status); parseErr == nil {
				return exitCode, true, false
			}
			if status == "MISSING" {
				if missingSince.IsZero() {
					missingSince = time.Now()
				} else if time.Since(missingSince) >= 5*time.Second {
					return 0, false, false
				}
			} else {
				missingSince = time.Time{}
			}
		}
		if !time.Now().Before(deadline) {
			return 0, false, status == "RUNNING"
		}
		time.Sleep(500 * time.Millisecond)
	}
}

func writeTortureLog(t *testing.T, repositoryRoot, podName, filePrefix, reason string, sequence int, logs string) string {
	t.Helper()
	logDirectory := tortureLogDirectory(repositoryRoot)
	if err := os.MkdirAll(logDirectory, 0755); err != nil {
		t.Logf("Warning: failed to create torture log directory %s: %v", logDirectory, err)
		return ""
	}
	logPath := filepath.Join(logDirectory, fmt.Sprintf("%s-%02d-%s-%s.log", filePrefix, sequence, time.Now().Format("150405"), reason))
	if err := os.WriteFile(logPath, []byte(logs+"\n"), 0644); err != nil {
		t.Logf("Warning: failed to write %s log %s: %v", podName, logPath, err)
		return ""
	}
	t.Logf("[%s] Saved %s log (%d bytes) to %s", time.Now().Format("15:04:05"), podName, len(logs), logPath)
	return logPath
}

func saveContainerLog(t *testing.T, h *Harness, podName, containerName, filePrefix, reason string, sequence int) string {
	t.Helper()
	logs := h.getContainerLogs(podName, containerName, "default", false)
	return writeTortureLog(t, h.GetGitRoot(), podName, filePrefix, reason, sequence, logs)
}

func dumpAllDiagnosticLogs(t *testing.T, h *Harness, pod1, pod2 string) {
	t.Log("======= DIAGNOSTIC LOG DUMP =======")
	t.Logf("ObjectFS Controller Logs:\n%s", h.GetPodLogsByName("objectfs-controller-0", "default"))
	t.Logf("StreamServer Logs:\n%s", h.GetPodLogsByName("streamserver-0", "default"))
	t.Logf("Node Daemon Logs:\n%s", h.GetPodLogs("app=objectfs-node-daemon", "default"))
	t.Logf("Snapshot Controller Logs:\n%s", h.GetPodLogs("app.kubernetes.io/name=snapshot-controller", "kube-system"))
	if pod1 != "" {
		out, _ := h.RunInPod(pod1, "default", "/bin/sh", "-c", "tail -n 200 /tmp/fsx_*.log 2>/dev/null || true")
		t.Logf("Pod 1 (%s) fsx Logs:\n%s", pod1, out)
	}
	if pod2 != "" {
		out, _ := h.RunInPod(pod2, "default", "/bin/sh", "-c", "tail -n 200 /tmp/fsx_*.log 2>/dev/null || true")
		t.Logf("Pod 2 (%s) fsx Logs:\n%s", pod2, out)
	}
	t.Log("===================================")
}

var hangDumpOnce sync.Once

// captureGoroutineDumpsOnHang captures a full goroutine dump from the controller pod
// and from each node daemon pod using Go's built-in SIGQUIT behavior.
// It is called after diagnostic logs are captured so pre-hang logs are not overwritten.
func captureGoroutineDumpsOnHang(t *testing.T, h *Harness) {
	hangDumpOnce.Do(func() {
		t.Log("======= CAPTURING GOROUTINE DUMPS ON HANG DETECTED =======")

		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
		defer cancel()

		type podTarget struct {
			pod        string
			container  string
			binaryPath string
			role       string
		}

		var targets []podTarget

		controllerPods := h.getPodNames("app=objectfs-controller", "default")
		if len(controllerPods) == 0 {
			t.Log("Warning: no controller pods found to capture goroutine dumps")
		}
		for _, pod := range controllerPods {
			targets = append(targets, podTarget{
				pod:        pod,
				container:  "objectfs-controller",
				binaryPath: "/usr/local/bin/objectfs-controller",
				role:       "Controller",
			})
		}

		daemonPods := h.getPodNames("app=objectfs-node-daemon", "default")
		if len(daemonPods) == 0 {
			t.Log("Warning: no node daemon pods found to capture goroutine dumps")
		}
		for _, pod := range daemonPods {
			targets = append(targets, podTarget{
				pod:        pod,
				container:  "objectfs-node-daemon",
				binaryPath: "/usr/local/bin/objectfs-node-daemon",
				role:       "Node Daemon",
			})
		}

		if len(targets) == 0 {
			return
		}

		type captureResult struct {
			target podTarget
			dump   string
			err    error
		}
		results := make([]captureResult, len(targets))
		var waitGroup sync.WaitGroup

		for index, target := range targets {
			waitGroup.Add(1)
			go func(targetIndex int, targetPod podTarget) {
				defer waitGroup.Done()
				dump, err := capturePodGoroutineDump(ctx, t, targetPod.pod, targetPod.container, targetPod.binaryPath)
				results[targetIndex] = captureResult{target: targetPod, dump: dump, err: err}
			}(index, target)
		}
		waitGroup.Wait()

		for _, result := range results {
			if result.err != nil {
				t.Logf("Failed to capture goroutine dump from %s (%s / %s): %v",
					result.target.role, result.target.pod, result.target.container, result.err)
			} else {
				t.Logf("======= GOROUTINE DUMP: %s (%s / %s) =======\n%s\n=======================================================",
					result.target.role, result.target.pod, result.target.container, result.dump)
			}
		}
		t.Log("==========================================================")
	})
}

// sigquitDaemonScript locates the target daemon binary under /proc (or an optional
// procRoot passed as $2 for testing) within the current container's cgroup and delivers
// SIGQUIT to it. It relies only on POSIX /bin/sh builtins and coreutils (cat, tr)
// installed in debian:bookworm-slim, avoiding PID 1 because objectfs-node-daemon runs
// with hostPID: true where PID 1 is the node's init process.
const sigquitDaemonScript = `target="$1"
proc_root="${2:-/proc}"
self_cgroup="$(cat "$proc_root/self/cgroup" 2>/dev/null || true)"
for process in "$proc_root"/[0-9]*; do
	[ -d "$process" ] || continue
	process_id="${process##*/}"
	[ "$process_id" = "$$" ] && continue
	if [ -n "$self_cgroup" ]; then
		cgroup="$(cat "$process/cgroup" 2>/dev/null || true)"
		[ "$cgroup" = "$self_cgroup" ] || continue
	fi
	cmdline="$(tr '\0' ' ' 2>/dev/null < "$process/cmdline" || true)"
	case "$cmdline" in
		"$target"|"$target "*)
			kill -QUIT "$process_id" && exit 0
			;;
	esac
done
echo "no matching process found for $target" >&2
exit 1`

// capturePodGoroutineDump delivers SIGQUIT to the target daemon process inside the container
// and polls container logs for the resulting Go goroutine dump.
func capturePodGoroutineDump(ctx context.Context, t *testing.T, pod, container, binaryPath string) (string, error) {
	signalCtx, signalCancel := context.WithTimeout(ctx, 5*time.Second)
	defer signalCancel()

	command := exec.CommandContext(signalCtx, "kubectl", "exec", pod, "-n", "default", "-c", container, "--", "/bin/sh", "-c", sigquitDaemonScript, "_", binaryPath)
	if output, executeError := command.CombinedOutput(); executeError != nil {
		// The container process exits immediately on SIGQUIT, so kubectl exec returning an error is expected.
		t.Logf("Note: kubectl exec SIGQUIT %s on %s/%s returned: %v (output: %s)", binaryPath, pod, container, executeError, strings.TrimSpace(string(output)))
	}

	pollDeadline := time.Now().Add(5 * time.Second)
	var lastLogs string
	for time.Now().Before(pollDeadline) {
		select {
		case <-ctx.Done():
			return "", ctx.Err()
		default:
		}

		logCommand := exec.CommandContext(ctx, "kubectl", "logs", pod, "-n", "default", "-c", container)
		output, err := logCommand.CombinedOutput()
		if err == nil {
			lastLogs = string(output)
			if dump := extractGoroutineTrace(lastLogs); dump != "" {
				return dump, nil
			}
		}

		previousLogCommand := exec.CommandContext(ctx, "kubectl", "logs", pod, "-n", "default", "-c", container, "--previous")
		previousOutput, previousErr := previousLogCommand.CombinedOutput()
		if previousErr == nil {
			lastLogs = string(previousOutput)
			if dump := extractGoroutineTrace(lastLogs); dump != "" {
				return dump, nil
			}
		}

		time.Sleep(200 * time.Millisecond)
	}

	if lastLogs == "" {
		return "", fmt.Errorf("no logs retrieved for pod %s/%s after SIGQUIT", pod, container)
	}
	return "", fmt.Errorf("goroutine dump not found in pod logs after SIGQUIT for pod %s/%s (last logs retrieved: %d bytes)", pod, container, len(lastLogs))
}

// extractGoroutineTrace locates and extracts the goroutine stack trace from raw container log output.
func extractGoroutineTrace(s string) string {
	if index := strings.LastIndex(s, "SIGQUIT: quit"); index != -1 {
		return strings.TrimSpace(s[index:])
	}
	return ""
}

func copyFsxToPod(t *testing.T, h *Harness, podName string) {
	t.Helper()
	localFsx := filepath.Join(h.GetGitRoot(), ".build/bin/fsx")
	if _, err := os.Stat(localFsx); os.IsNotExist(err) {
		cmd := exec.Command(filepath.Join(h.GetGitRoot(), "dev/tasks/build-fsx"))
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("failed to build fsx: %v (out: %s)", err, out)
		}
	}

	_, _ = h.RunInPod(podName, "default", "/bin/sh", "-c", "mkdir -p /usr/local/bin")

	// Attempt fast transfer via kubectl cp
	cmd := exec.Command("kubectl", "cp", localFsx, fmt.Sprintf("%s:/usr/local/bin/fsx", podName), "-n", "default")
	out, err := cmd.CombinedOutput()
	if err == nil {
		_, _ = h.RunInPod(podName, "default", "chmod", "+x", "/usr/local/bin/fsx")
		return
	}

	t.Logf("kubectl cp failed (%v, out: %s); falling back to base64 transfer", err, out)
	data, err := os.ReadFile(localFsx)
	if err != nil {
		t.Fatalf("failed to read local fsx: %v", err)
	}
	encoded := base64.StdEncoding.EncodeToString(data)
	const chunkSize = 32 * 1024
	_, _ = h.RunInPod(podName, "default", "/bin/sh", "-c", "rm -f /tmp/fsx.b64 /usr/local/bin/fsx")
	for i := 0; i < len(encoded); i += chunkSize {
		end := i + chunkSize
		if end > len(encoded) {
			end = len(encoded)
		}
		chunk := encoded[i:end]
		_, err := h.RunInPod(podName, "default", "/bin/sh", "-c", fmt.Sprintf("printf '%%s' '%s' >> /tmp/fsx.b64", chunk))
		if err != nil {
			t.Fatalf("failed to write base64 chunk to pod %s: %v", podName, err)
		}
	}
	_, err = h.RunInPod(podName, "default", "/bin/sh", "-c", "base64 -d /tmp/fsx.b64 > /usr/local/bin/fsx && chmod +x /usr/local/bin/fsx && rm -f /tmp/fsx.b64")
	if err != nil {
		t.Fatalf("failed to decode fsx in pod %s: %v", podName, err)
	}
}

func setupObjectFSTortureCluster(t *testing.T, clusterName string) (*Harness, string, string, string) {
	t.Helper()
	externalBackendURL, externalScheme, useExternalBackend := prepareExternalBackend(t, "torture")
	h := NewHarness(t, clusterName)
	h.SetupMultiNode(2)
	t.Cleanup(func() {
		if t.Failed() {
			h.DumpDiagnosticLogs(t)
		}
	})

	nodes := h.GetWorkerNodeNames()
	if len(nodes) < 2 {
		nodes = h.GetNodeNames()
	}
	if len(nodes) < 2 {
		t.Fatalf("Expected at least 2 nodes in kind cluster, found %d: %v", len(nodes), nodes)
	}
	node1 := nodes[0]
	node2 := nodes[1]

	experimentRoot := h.GetGitRoot()

	// Ensure fsx binary is built on host
	fsxPath := filepath.Join(experimentRoot, ".build/bin/fsx")
	if _, err := os.Stat(fsxPath); os.IsNotExist(err) {
		t.Logf("Building fsx binary via dev/tasks/build-fsx...")
		cmd := exec.Command(filepath.Join(experimentRoot, "dev/tasks/build-fsx"))
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("dev/tasks/build-fsx failed: %v\nOutput: %s", err, string(out))
		}
	}

	// Deploy FakeS3
	fakes3Manifest := `
apiVersion: v1
kind: Service
metadata:
  name: fakes3
  namespace: default
spec:
  ports:
    - port: 9000
      targetPort: 9000
  selector:
    app: fakes3
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: fakes3
  namespace: default
spec:
  replicas: 1
  selector:
    matchLabels:
      app: fakes3
  template:
    metadata:
      labels:
        app: fakes3
    spec:
      containers:
        - name: fakes3
          image: fakes3
          args: ["--listen=0.0.0.0:9000", "--buckets=objectfs-bucket", "--quiet", "--latency=25ms", "--latency-jitter=15ms"]
          ports:
            - containerPort: 9000
`

	backendURL := "s3://objectfs-bucket?endpoint=http://fakes3:9000&region=us-east-1&s3ForcePathStyle=true"
	if useExternalBackend {
		backendURL = externalBackendURL
	}

	// ObjectFS manifest with object-storage backend, --debug-mutation-check on controller and --debug on node-daemon
	objectfsManifestPath := filepath.Join(experimentRoot, "k8s/objectfs.yaml")
	b, err := os.ReadFile(objectfsManifestPath)
	if err != nil {
		t.Fatalf("Failed to read objectfs manifest: %v", err)
	}
	objectfsManifest := string(b)
	objectfsManifest = strings.ReplaceAll(objectfsManifest, "namespace: kube-objectfs-system", "namespace: default")
	objectfsManifest = strings.ReplaceAll(objectfsManifest, `STORAGE_BACKEND: ""`, fmt.Sprintf("STORAGE_BACKEND: %q", backendURL))

	// Enable mutation checking and a short compaction delete grace period on controller
	// (shorter than packCompactionInterval so later passes delete covered inputs during the run).
	controllerEnvironment := [][2]string{
		{"STORAGE_DEBUG_MUTATION_CHECK", "true"},
		{"STORAGE_COMPACT_DELETE_GRACE_PERIOD", "60s"},
	}
	if !useExternalBackend {
		controllerEnvironment = append([][2]string{
			{"AWS_ACCESS_KEY_ID", "fakes3"},
			{"AWS_SECRET_ACCESS_KEY", "fakes3"},
			{"AWS_REGION", "us-east-1"},
		}, controllerEnvironment...)
	}
	objectfsManifest = prependEnvBefore(objectfsManifest, "POD_NAMESPACE", controllerEnvironment)

	// Enable debug logging on node daemon.
	objectfsManifest = prependEnvBefore(objectfsManifest, "NODE_ID", [][2]string{
		{"STORAGE_DEBUG", "true"},
	})

	// Pin controller to node1 initially and set 5s termination grace period for fast pod recycling
	objectfsManifest = strings.ReplaceAll(objectfsManifest, "terminationGracePeriodSeconds: 60", "terminationGracePeriodSeconds: 5")
	// Snapshot clones copy all referenced blobs synchronously in CreateVolume; give csi-provisioner
	// headroom beyond its 15s default timeout when cloning a multi-thousand-blob torture snapshot.
	const extraCreateMetadataArg = `            - "--extra-create-metadata"`
	if !strings.Contains(objectfsManifest, extraCreateMetadataArg) {
		t.Fatalf("expected csi-provisioner arg %q in %s", extraCreateMetadataArg, objectfsManifestPath)
	}
	objectfsManifest = strings.Replace(objectfsManifest, extraCreateMetadataArg, extraCreateMetadataArg+"\n            - \"--timeout=5m\"", 1)
	nodeSelectorNode1 := fmt.Sprintf("nodeSelector:\n        kubernetes.io/hostname: %s\n      tolerations:\n        - key: \"node-role.kubernetes.io/control-plane\"\n          operator: \"Exists\"\n          effect: \"NoSchedule\"\n      serviceAccountName: objectfs-controller", node1)
	objectfsManifest = strings.ReplaceAll(objectfsManifest, "serviceAccountName: objectfs-controller", nodeSelectorNode1)

	// WAL buffer manifest
	walManifestPath := filepath.Join(experimentRoot, "k8s/wal.yaml")
	b, err = os.ReadFile(walManifestPath)
	if err != nil {
		t.Fatalf("Failed to read wal manifest: %v", err)
	}
	walManifest := string(b)
	walManifest = strings.ReplaceAll(walManifest, "namespace: kube-objectfs-system", "namespace: default")
	walManifest = strings.ReplaceAll(walManifest, "terminationGracePeriodSeconds: 45", "terminationGracePeriodSeconds: 5")
	walNodeSelectorNode1 := fmt.Sprintf("nodeSelector:\n        kubernetes.io/hostname: %s\n      tolerations:\n        - key: \"node-role.kubernetes.io/control-plane\"\n          operator: \"Exists\"\n          effect: \"NoSchedule\"\n      serviceAccountName: streamserver", node1)
	walManifest = strings.ReplaceAll(walManifest, "serviceAccountName: streamserver", walNodeSelectorNode1)
	if !useExternalBackend {
		walManifest = prependEnvBefore(walManifest, "POD_NAMESPACE", [][2]string{
			{"AWS_ACCESS_KEY_ID", "fakes3"},
			{"AWS_SECRET_ACCESS_KEY", "fakes3"},
			{"AWS_REGION", "us-east-1"},
		})
	}
	var otelDeployed bool
	objectfsManifest, walManifest, otelDeployed = enableClusterOTel(t.Logf, clusterName, objectfsManifest, walManifest)
	if otelDeployed {
		t.Cleanup(func() {
			saveOTelArtifacts(t.Logf, clusterName)
		})
	}
	if useExternalBackend {
		objectfsManifest, walManifest = configureTortureExternalCredentials(t, externalScheme, objectfsManifest, walManifest)
	}
	objectfsManifest = configureTortureEncryption(t, objectfsManifest)
	objectfsManifest, err = injectNodeDaemonGRPCLogging(objectfsManifest)
	if err != nil {
		t.Fatalf("Failed to inject node daemon gRPC logging: %v", err)
	}

	t.Logf("Deploying ObjectFS (on %s) and StreamServer with --debug-mutation-check and mounts --debug", node1)
	manifests := map[string]string{
		"objectfs":     objectfsManifest,
		"streamserver": walManifest,
	}
	if !useExternalBackend {
		manifests["fakes3"] = fakes3Manifest
	}
	h.ApDeploy(t, manifests)

	if !useExternalBackend {
		if err := h.WaitForDeployment("fakes3", "default", 2*time.Minute); err != nil {
			t.Fatalf("FakeS3 deployment failed to start: %v", err)
		}
	}

	h.RunCommand("kubectl", "wait", "--for=condition=complete", "job/objectfs-certsigner", "-n", "default", "--timeout=60s")

	if err := h.WaitForStatefulSet("streamserver", "default", 2*time.Minute); err != nil {
		t.Fatalf("StreamServer failed to start: %v", err)
	}
	if err := h.WaitForStatefulSet("objectfs-controller", "default", 2*time.Minute); err != nil {
		t.Fatalf("ObjectFS Controller failed to start on %s: %v", node1, err)
	}
	if err := h.WaitForDaemonSet("objectfs-fuse-holder", "default", 2*time.Minute); err != nil {
		t.Fatalf("ObjectFS FUSE Holder failed to start: %v", err)
	}
	if err := h.WaitForDaemonSet("objectfs-node-daemon", "default", 2*time.Minute); err != nil {
		t.Fatalf("ObjectFS Node Daemon failed to start: %v", err)
	}

	adminPodYaml := `
apiVersion: v1
kind: Pod
metadata:
  name: objectfs-admin-pod
  namespace: default
  labels:
    app: objectfs-admin
spec:
  containers:
    - name: client
      image: images.local/objectfs-controller:e2e
      imagePullPolicy: Never
      command: ["/bin/sh", "-c", "sleep 36000"]
      volumeMounts:
        - name: certs-client
          mountPath: /etc/objectfs/certs/client
          readOnly: true
  volumes:
    - name: certs-client
      secret:
        secretName: objectfs-admin-client
        items:
          - key: tls.key
            path: tls.key
          - key: tls.crt
            path: tls.crt
          - key: ca.crt
            path: trust/ca.crt
`
	h.KubectlApplyContent("objectfs-admin-pod", adminPodYaml)
	if err := h.WaitForPodReady("objectfs-admin-pod", "default", 2*time.Minute); err != nil {
		t.Fatalf("objectfs-admin-pod failed to start: %v", err)
	}

	return h, node1, node2, externalBackendURL
}

func listVolumePacks(ctx context.Context, h *Harness, podName, volumeID string) (map[string]struct{}, error) {
	prefix := "packs/" + volumeID + "/"
	packs := make(map[string]struct{})
	var continuationToken string
	for {
		listURL := "http://fakes3.default.svc:9000/objectfs-bucket?list-type=2&prefix=" + url.QueryEscape(prefix)
		if continuationToken != "" {
			listURL += "&continuation-token=" + url.QueryEscape(continuationToken)
		}
		out, err := runInPodWithDeadline(ctx, h, podName, "list_volume_packs", 30*time.Second, nil, "wget", "-q", "-O", "-", listURL)
		if err != nil {
			return nil, fmt.Errorf("list %s: %w", prefix, err)
		}
		var page struct {
			IsTruncated           bool   `xml:"IsTruncated"`
			NextContinuationToken string `xml:"NextContinuationToken"`
			Contents              []struct {
				Key string `xml:"Key"`
			} `xml:"Contents"`
		}
		if err := xml.Unmarshal([]byte(out), &page); err != nil {
			return nil, fmt.Errorf("parse list response for %s: %w", prefix, err)
		}
		for _, item := range page.Contents {
			if strings.HasSuffix(item.Key, ".pack") {
				packs[item.Key] = struct{}{}
			}
		}
		if !page.IsTruncated {
			return packs, nil
		}
		continuationToken = page.NextContinuationToken
	}
}

// sampleProcessResourcesScript locates the target binary under /proc in the
// container's cgroup (avoiding PID 1 on hostPID: true node daemons) and prints
// "<VmRSS_KiB> <open_fds> <disk_bytes>".
const sampleProcessResourcesScript = `target="$1"; data_dir="${2:-}"
self_cg="$(cat /proc/self/cgroup 2>/dev/null || true)"
for proc in /proc/[0-9]*; do
	[ -d "$proc" ] && [ "${proc##*/}" != "$$" ] || continue
	[ -z "$self_cg" ] || [ "$(cat "$proc/cgroup" 2>/dev/null || true)" = "$self_cg" ] || continue
	case "$(tr '\0' ' ' 2>/dev/null < "$proc/cmdline" || true)" in "$target"|"$target "*)
		rss=""
		while IFS= read -r line; do
			case "$line" in VmRSS:*) set -- $line; rss="$2"; break ;; esac
		done < "$proc/status"
		[ -n "$rss" ] || { echo "VmRSS not found" >&2; exit 1; }
		fds=0; for fd in "$proc/fd"/*; do [ -e "$fd" ] || [ -L "$fd" ] || continue; fds=$((fds + 1)); done
		disk=-1; [ -n "$data_dir" ] && [ -d "$data_dir" ] && disk="$(du -sb "$data_dir" 2>/dev/null | cut -f1)"
		printf '%s %s %s\n' "$rss" "$fds" "${disk:--1}"; exit 0 ;;
	esac
done
echo "no matching process found for $target" >&2; exit 1`

func countFakeS3Objects(ctx context.Context, h *Harness, podName string) (int, error) {
	count, token := 0, ""
	for {
		listURL := "http://fakes3.default.svc:9000/objectfs-bucket?list-type=2"
		if token != "" {
			listURL += "&continuation-token=" + url.QueryEscape(token)
		}
		output, err := h.RunInPodContext(ctx, podName, "default", "wget", "-q", "-O", "-", listURL)
		if err != nil {
			return 0, err
		}
		var page struct {
			IsTruncated           bool       `xml:"IsTruncated"`
			NextContinuationToken string     `xml:"NextContinuationToken"`
			Contents              []struct{} `xml:"Contents"`
		}
		if err := xml.Unmarshal([]byte(output), &page); err != nil {
			return 0, err
		}
		count += len(page.Contents)
		if !page.IsTruncated {
			return count, nil
		}
		token = page.NextContinuationToken
	}
}

type resourceMetricRange struct {
	baseline, peak, end int64
	samples             int
}

func (r *resourceMetricRange) record(value int64) {
	if r.samples == 0 {
		r.baseline, r.peak = value, value
	} else if value > r.peak {
		r.peak = value
	}
	r.end = value
	r.samples++
}

func (r resourceMetricRange) format(asBytes bool) string {
	if r.samples == 0 {
		return "n/a"
	}
	if asBytes {
		return fmt.Sprintf("%s -> %s -> %s", formatResourceBytes(r.baseline), formatResourceBytes(r.peak), formatResourceBytes(r.end))
	}
	return fmt.Sprintf("%d -> %d -> %d", r.baseline, r.peak, r.end)
}

type podResourceSeries struct{ rssBytes, openFDs, diskBytes resourceMetricRange }

type tortureResourceSampler struct {
	harness            *Harness
	objectStorePod     string
	externalBackendURL string
	pods               map[string]*podResourceSeries
	objects            resourceMetricRange
	summaryLogged      bool
}

func (s *tortureResourceSampler) Sample(ctx context.Context, t *testing.T, phase string) {
	t.Helper()
	targets := [][3]string{
		{"objectfs-controller-0", "objectfs-controller", "/var/lib/objectfs/controller"},
		{"streamserver-0", "streamserver", ""},
	}
	daemonPods := s.harness.getPodNames("app=objectfs-node-daemon", "default")
	slices.Sort(daemonPods)
	for _, pod := range daemonPods {
		targets = append(targets, [3]string{pod, "objectfs-node-daemon", ""})
	}

	sampleCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()

	type sampleResult struct {
		rssBytes, openFDs, diskBytes int64
		err                          error
	}
	results := make([]sampleResult, len(targets))
	var objectCount int
	var objectCountErr error
	var waitGroup sync.WaitGroup
	for index, target := range targets {
		waitGroup.Go(func() {
			output, err := runCommandStdout(sampleCtx, "kubectl", "exec", target[0], "-n", "default", "-c", target[1], "--",
				"/bin/sh", "-c", sampleProcessResourcesScript, "_", "/usr/local/bin/"+target[1], target[2])
			if err != nil {
				results[index].err = err
				return
			}
			var rssKiB, openFDs, diskBytes int64
			if parsed, scanErr := fmt.Sscanf(strings.TrimSpace(output), "%d %d %d", &rssKiB, &openFDs, &diskBytes); scanErr != nil || parsed != 3 || rssKiB < 0 || openFDs < 0 {
				results[index].err = fmt.Errorf("unexpected resource sample %q", strings.TrimSpace(output))
				return
			}
			results[index] = sampleResult{rssBytes: rssKiB * 1024, openFDs: openFDs, diskBytes: diskBytes}
		})
	}
	waitGroup.Go(func() {
		if s.externalBackendURL != "" {
			objectCount, objectCountErr = countObjectsInStore(sampleCtx, s.externalBackendURL)
		} else {
			objectCount, objectCountErr = countFakeS3Objects(sampleCtx, s.harness, s.objectStorePod)
		}
	})
	waitGroup.Wait()

	parts := make([]string, 0, len(targets)+1)
	for index, target := range targets {
		result := results[index]
		if result.err != nil {
			parts = append(parts, fmt.Sprintf("%s(skipped: %v)", target[0], result.err))
			continue
		}
		series := s.pods[target[0]]
		if series == nil {
			series = &podResourceSeries{}
			s.pods[target[0]] = series
		}
		series.rssBytes.record(result.rssBytes)
		series.openFDs.record(result.openFDs)
		part := fmt.Sprintf("%s(rss=%s fds=%d", target[0], formatResourceBytes(result.rssBytes), result.openFDs)
		if result.diskBytes >= 0 {
			series.diskBytes.record(result.diskBytes)
			part += " disk=" + formatResourceBytes(result.diskBytes)
		}
		parts = append(parts, part+")")
	}
	if objectCountErr != nil {
		parts = append(parts, fmt.Sprintf("object-store(skipped: %v)", objectCountErr))
	} else {
		s.objects.record(int64(objectCount))
		parts = append(parts, fmt.Sprintf("object-store(objects=%d)", objectCount))
	}
	t.Logf("[%s] Resource sample (%s): %s", time.Now().Format("15:04:05"), phase, strings.Join(parts, " "))
}

func formatResourceBytes(bytes int64) string {
	switch {
	case bytes >= 1<<30:
		return fmt.Sprintf("%.1fGiB", float64(bytes)/(1<<30))
	case bytes >= 1<<20:
		return fmt.Sprintf("%.1fMiB", float64(bytes)/(1<<20))
	case bytes >= 1<<10:
		return fmt.Sprintf("%.1fKiB", float64(bytes)/(1<<10))
	}
	return fmt.Sprintf("%dB", bytes)
}

func (s *tortureResourceSampler) LogSummary(t *testing.T) {
	t.Helper()
	if s.summaryLogged || (len(s.pods) == 0 && s.objects.samples == 0) {
		return
	}
	s.summaryLogged = true
	var builder strings.Builder
	builder.WriteString("Torture resource usage summary (baseline -> peak -> end):\n")
	for _, podName := range slices.Sorted(maps.Keys(s.pods)) {
		series := s.pods[podName]
		fmt.Fprintf(&builder, "  %-28s samples=%-3d rss=%-32s fds=%-18s staging_disk=%s\n",
			podName, series.rssBytes.samples, series.rssBytes.format(true), series.openFDs.format(false), series.diskBytes.format(true))
	}
	fmt.Fprintf(&builder, "  %-28s samples=%-3d objects=%s", "object-store", s.objects.samples, s.objects.format(false))
	t.Log(builder.String())
}

type compactPassRecord struct {
	outputPack  string
	inputPacks  []string
	completedAt time.Time
}

func parseCompactPacksOutput(output string) (summary, outputPack string, inputPacks []string) {
	trimmed := strings.TrimSpace(output)
	if strings.HasPrefix(trimmed, "No packs compacted") {
		if line, _, ok := strings.Cut(trimmed, "\n"); ok {
			return strings.TrimSpace(line), "", nil
		}
		return trimmed, "", nil
	}

	var blobsCopied, bytesRead, bytesWritten, inputCount string
	inInputPacks := false
	for _, line := range strings.Split(trimmed, "\n") {
		trimmedLine := strings.TrimSpace(line)
		if trimmedLine == "" {
			continue
		}
		switch {
		case strings.HasPrefix(trimmedLine, "Output pack:"):
			inInputPacks = false
			outputPack = strings.TrimSpace(strings.TrimPrefix(trimmedLine, "Output pack:"))
		case strings.HasPrefix(trimmedLine, "Blobs copied:"):
			inInputPacks = false
			blobsCopied = strings.TrimSpace(strings.TrimPrefix(trimmedLine, "Blobs copied:"))
		case strings.HasPrefix(trimmedLine, "Bytes read:"):
			inInputPacks = false
			bytesRead = strings.TrimSpace(strings.TrimPrefix(trimmedLine, "Bytes read:"))
		case strings.HasPrefix(trimmedLine, "Bytes written:"):
			inInputPacks = false
			bytesWritten = strings.TrimSpace(strings.TrimPrefix(trimmedLine, "Bytes written:"))
		case strings.HasPrefix(trimmedLine, "Input packs (") && strings.HasSuffix(trimmedLine, "):"):
			inputCount = strings.TrimSuffix(strings.TrimPrefix(trimmedLine, "Input packs ("), "):")
			inInputPacks = true
		case inInputPacks && strings.HasPrefix(line, "  ") && strings.HasSuffix(trimmedLine, ".pack"):
			inputPacks = append(inputPacks, trimmedLine)
		default:
			inInputPacks = false
		}
	}
	if outputPack != "" {
		return fmt.Sprintf("output_pack=%s input_packs=%s blobs=%s bytes_read=%s bytes_written=%s",
			outputPack, inputCount, blobsCopied, bytesRead, bytesWritten), outputPack, inputPacks
	}
	return strings.Join(strings.Fields(trimmed), " "), "", nil
}

func parseGarbageCollectOutput(output string) (summary string, deletedPacks []string) {
	trimmed := strings.TrimSpace(output)
	var mode, scanned, skipped, retained, rewritten, packCount, byteCount string
	var isApply bool
	for _, line := range strings.Split(trimmed, "\n") {
		trimmedLine := strings.TrimSpace(line)
		if trimmedLine == "" {
			continue
		}
		switch {
		case strings.HasPrefix(trimmedLine, "Mode:"):
			mode = strings.TrimSpace(strings.TrimPrefix(trimmedLine, "Mode:"))
			isApply = mode == "apply"
		case strings.HasPrefix(trimmedLine, "Packs scanned:"):
			scanned = strings.TrimSpace(strings.TrimPrefix(trimmedLine, "Packs scanned:"))
		case strings.HasPrefix(trimmedLine, "Packs skipped:"):
			skipped = strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(strings.TrimPrefix(trimmedLine, "Packs skipped:")), "(grace period)"))
		case strings.HasPrefix(trimmedLine, "Packs retained:"):
			retained = strings.TrimSpace(strings.TrimPrefix(trimmedLine, "Packs retained:"))
		case strings.HasPrefix(trimmedLine, "Rewritten packs:"):
			rewritten = strings.TrimSpace(strings.TrimPrefix(trimmedLine, "Rewritten packs:"))
		case strings.HasPrefix(trimmedLine, "Deleted packs:"):
			packCount = strings.TrimSpace(strings.TrimPrefix(trimmedLine, "Deleted packs:"))
		case strings.HasPrefix(trimmedLine, "Candidate packs:"):
			packCount = strings.TrimSpace(strings.TrimPrefix(trimmedLine, "Candidate packs:"))
		case strings.HasPrefix(trimmedLine, "Deleted bytes:"):
			byteCount = strings.TrimSpace(strings.TrimPrefix(trimmedLine, "Deleted bytes:"))
		case strings.HasPrefix(trimmedLine, "Reclaimable bytes:"):
			byteCount = strings.TrimSpace(strings.TrimPrefix(trimmedLine, "Reclaimable bytes:"))
		case isApply && strings.HasPrefix(line, "  ") && strings.HasSuffix(trimmedLine, ".pack"):
			deletedPacks = append(deletedPacks, trimmedLine)
		}
	}
	if mode != "" {
		return fmt.Sprintf("mode=%s scanned=%s skipped=%s retained=%s rewritten=%s packs=%s bytes=%s",
			mode, scanned, skipped, retained, rewritten, packCount, byteCount), deletedPacks
	}
	return strings.Join(strings.Fields(trimmed), " "), deletedPacks
}

func torturePVCPodYAML(podName, nodeName, claimName string, sleepSeconds int) string {
	return fmt.Sprintf(`
apiVersion: v1
kind: Pod
metadata:
  name: %s
spec:
  nodeSelector:
    kubernetes.io/hostname: %s
  containers:
    - name: app
      image: `+e2eTestClientImage+`
      imagePullPolicy: Never
      command: ["/bin/sh", "-c", "sleep %d"]
      volumeMounts:
        - name: data
          mountPath: /data
  volumes:
    - name: data
      persistentVolumeClaim:
        claimName: %s
`, podName, nodeName, sleepSeconds, claimName)
}

func TestObjectFSTortureE2E(t *testing.T) {
	requireE2EGroup(t, "torture")

	duration := 10 * time.Minute
	if dStr := os.Getenv("OBJECTFS_TORTURE_DURATION"); dStr != "" {
		if d, err := time.ParseDuration(dStr); err == nil && d > 0 {
			duration = d
		}
	}

	kPerNode := 4
	if kStr := os.Getenv("OBJECTFS_TORTURE_K"); kStr != "" {
		if k, err := strconv.Atoi(kStr); err == nil && k > 0 {
			kPerNode = k
		}
	}

	masterSeed := time.Now().UnixNano()
	if sStr := os.Getenv("OBJECTFS_TORTURE_SEED"); sStr != "" {
		if s, err := strconv.ParseInt(sStr, 10, 64); err == nil {
			masterSeed = s
		}
	}

	t.Logf("================================================================================")
	t.Logf("ObjectFS Torture Test: duration=%v, K=%d/node, masterSeed=%d", duration, kPerNode, masterSeed)
	t.Logf("Disruptions active: controller kill (~90s), streamserver kill (~120s), node daemon kill (FUSE fd handoff, ~155s), controller outage, object store outage with streamserver restart (~240s), VolumeSnapshot + clone, blob GC, pack compaction (~180s)")
	t.Logf("================================================================================")

	h, node1, node2, externalBackendURL := setupObjectFSTortureCluster(t, "objectfs-torture-e2e")

	const (
		sharedPVCName          = "torture-shared-pvc"
		midRunSnapshotName     = "torture-midrun-snapshot"
		midRunClonePVCName     = "torture-midrun-clone-pvc"
		midRunVerifierPodName  = "torture-midrun-snapshot-verifier"
		snapshotOnlyFile       = "snapshot_only_before_midrun.bin"
		postMidRunSentinelFile = "post_midrun_snapshot.txt"
	)
	pod1Name := "torture-worker-node1"
	pod2Name := "torture-worker-node2"

	expectedContainers, baselineErr := getContainerStates("default", tortureMonitoredContainers)
	if baselineErr != nil {
		t.Fatalf("Failed to record baseline container states: %v", baselineErr)
	}
	injectedKills := make(map[containerKey]int)
	for key, state := range expectedContainers {
		t.Logf("Baseline container status: %s/%s uid=%s restarts=%d", key.pod, key.container, state.uid, state.restartCount)
	}
	failWithDiagnostics := func(format string, args ...any) {
		t.Helper()
		message := fmt.Sprintf(format, args...)
		t.Error(message)
		dumpAllDiagnosticLogs(t, h, pod1Name, pod2Name)
		if strings.Contains(message, "HANG_DETECTED") {
			captureGoroutineDumpsOnHang(t, h)
		}
		t.FailNow()
	}
	checkContainers := func(when string) {
		current, err := getContainerStates("default", tortureMonitoredContainers)
		if err != nil {
			failWithDiagnostics("Failed to inspect container states (%s): %v", when, err)
		}
		mismatches := compareContainerStates(expectedContainers, current)
		if len(mismatches) == 0 {
			return
		}
		keys := slices.SortedFunc(maps.Keys(mismatches), func(left, right containerKey) int {
			return cmp.Or(strings.Compare(left.pod, right.pod), strings.Compare(left.container, right.container))
		})
		details := make([]string, 0, len(keys))
		for index, key := range keys {
			details = append(details, fmt.Sprintf("- %s/%s (injected kills=%d): %s", key.pod, key.container, injectedKills[key], mismatches[key]))
			if previousLogs := h.getContainerLogs(key.pod, key.container, "default", true); previousLogs != "" {
				writeTortureLog(t, h.GetGitRoot(), key.pod, key.container, "previous-unexpected-restart", index+1, previousLogs)
				t.Logf("Previous container log for %s/%s:\n%s", key.pod, key.container, previousLogs)
			}
		}
		failWithDiagnostics("Invariant 5 violated (%s): unexpected container restart(s):\n%s", when, strings.Join(details, "\n"))
	}
	recordPodReplacement := func(oldPod, newPod, containerName, newUID string) {
		if err := recordExpectedPodReplacement(expectedContainers, oldPod, newPod, containerName, newUID); err != nil {
			failWithDiagnostics("Failed to record replacement pod for %s/%s: %v", oldPod, containerName, err)
		}
		injectedKills[containerKey{pod: oldPod, container: containerName}]++
	}
	recordKill := func(podName, containerName string) {
		recordPodReplacement(podName, podName, containerName, getPodUID(podName, "default"))
	}

	var savedControllerLogs []string
	saveController := func(reason string) {
		if path := saveContainerLog(t, h, "objectfs-controller-0", "objectfs-controller", "controller", reason, len(savedControllerLogs)+1); path != "" {
			savedControllerLogs = append(savedControllerLogs, path)
		}
	}

	var savedStreamServerLogs []string
	saveStreamServer := func(reason string) {
		if path := saveContainerLog(t, h, "streamserver-0", "streamserver", "streamserver", reason, len(savedStreamServerLogs)+1); path != "" {
			savedStreamServerLogs = append(savedStreamServerLogs, path)
		}
	}

	var savedNodeDaemonLogs []string
	saveNodeDaemons := func(reason string) {
		daemonPods := h.getPodNames("app=objectfs-node-daemon", "default")
		slices.Sort(daemonPods)
		for _, pod := range daemonPods {
			podSuffix := strings.TrimPrefix(pod, "objectfs-node-daemon-")
			if path := saveContainerLog(t, h, pod, "objectfs-node-daemon", "node-daemon", fmt.Sprintf("%s-%s", reason, podSuffix), len(savedNodeDaemonLogs)+1); path != "" {
				savedNodeDaemonLogs = append(savedNodeDaemonLogs, path)
			}
		}
	}

	var fsxList []fsxInstance
	var savedFsxLogs []string
	var fsxArtifactsSaved bool
	recordFsxArtifact := func(remotePath, content string) {
		if content == "" {
			return
		}
		if path := writeFsxArtifact(t, h.GetGitRoot(), filepath.Base(remotePath), content); path != "" {
			savedFsxLogs = append(savedFsxLogs, path)
		}
	}
	saveFsxArtifacts := func() {
		if fsxArtifactsSaved {
			return
		}
		fsxArtifactsSaved = true
		for _, instance := range fsxList {
			for _, remotePath := range []string{instance.logFile(), instance.operationsFile()} {
				recordFsxArtifact(remotePath, readOptionalPodFile(t, h, instance.pod, remotePath))
			}
		}
		if len(savedFsxLogs) > 0 {
			t.Logf("[%s] Saved %d fsx artifact(s) to %s", time.Now().Format("15:04:05"), len(savedFsxLogs), tortureFsxLogDirectory(h.GetGitRoot()))
		}
	}

	resourceSampler := &tortureResourceSampler{
		harness: h, objectStorePod: pod1Name, externalBackendURL: externalBackendURL,
		pods: make(map[string]*podResourceSeries),
	}

	t.Cleanup(func() {
		resourceSampler.LogSummary(t)
		saveFsxArtifacts()
		saveController("end")
		saveStreamServer("end")
		saveNodeDaemons("end")
		if t.Failed() {
			dumpAllDiagnosticLogs(t, h, pod1Name, pod2Name)
			savedLogs := make([]string, 0, len(savedControllerLogs)+len(savedStreamServerLogs)+len(savedNodeDaemonLogs)+len(savedFsxLogs))
			savedLogs = append(savedLogs, savedControllerLogs...)
			savedLogs = append(savedLogs, savedStreamServerLogs...)
			savedLogs = append(savedLogs, savedNodeDaemonLogs...)
			savedLogs = append(savedLogs, savedFsxLogs...)
			if len(savedLogs) > 0 {
				t.Logf("Saved torture logs: %s", strings.Join(savedLogs, ", "))
			}
		}
	})

	sharedPVCYaml := fmt.Sprintf(`
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: %s
  namespace: default
spec:
  accessModes: [ReadWriteMany]
  storageClassName: objectfs-standard
  resources:
    requests:
      storage: 10Gi
`, sharedPVCName)
	h.KubectlApplyContent(sharedPVCName, sharedPVCYaml)

	pod1Yaml := torturePVCPodYAML(pod1Name, node1, sharedPVCName, 7200)
	pod2Yaml := torturePVCPodYAML(pod2Name, node2, sharedPVCName, 7200)

	t.Logf("Deploying torture worker Pod 1 on %s and Pod 2 on %s", node1, node2)
	h.KubectlApplyContent(pod1Name, pod1Yaml)
	h.KubectlApplyContent(pod2Name, pod2Yaml)

	if err := h.WaitForPodReady(pod1Name, "default", 2*time.Minute); err != nil {
		t.Fatalf("Pod 1 failed to start: %v", err)
	}
	if err := h.WaitForPodReady(pod2Name, "default", 2*time.Minute); err != nil {
		t.Fatalf("Pod 2 failed to start: %v", err)
	}
	volumeID, err := h.GetPVForPVC(sharedPVCName, "default")
	if err != nil {
		t.Fatalf("Failed to resolve PV for %s: %v", sharedPVCName, err)
	}
	t.Logf("Provisioned shared torture PVC %s -> volume %s", sharedPVCName, volumeID)

	// Copy statically built fsx binary to both pods
	t.Logf("Installing fsx binary to worker pods...")
	copyFsxToPod(t, h, pod1Name)
	copyFsxToPod(t, h, pod2Name)

	// Warm both mounts
	t.Logf("Warming mounts and establishing WatchVolume streams")
	_, err = h.RunInPod(pod1Name, "default", "/bin/sh", "-c", "echo 'warm-pod1' > /data/warm1.txt && sync /data/warm1.txt && cat /data/warm1.txt")
	if err != nil {
		t.Fatalf("Warm write on Pod 1 failed: %v", err)
	}
	_, err = h.RunInPod(pod2Name, "default", "/bin/sh", "-c", "echo 'warm-pod2' > /data/warm2.txt && sync /data/warm2.txt && cat /data/warm2.txt")
	if err != nil {
		t.Fatalf("Warm write on Pod 2 failed: %v", err)
	}

	testCtx, testCancel := context.WithCancel(t.Context())
	defer testCancel()

	resourceSampler.Sample(testCtx, t, "baseline")

	var fatalErrMu sync.Mutex
	var fatalErr error
	recordFatal := func(err error, captureHangDump bool) {
		fatalErrMu.Lock()
		isFirst := fatalErr == nil
		if isFirst {
			fatalErr = err
		}
		fatalErrMu.Unlock()
		if !isFirst {
			return
		}
		t.Errorf("%v", err)
		testCancel()
		dumpAllDiagnosticLogs(t, h, pod1Name, pod2Name)
		if captureHangDump {
			captureGoroutineDumpsOnHang(t, h)
		}
	}

	tracker := &outageTracker{}

	// Watchdog goroutine (Invariant 1: Nothing hangs). Allow enough headroom
	// past the active workload duration for post-run Blob GC, durability and
	// snapshot-clone verification, and final compaction over real GCS/S3.
	watchdogTimeout := duration + 25*time.Minute
	watchdogDone := make(chan struct{})
	defer close(watchdogDone)
	go func() {
		select {
		case <-watchdogDone:
			return
		case <-time.After(watchdogTimeout):
			t.Errorf("WATCHDOG TIMEOUT: Total torture test duration exceeded (%v)", watchdogTimeout)
			dumpAllDiagnosticLogs(t, h, pod1Name, pod2Name)
			captureGoroutineDumpsOnHang(t, h)
		}
	}()

	// -------------------------------------------------------------------------
	// Workload 1: fsx x K per node (all concurrent, mapped writes on)
	// -------------------------------------------------------------------------
	rng := rand.New(rand.NewSource(masterSeed))
	runStart := time.Now()
	runDeadline := runStart.Add(duration)
	fsxDurationSeconds := max(1, int((duration+time.Second-1)/time.Second))

	for i := 0; i < kPerNode; i++ {
		for nodeIndex, podName := range []string{pod1Name, pod2Name} {
			nodeNumber := nodeIndex + 1
			// fsx stores -S in a C int, rejects negative values with exit 90,
			// and replaces 0 with time/pid, so constrain seeds to 1..math.MaxInt32.
			seed := 1 + rng.Int63n(math.MaxInt32)
			name := fmt.Sprintf("fsx_n%d_%d", nodeNumber, i)
			fileName := fmt.Sprintf("/data/%s.bin", name)
			fsxList = append(fsxList, fsxInstance{name: name, pod: podName, instance: i, seed: seed, fileName: fileName})
			t.Logf("fsx Node %d instance %d: seed=%d file=%s", nodeNumber, i, seed, fileName)
		}
	}

	for _, instance := range fsxList {
		if err := startFsxInstance(testCtx, h, instance, fsxDurationSeconds, stepDeadline); err != nil {
			t.Fatalf("Failed to launch fsx instance %d on %s: %v", instance.instance, instance.pod, err)
		}
	}

	handleStepError := func(stepName, output string, err error) bool {
		if testCtx.Err() != nil {
			return true
		}
		if strings.Contains(err.Error(), "HANG_DETECTED") {
			recordFatal(fmt.Errorf("Invariant 1 violated: %v", err), true)
			return true
		}
		if detail := tracker.RecordResult(stepName, output, err); detail != "" {
			t.Logf("[%s] Unexpected workload error: %s", time.Now().Format("15:04:05"), detail)
		}
		return false
	}

	// -------------------------------------------------------------------------
	// Workload 2: Metadata churn on Node 1 (untar-plus-rename-plus-delete)
	//
	// Cross-node content checks are made only on fsynced files (file1.bin and
	// file2_renamed.bin). Data closed without fsync becomes visible on other
	// nodes asynchronously, once the sync-on-close pack is uploaded and metadata
	// is durable; the 30s background interval is the fallback, not the bound.
	// Expected hashes are computed from container-local /tmp before copying to
	// /data with fsync, and recorded only after sync completes.
	// -------------------------------------------------------------------------
	type churnState struct {
		step      int
		file1Hash string
		file2Hash string
	}

	var churnMu sync.RWMutex
	var latestChurn *churnState
	var churnVerifyingStep int
	var churnSteps int

	if _, err := h.RunInPod(pod1Name, "default", "/bin/sh", "-c", "rm -rf /data/churn /tmp/churn_src && mkdir -p /data/churn /tmp/churn_src"); err != nil {
		t.Fatalf("Failed to initialize /data/churn on %s: %v", pod1Name, err)
	}

	churnStop := make(chan struct{})
	var churnWg sync.WaitGroup
	churnWg.Add(1)
	go func() {
		defer churnWg.Done()
		step := 0
		var pendingChurnDeletes []int
		for {
			select {
			case <-churnStop:
				return
			default:
			}
			step++
			pendingChurnDeletes = append(pendingChurnDeletes, step)

			churnMu.RLock()
			pinnedStep := churnVerifyingStep
			latestStep := 0
			if latestChurn != nil {
				latestStep = latestChurn.step
			}
			churnMu.RUnlock()

			var removeCommands strings.Builder
			var remainingDeletes []int
			for _, candidate := range pendingChurnDeletes {
				if candidate <= step-3 && candidate != pinnedStep && candidate != latestStep {
					fmt.Fprintf(&removeCommands, "rm -rf /data/churn/dir_%d\n", candidate)
				} else {
					remainingDeletes = append(remainingDeletes, candidate)
				}
			}

			stepName := fmt.Sprintf("churn_step_%d", step)
			churnCmd := fmt.Sprintf(`
set -e
src1=/tmp/churn_src/file1.bin
src2=/tmp/churn_src/file2.bin
dd if=/dev/urandom of="$src1" bs=1k count=4 status=none
h1=$(sha256sum "$src1" | awk '{print $1}')
dd if=/dev/urandom of="$src2" bs=2k count=2 status=none
h2=$(sha256sum "$src2" | awk '{print $1}')
mkdir -p /data/churn/dir_%d/sub
dd if="$src1" of=/data/churn/dir_%d/file1.bin bs=1k conv=fsync status=none
dd if="$src2" of=/data/churn/dir_%d/sub/file2.bin bs=2k conv=fsync status=none
ln -s file1.bin /data/churn/dir_%d/sym1
mv /data/churn/dir_%d/sub/file2.bin /data/churn/dir_%d/sub/file2_renamed.bin
sync /data/churn/dir_%d/sub/file2_renamed.bin
%ssync /data/churn
rm -f "$src1" "$src2"
echo "$h1 $h2"
`, step, step, step, step, step, step, step, removeCommands.String())

			out, err := runInPodWithDeadline(testCtx, h, pod1Name, stepName, stepDeadline, tracker, "/bin/sh", "-c", churnCmd)
			if err != nil {
				if handleStepError(stepName, out, err) {
					return
				}
				time.Sleep(500 * time.Millisecond)
				continue
			}
			pendingChurnDeletes = remainingDeletes

			fields := strings.Fields(strings.TrimSpace(out))
			if len(fields) != 2 || len(fields[0]) != 64 || len(fields[1]) != 64 {
				recordFatal(fmt.Errorf("churn step %d produced unexpected hash output: %q", step, strings.TrimSpace(out)), false)
				return
			}
			churnMu.Lock()
			latestChurn = &churnState{
				step:      step,
				file1Hash: fields[0],
				file2Hash: fields[1],
			}
			churnMu.Unlock()
			churnSteps++
			time.Sleep(200 * time.Millisecond)
		}
	}()

	// -------------------------------------------------------------------------
	// Workload 3: Checkpoint writer on Node 1 & Cross-node readers on Node 2
	// -------------------------------------------------------------------------
	type durabilityEntry struct {
		path string
		hash string
	}

	var manifestMu sync.RWMutex
	manifest := make(map[string]string)
	var manifestEntries []durabilityEntry
	var writerSteps int

	if _, err := h.RunInPod(pod1Name, "default", "/bin/sh", "-c", "rm -rf /data/ckpt /tmp/ckpt_src && mkdir -p /data/ckpt /tmp/ckpt_src"); err != nil {
		t.Fatalf("Failed to initialize /data/ckpt on %s: %v", pod1Name, err)
	}

	writerStop := make(chan struct{})
	var writerWg sync.WaitGroup
	writerWg.Add(1)
	go func() {
		defer writerWg.Done()
		ckptNum := 0
		for {
			select {
			case <-writerStop:
				return
			default:
			}
			ckptNum++
			relPath := fmt.Sprintf("ckpt/f_%d.bin", ckptNum)
			fullPath := fmt.Sprintf("/data/%s", relPath)
			stepName := fmt.Sprintf("writer_ckpt_%d", ckptNum)
			writeCmd := fmt.Sprintf(`
set -e
src=/tmp/ckpt_src/current.bin
dd if=/dev/urandom of="$src" bs=4k count=4 status=none
hash=$(sha256sum "$src" | awk '{print $1}')
dd if="$src" of=%s bs=4k conv=fsync status=none
rm -f "$src"
echo "$hash"
`, fullPath)

			out, err := runInPodWithDeadline(testCtx, h, pod1Name, stepName, stepDeadline, tracker, "/bin/sh", "-c", writeCmd)
			if err != nil {
				if handleStepError(stepName, out, err) {
					return
				}
				time.Sleep(500 * time.Millisecond)
				continue
			}

			hash := strings.TrimSpace(out)
			if len(hash) != 64 {
				recordFatal(fmt.Errorf("checkpoint writer step %s produced unexpected hash output: %q", stepName, hash), false)
				return
			}
			manifestMu.Lock()
			manifest[relPath] = hash
			manifestEntries = append(manifestEntries, durabilityEntry{path: relPath, hash: hash})
			manifestMu.Unlock()
			writerSteps++
			time.Sleep(300 * time.Millisecond)
		}
	}()

	var readerCheckpointSteps int
	var readerChurnSteps int

	readerStop := make(chan struct{})
	var readerWg sync.WaitGroup
	readerWg.Add(1)
	go func() {
		defer readerWg.Done()
		checkedCheckpoints := make(map[string]bool)
		for {
			select {
			case <-readerStop:
				return
			default:
			}

			// 1. Cross-node reader: read manifest files via dd & sha256sum (plain read(2), not cat #278)
			manifestMu.RLock()
			var toCheck []durabilityEntry
			for _, entry := range manifestEntries {
				if !checkedCheckpoints[entry.path] {
					toCheck = append(toCheck, entry)
				}
			}
			manifestMu.RUnlock()

			for _, entry := range toCheck {
				stepName := fmt.Sprintf("reader_check_%s", entry.path)
				readCmd := fmt.Sprintf("set -e\ndd if=/data/%s of=/tmp/reader.bin bs=4k status=none\nh=$(sha256sum /tmp/reader.bin)\necho \"${h%% *}\"", entry.path)
				out, err := runInPodWithDeadline(testCtx, h, pod2Name, stepName, stepDeadline, tracker, "/bin/sh", "-c", readCmd)
				if err != nil {
					if handleStepError(stepName, out, err) {
						return
					}
					continue
				}
				gotHash := strings.TrimSpace(out)
				if gotHash != entry.hash {
					recordFatal(fmt.Errorf("Invariant 3 violated (Cross-node durability): %s expected %s, got %s", entry.path, entry.hash, gotHash), false)
					return
				}
				checkedCheckpoints[entry.path] = true
				readerCheckpointSteps++
			}

			// 2. Cross-node reader: verify committed churn tree against recorded expected state
			churnMu.Lock()
			snapChurn := latestChurn
			if snapChurn != nil {
				churnVerifyingStep = snapChurn.step
			}
			churnMu.Unlock()

			if snapChurn != nil {
				stepName := fmt.Sprintf("reader_churn_verify_step_%d", snapChurn.step)
				checkDir := fmt.Sprintf("/data/churn/dir_%d", snapChurn.step)
				f1Path := checkDir + "/file1.bin"
				f2Path := checkDir + "/sub/file2_renamed.bin"
				expectedF1 := snapChurn.file1Hash
				expectedF2 := snapChurn.file2Hash

				verifyCmd := fmt.Sprintf(`
set -e
stat %s >/dev/null
[ -d %s ]
h1=$(sha256sum %s) && h1=${h1%% *}
h2=$(sha256sum %s) && h2=${h2%% *}
echo "$h1 $h2"
`, checkDir, checkDir, f1Path, f2Path)

				out, err := runInPodWithDeadline(testCtx, h, pod2Name, stepName, stepDeadline, tracker, "/bin/sh", "-c", verifyCmd)
				churnMu.Lock()
				churnVerifyingStep = 0
				churnMu.Unlock()
				if err == nil {
					fields := strings.Fields(strings.TrimSpace(out))
					if len(fields) == 2 {
						if expectedF1 != "" && fields[0] != expectedF1 {
							recordFatal(fmt.Errorf("Invariant 3 / Churn verification failed: %s expected hash %s, got %s", f1Path, expectedF1, fields[0]), false)
							return
						}
						if expectedF2 != "" && fields[1] != expectedF2 {
							recordFatal(fmt.Errorf("Invariant 3 / Churn verification failed: %s expected hash %s, got %s", f2Path, expectedF2, fields[1]), false)
							return
						}
						readerChurnSteps++
					} else if handleStepError(stepName, out, fmt.Errorf("unexpected churn verify output (%d fields)", len(fields))) {
						return
					}
				} else if handleStepError(stepName, out, err) {
					return
				}
			}

			time.Sleep(500 * time.Millisecond)
		}
	}()

	// -------------------------------------------------------------------------
	// Disruption Schedule
	// -------------------------------------------------------------------------
	t.Logf("Starting disruption schedule for %v...", duration)

	streamCount := countDistinctControllerReplicationStreams(h)

	const (
		// 15s is long enough to outlast short transient retries and exercise
		// sustained object store unavailability across concurrent workloads,
		// while staying below DefaultRPCTimeout (90s) so in-flight RPCs pause
		// and recover instead of returning EIO to fsx by design.
		objectStoreOutageDuration = 15 * time.Second
		objectStoreOutageInterval = 240 * time.Second
		// 10s scaled to 0 plus controller pod startup (~5-30s) stays below
		// DefaultRPCTimeout (90s) so fsx survives the outage as a pause
		// (outages exceeding DefaultRPCTimeout are covered by TestObjectFSControllerOutageE2E).
		controllerOutageDuration        = 10 * time.Second
		packCompactionMaxInputBytes     = 1 << 20
		packCompactionTargetBytes       = 64 << 20
		packCompactionInterval          = 180 * time.Second
		packCompactionDeleteGracePeriod = 60 * time.Second
		blobGCGracePeriod               = 30 * time.Second
		resourceSampleInterval          = 2 * time.Minute
		nodeDaemonKillInterval          = 155 * time.Second
	)

	nextWalBufferKill := runStart.Add(45 * time.Second) // offset from controller kills
	nextControllerKill := runStart.Add(120 * time.Second)
	nextResourceSample := runStart.Add(resourceSampleInterval)
	nodeDaemonKillInitialDelay := 95 * time.Second
	if maxDelay := duration / 3; maxDelay < nodeDaemonKillInitialDelay {
		nodeDaemonKillInitialDelay = maxDelay
	}
	nextNodeDaemonKill := runStart.Add(nodeDaemonKillInitialDelay)
	workerTargets := []struct {
		node string
		pod  string
	}{
		{node: node1, pod: pod1Name},
		{node: node2, pod: pod2Name},
	}
	nodeDaemonTargetIndex := 0
	nodeDaemonKills := 0
	objectStoreOutageInitialDelay := 165 * time.Second
	if maxDelay := duration / 4; maxDelay < objectStoreOutageInitialDelay {
		objectStoreOutageInitialDelay = maxDelay
	}
	nextObjectStoreOutage := runStart.Add(objectStoreOutageInitialDelay)
	packCompactionInitialDelay := 75 * time.Second
	if maxDelay := duration / 5; maxDelay < packCompactionInitialDelay {
		packCompactionInitialDelay = maxDelay
	}
	nextPackCompaction := runStart.Add(packCompactionInitialDelay)
	outageTriggerTime := runStart.Add(duration / 3)
	snapshotTriggerTime := runStart.Add(duration / 2)
	outageDone := false
	snapshotDone := false
	compactionsRun := 0
	var mergedPasses []compactPassRecord
	var midRunManifest map[string]string
	var snapshotOnlyHash string
	gcDeletedPacks := make(map[string]struct{})
	gcPassesRun := 0
	runBlobGC := func(phase string) {
		gcStart := time.Now()
		gcOut, gcErr := h.RunInPod(
			"objectfs-admin-pod", "default",
			"objectfsctl", "--server", "objectfs-controller:50051",
			"volumes", "gc", volumeID,
			"--apply",
			"--grace-period", blobGCGracePeriod.String(),
		)
		if gcErr != nil {
			if testCtx.Err() != nil {
				return
			}
			failWithDiagnostics("Failed to run blob GC (%s): %v (out: %s)", phase, gcErr, strings.TrimSpace(gcOut))
		}
		gcSummary, deletedPacks := parseGarbageCollectOutput(gcOut)
		wantPrefix := "packs/" + volumeID + "/"
		for _, packKey := range deletedPacks {
			if !strings.HasPrefix(packKey, wantPrefix) {
				failWithDiagnostics("Blob GC (%s) deleted pack %q without expected prefix %q", phase, packKey, wantPrefix)
			}
			gcDeletedPacks[packKey] = struct{}{}
		}
		gcPassesRun++
		t.Logf("[%s] DISRUPTION: Blob GC (%s) completed in %v: %s",
			time.Now().Format("15:04:05"), phase, time.Since(gcStart).Round(time.Millisecond), gcSummary)
	}

	disruptionTicker := time.NewTicker(1 * time.Second)
	defer disruptionTicker.Stop()

disruptionLoop:
	for time.Now().Before(runDeadline) {
		select {
		case <-testCtx.Done():
			break disruptionLoop
		case now := <-disruptionTicker.C:
			if testCtx.Err() != nil {
				break disruptionLoop
			}

			if now.After(nextResourceSample) {
				resourceSampler.Sample(testCtx, t, fmt.Sprintf("t+%s", time.Since(runStart).Round(time.Second)))
				nextResourceSample = time.Now().Add(resourceSampleInterval)
			}

			// Disruption 5: Mid-run VolumeSnapshot + blob GC under active load.
			// Write a >4KiB pack-backed file before the snapshot and unlink it right
			// after so later GC passes must retain its blob solely via the snapshot.
			if !snapshotDone && now.After(snapshotTriggerTime) {
				snapshotDone = true
				snapFileCmd := fmt.Sprintf(
					"dd if=/dev/urandom of=/data/%s bs=4k count=16 conv=fsync status=none && sha256sum /data/%s | awk '{print $1}'",
					snapshotOnlyFile, snapshotOnlyFile,
				)
				hashOut, hashErr := runInPodWithDeadline(testCtx, h, pod1Name, "write_snapshot_only_file", stepDeadline, tracker, "/bin/sh", "-c", snapFileCmd)
				if hashErr != nil {
					if testCtx.Err() != nil {
						break disruptionLoop
					}
					failWithDiagnostics("Failed to write pre-snapshot file %s: %v (out: %s)", snapshotOnlyFile, hashErr, strings.TrimSpace(hashOut))
				}
				snapshotOnlyHash = strings.TrimSpace(hashOut)
				if len(snapshotOnlyHash) != 64 {
					failWithDiagnostics("Unexpected SHA256 hash for %s: %q", snapshotOnlyFile, snapshotOnlyHash)
				}

				manifestMu.RLock()
				midRunManifest = maps.Clone(manifest)
				manifestMu.RUnlock()

				t.Logf("[%s] DISRUPTION: Creating mid-run VolumeSnapshot %s (%d checkpointed files recorded before snapshot)",
					now.Format("15:04:05"), midRunSnapshotName, len(midRunManifest))
				midRunObjectFSSnapshot := createAndWaitVolumeSnapshot(t, h, "default", midRunSnapshotName, sharedPVCName, volumeID)
				t.Logf("[%s] Mid-run VolumeSnapshot %s ready (objectfs snapshot=%s)", time.Now().Format("15:04:05"), midRunSnapshotName, midRunObjectFSSnapshot)

				postSnapCmd := fmt.Sprintf(
					"rm -f /data/%s && printf 'after-midrun-snapshot\\n' > /data/%s && sync /data",
					snapshotOnlyFile, postMidRunSentinelFile,
				)
				if out, err := runInPodWithDeadline(testCtx, h, pod1Name, "post_midrun_snapshot_markers", stepDeadline, tracker, "/bin/sh", "-c", postSnapCmd); err != nil {
					if testCtx.Err() != nil {
						break disruptionLoop
					}
					failWithDiagnostics("Failed to update post-mid-run snapshot markers: %v (out: %s)", err, strings.TrimSpace(out))
				}

				runBlobGC("mid-run under load")
				continue
			}

			// Disruption 6: Pack compaction (merges neighbouring small packs
			// and deletes covered inputs on a later pass after the grace period).
			if now.After(nextPackCompaction) {
				compactStart := time.Now()
				compactOutput, compactErr := h.RunInPod(
					"objectfs-admin-pod", "default",
					"objectfsctl", "--server", "objectfs-controller:50051",
					"blobs", "compact",
					"--volume", volumeID,
					"--max-input-pack-bytes", strconv.Itoa(packCompactionMaxInputBytes),
					"--target-pack-bytes", strconv.Itoa(packCompactionTargetBytes),
				)
				if compactErr != nil {
					if testCtx.Err() != nil {
						break disruptionLoop
					}
					failWithDiagnostics("Failed to compact packs: %v (out: %s)", compactErr, strings.TrimSpace(compactOutput))
				}
				compactSummary, outputPack, inputPacks := parseCompactPacksOutput(compactOutput)
				compactionsRun++
				if outputPack != "" {
					wantPrefix := "packs/" + volumeID + "/"
					if !strings.HasPrefix(outputPack, wantPrefix) {
						failWithDiagnostics("Compacted output pack %q does not have expected prefix %q", outputPack, wantPrefix)
					}
					if len(inputPacks) == 0 {
						failWithDiagnostics("Compacted output pack %q reported no input pack keys (out: %s)", outputPack, strings.TrimSpace(compactOutput))
					}
					mergedPasses = append(mergedPasses, compactPassRecord{
						outputPack:  outputPack,
						inputPacks:  inputPacks,
						completedAt: time.Now(),
					})
				}
				t.Logf("[%s] DISRUPTION: Pack compaction completed in %v: %s",
					time.Now().Format("15:04:05"),
					time.Since(compactStart).Round(time.Millisecond),
					compactSummary,
				)
				nextPackCompaction = time.Now().Add(packCompactionInterval)
				continue
			}

			// Disruption 4: Object store outage (fakes3 503) with a stream server
			// restart inside it.
			// Checked before the higher-frequency controller/wal-buffer kills so they
			// cannot starve this rarer disruption.
			// Counts as an outage window for the hang detector because in-flight
			// Fsync and read/punch RPCs pause until the object store and stream
			// server recover.
			if externalBackendURL == "" && now.After(nextObjectStoreOutage) && time.Until(runDeadline) > objectStoreOutageDuration+30*time.Second {
				t.Logf("[%s] DISRUPTION: Starting %v object store outage via fakes3 (starting outage window)", time.Now().Format("15:04:05"), objectStoreOutageDuration)
				tracker.StartOutage()
				outageURL := fmt.Sprintf("http://fakes3.default.svc:9000/_fakes3/outage?duration=%s", objectStoreOutageDuration)
				out, err := runInPodWithDeadline(testCtx, h, pod1Name, "start_fakes3_outage", 30*time.Second, nil, "wget", "-q", "-O", "-", "--post-data=", outageURL)
				if err != nil {
					if testCtx.Err() != nil {
						break disruptionLoop
					}
					failWithDiagnostics("Failed to start fakes3 outage: %v (out: %s)", err, strings.TrimSpace(out))
				}
				outageEnd := time.Now().Add(objectStoreOutageDuration)
				t.Logf("[%s] DISRUPTION: fakes3 outage active (remaining: %s)", time.Now().Format("15:04:05"), strings.TrimSpace(out))

				// Wait ~1/3 into the outage so local-only WAL records accumulate while
				// still leaving time for kubelet teardown and data-dir lock handoff so
				// the replacement wal-buffer-0 starts while fakes3 is still returning 503.
				killDelay := objectStoreOutageDuration / 3
				killTimer := time.NewTimer(killDelay)
				select {
				case <-testCtx.Done():
					killTimer.Stop()
					break disruptionLoop
				case <-killTimer.C:
				}

				saveStreamServer("before-kill-during-object-store-outage")
				sessionsBeforeKill := countControllerReplicationSessions(h)
				streamCount = countDistinctControllerReplicationStreams(h)
				oldWalUID := getPodUID("streamserver-0", "default")
				checkContainers("before streamserver kill during object store outage")
				t.Logf("[%s] DISRUPTION: Force-killing streamserver-0 during object store outage (~%v remaining)",
					time.Now().Format("15:04:05"), time.Until(outageEnd).Round(time.Millisecond))
				h.RunCommand("kubectl", "delete", "pod", "streamserver-0", "-n", "default", "--force", "--grace-period=0")

				// Per #793/#847, streamserver retries startup with back-off while the
				// object store is unavailable and serves nothing until the store
				// recovers, so let the outage end before waiting for readiness.
				if remaining := time.Until(outageEnd); remaining > 0 {
					remainingTimer := time.NewTimer(remaining)
					select {
					case <-testCtx.Done():
						remainingTimer.Stop()
						break disruptionLoop
					case <-remainingTimer.C:
					}
				}
				t.Logf("[%s] DISRUPTION: Object store outage ended; waiting for streamserver-0 and fsync recovery", time.Now().Format("15:04:05"))

				recoveryStart := time.Now()
				if err := waitForNewPodReady(t, h, "streamserver-0", "default", oldWalUID, 2*time.Minute); err != nil {
					failWithDiagnostics("StreamServer failed to recover after kill during object store outage: %v", err)
				}
				if err := h.WaitForStatefulSet("streamserver", "default", 2*time.Minute); err != nil {
					failWithDiagnostics("StreamServer failed to recover after kill during object store outage: %v", err)
				}
				recordKill("streamserver-0", "streamserver")
				checkContainers("after streamserver recovery from object store outage")
				waitForControllerReplicationSessionIncrease(t, h, sessionsBeforeKill, streamCount, 2*time.Minute)

				probeDuration, err := waitForFsyncRecovery(testCtx, t, h, pod1Name, 2*time.Minute)
				if err != nil {
					if testCtx.Err() != nil {
						break disruptionLoop
					}
					failWithDiagnostics("Fsync recovery probe failed after object store outage: %v", err)
				}
				tracker.EndOutage(5 * time.Second)
				t.Logf("[%s] DISRUPTION: Object store outage (with streamserver-0 restart) recovered in %v (fsync probe %v; 5s recovery window bounded)",
					time.Now().Format("15:04:05"), time.Since(recoveryStart).Round(time.Millisecond), probeDuration.Round(time.Millisecond))

				nextObjectStoreOutage = time.Now().Add(objectStoreOutageInterval)
				continue
			}

			// Disruption 3: Outage (scale controller to 0 briefly, staying within
			// DefaultRPCTimeout once pod restart time is included).
			// Checked before controller/wal-buffer kills so they cannot starve it.
			if !outageDone && now.After(outageTriggerTime) {
				outageDone = true
				saveController("before-scale-to-zero")
				oldUID := getPodUID("objectfs-controller-0", "default")
				t.Logf("[%s] DISRUPTION: Scaling objectfs-controller to 0 for %v (starting outage window)", time.Now().Format("15:04:05"), controllerOutageDuration)
				checkContainers("before controller scale-to-zero")
				tracker.StartOutage()
				h.RunCommand("kubectl", "scale", "statefulset", "objectfs-controller", "-n", "default", "--replicas=0")
				scaleOutageTimer := time.NewTimer(controllerOutageDuration)
				select {
				case <-testCtx.Done():
					scaleOutageTimer.Stop()
					break disruptionLoop
				case <-scaleOutageTimer.C:
				}
				t.Logf("[%s] DISRUPTION: Scaling objectfs-controller back to 1", time.Now().Format("15:04:05"))
				recoveryStart := time.Now()
				h.RunCommand("kubectl", "scale", "statefulset", "objectfs-controller", "-n", "default", "--replicas=1")
				if err := waitForNewPodReady(t, h, "objectfs-controller-0", "default", oldUID, 2*time.Minute); err != nil {
					failWithDiagnostics("ObjectFS Controller failed to recover from scale to 0: %v", err)
				}
				if err := h.WaitForStatefulSet("objectfs-controller", "default", 2*time.Minute); err != nil {
					failWithDiagnostics("ObjectFS Controller failed to recover from scale to 0: %v", err)
				}
				recordKill("objectfs-controller-0", "objectfs-controller")
				probeDuration, err := waitForFsyncRecovery(testCtx, t, h, pod1Name, 2*time.Minute)
				if err != nil {
					if testCtx.Err() != nil {
						break disruptionLoop
					}
					failWithDiagnostics("Fsync recovery probe failed after controller scale to 0: %v", err)
				}
				tracker.EndOutage(5 * time.Second)
				t.Logf("[%s] DISRUPTION: Controller scale-to-0 outage recovered in %v (fsync probe %v; 5s recovery window bounded)", time.Now().Format("15:04:05"), time.Since(recoveryStart).Round(time.Millisecond), probeDuration.Round(time.Millisecond))
				saveNodeDaemons("after-controller-scale-to-zero")
				continue
			}

			// Disruption 7: Force-kill objectfs-node-daemon on one worker node (~155s)
			// to exercise FUSE fd handoff via objectfs-fuse-holder and ReattachConn
			// without remounting worker pods.
			if now.After(nextNodeDaemonKill) && time.Until(runDeadline) > 30*time.Second {
				target := workerTargets[nodeDaemonTargetIndex%len(workerTargets)]
				nodeDaemonTargetIndex++
				daemonPods, listErr := listDaemonPodsOnNode(target.node, "default", "objectfs-node-daemon")
				if listErr != nil || len(daemonPods) != 1 {
					failWithDiagnostics("Failed to locate single objectfs-node-daemon pod on %s (found=%d): %v", target.node, len(daemonPods), listErr)
				}
				oldDaemonPod := daemonPods[0]
				mountDeviceBefore, mountErr := runInPodWithDeadline(testCtx, h, target.pod, "node_daemon_mount_device_before", 30*time.Second, nil, "stat", "-c", "%d", "/data")
				if mountErr != nil {
					if testCtx.Err() != nil {
						break disruptionLoop
					}
					failWithDiagnostics("Failed to inspect /data mount device on %s before node daemon kill: %v (out: %s)", target.pod, mountErr, strings.TrimSpace(mountDeviceBefore))
				}
				mountDeviceBefore = strings.TrimSpace(mountDeviceBefore)

				podSuffix := strings.TrimPrefix(oldDaemonPod.name, "objectfs-node-daemon-")
				if path := saveContainerLog(t, h, oldDaemonPod.name, "objectfs-node-daemon", "node-daemon", "before-kill-"+podSuffix, len(savedNodeDaemonLogs)+1); path != "" {
					savedNodeDaemonLogs = append(savedNodeDaemonLogs, path)
				}
				checkContainers("before node daemon kill")
				t.Logf("[%s] DISRUPTION: Force-killing %s on %s (FUSE fd handoff, mount device %s)", time.Now().Format("15:04:05"), oldDaemonPod.name, target.node, mountDeviceBefore)
				recoveryStart := time.Now()
				h.RunCommand("kubectl", "delete", "pod", oldDaemonPod.name, "-n", "default", "--force", "--grace-period=0")
				newDaemonPod, newDaemonUID, replaceErr := waitForDaemonPodReplacedAndReady(t, target.node, "default", "objectfs-node-daemon", oldDaemonPod.name, oldDaemonPod.uid, 2*time.Minute)
				if replaceErr != nil {
					failWithDiagnostics("ObjectFS Node Daemon on %s failed to recover after kill: %v", target.node, replaceErr)
				}
				if err := h.WaitForDaemonSet("objectfs-node-daemon", "default", 2*time.Minute); err != nil {
					failWithDiagnostics("ObjectFS Node DaemonSet failed to recover after kill on %s: %v", target.node, err)
				}
				recordPodReplacement(oldDaemonPod.name, newDaemonPod, "objectfs-node-daemon", newDaemonUID)
				nodeDaemonKills++
				checkContainers("after node daemon kill")

				mountDeviceAfter, mountAfterErr := runInPodWithDeadline(testCtx, h, target.pod, "node_daemon_mount_device_after", 30*time.Second, nil, "stat", "-c", "%d", "/data")
				if mountAfterErr != nil {
					if testCtx.Err() != nil {
						break disruptionLoop
					}
					failWithDiagnostics("Failed to inspect /data mount device on %s after node daemon kill: %v (out: %s)", target.pod, mountAfterErr, strings.TrimSpace(mountDeviceAfter))
				}
				mountDeviceAfter = strings.TrimSpace(mountDeviceAfter)
				if mountDeviceAfter != mountDeviceBefore {
					failWithDiagnostics("Worker pod %s mount device changed across node daemon kill on %s: before=%s after=%s", target.pod, target.node, mountDeviceBefore, mountDeviceAfter)
				}

				probeDuration, probeErr := waitForFsyncRecovery(testCtx, t, h, target.pod, 2*time.Minute)
				if probeErr != nil {
					if testCtx.Err() != nil {
						break disruptionLoop
					}
					failWithDiagnostics("Mount read/write/fsync probe failed on %s after node daemon kill on %s: %v", target.pod, target.node, probeErr)
				}
				t.Logf("[%s] DISRUPTION: %s on %s replaced by %s in %v (mount device %s preserved, read/write/fsync probe %v)",
					time.Now().Format("15:04:05"), oldDaemonPod.name, target.node, newDaemonPod,
					time.Since(recoveryStart).Round(time.Millisecond), mountDeviceAfter, probeDuration.Round(time.Millisecond))
				nextNodeDaemonKill = time.Now().Add(nodeDaemonKillInterval)
				continue
			}

			// Disruption 1: Force-kill objectfs-controller-0 (~90s)
			if now.After(nextControllerKill) {
				saveController("before-kill")
				t.Logf("[%s] DISRUPTION: Force-killing objectfs-controller-0", time.Now().Format("15:04:05"))
				oldUID := getPodUID("objectfs-controller-0", "default")
				checkContainers("before controller kill")
				recoveryStart := time.Now()
				h.RunCommand("kubectl", "delete", "pod", "objectfs-controller-0", "-n", "default", "--force", "--grace-period=0")
				if err := waitForNewPodReady(t, h, "objectfs-controller-0", "default", oldUID, 2*time.Minute); err != nil {
					failWithDiagnostics("ObjectFS Controller failed to recover after kill: %v", err)
				}
				if err := h.WaitForStatefulSet("objectfs-controller", "default", 2*time.Minute); err != nil {
					failWithDiagnostics("ObjectFS Controller failed to recover after kill: %v", err)
				}
				recordKill("objectfs-controller-0", "objectfs-controller")
				probeDuration, err := waitForFsyncRecovery(testCtx, t, h, pod1Name, 2*time.Minute)
				if err != nil {
					if testCtx.Err() != nil {
						break disruptionLoop
					}
					failWithDiagnostics("Fsync recovery probe failed after controller kill: %v", err)
				}
				t.Logf("[%s] DISRUPTION: objectfs-controller-0 recovered in %v (fsync probe %v)", time.Now().Format("15:04:05"), time.Since(recoveryStart).Round(time.Millisecond), probeDuration.Round(time.Millisecond))
				saveNodeDaemons("after-controller-kill")
				nextControllerKill = time.Now().Add(90 * time.Second)
				continue
			}

			// Disruption 2: Force-kill streamserver-0 (~120s, offset)
			if now.After(nextWalBufferKill) {
				saveStreamServer("before-kill")
				t.Logf("[%s] DISRUPTION: Force-killing streamserver-0", time.Now().Format("15:04:05"))
				sessionsBeforeKill := countControllerReplicationSessions(h)
				streamCount = countDistinctControllerReplicationStreams(h)
				oldWalUID := getPodUID("streamserver-0", "default")
				checkContainers("before streamserver kill")
				recoveryStart := time.Now()
				h.RunCommand("kubectl", "delete", "pod", "streamserver-0", "-n", "default", "--force", "--grace-period=0")
				if err := waitForNewPodReady(t, h, "streamserver-0", "default", oldWalUID, 2*time.Minute); err != nil {
					failWithDiagnostics("StreamServer failed to recover after kill: %v", err)
				}
				if err := h.WaitForStatefulSet("streamserver", "default", 2*time.Minute); err != nil {
					failWithDiagnostics("StreamServer failed to recover after kill: %v", err)
				}
				recordKill("streamserver-0", "streamserver")
				waitForControllerReplicationSessionIncrease(t, h, sessionsBeforeKill, streamCount, 2*time.Minute)
				probeDuration, err := waitForFsyncRecovery(testCtx, t, h, pod1Name, 2*time.Minute)
				if err != nil {
					if testCtx.Err() != nil {
						break disruptionLoop
					}
					failWithDiagnostics("Fsync recovery probe failed after streamserver kill: %v", err)
				}
				t.Logf("[%s] DISRUPTION: streamserver-0 recovered in %v (fsync probe %v)", time.Now().Format("15:04:05"), time.Since(recoveryStart).Round(time.Millisecond), probeDuration.Round(time.Millisecond))
				nextWalBufferKill = time.Now().Add(120 * time.Second)
				continue
			}
		}
	}

	fatalErrMu.Lock()
	if fatalErr != nil {
		t.Logf("Torture workload stopped early by fatal error (%v); shutting down workloads...", fatalErr)
	} else {
		t.Logf("Torture workload duration completed; shutting down workloads and verifying invariants...")
	}
	fatalErrMu.Unlock()
	close(churnStop)
	close(writerStop)
	close(readerStop)
	churnWg.Wait()
	writerWg.Wait()
	readerWg.Wait()

	if fatalErr != nil {
		t.Fatalf("%v", fatalErr)
	}

	checkContainers("after workloads stopped")
	t.Logf("Container restart check passed (controller kills=%d, streamserver kills=%d, node-daemon kills=%d)",
		injectedKills[containerKey{pod: "objectfs-controller-0", container: "objectfs-controller"}],
		injectedKills[containerKey{pod: "streamserver-0", container: "streamserver"}],
		nodeDaemonKills)

	if compactionsRun > 0 && len(mergedPasses) == 0 {
		failWithDiagnostics("Expected pack compaction to merge packs for volume %s across %d pass(es), but 0 packs were merged", volumeID, compactionsRun)
	}

	// Wait for all fsx instances to finish their --duration cleanly and check Invariant 2.
	t.Logf("Waiting for fsx processes on all nodes to finish and checking Invariant 2...")
	waitDeadline := time.Now().Add(stepDeadline)
	var fsxFailures []string
	var anyFsxHung bool
	for _, instance := range fsxList {
		exitCode, hasExitCode, hung := waitForFsxExit(h, instance, waitDeadline)
		if hung {
			anyFsxHung = true
			if _, err := h.RunInPod(instance.pod, "default", "/bin/sh", "-c", fmt.Sprintf("kill -KILL $(cat %s 2>/dev/null) 2>/dev/null || true", instance.pidFile())); err != nil {
				t.Logf("Warning: failed to force-kill hung fsx %s on %s: %v", instance.name, instance.pod, err)
			}
		}
		logOutput := readOptionalPodFile(t, h, instance.pod, instance.logFile())
		recordFsxArtifact(instance.logFile(), logOutput)

		exitDescription := "unknown"
		if hasExitCode {
			exitDescription = strconv.Itoa(exitCode)
		} else if hung {
			exitDescription = "hung"
		}
		ranToEnd := hasExitCode && exitCode == 0
		t.Logf("fsx summary: instance=%s pod=%s seed=%d exit=%s ran_to_end=%t last=%q",
			instance.name, instance.pod, instance.seed, exitDescription, ranToEnd, lastLines(logOutput, 1))
		if !ranToEnd {
			operationsDump := readOptionalPodFile(t, h, instance.pod, instance.operationsFile())
			recordFsxArtifact(instance.operationsFile(), operationsDump)
			if errorBlock := fsxErrorBlock(logOutput); errorBlock != "" {
				t.Logf("fsx error block (%s, %s, seed=%d, file=%s, exit=%s):\n%s",
					instance.name, instance.pod, instance.seed, instance.fileName, exitDescription, errorBlock)
			}
			fsxFailures = append(fsxFailures, formatFsxFailureDetail(instance, exitDescription, logOutput, operationsDump))
		}
	}
	fsxArtifactsSaved = true
	if len(savedFsxLogs) > 0 {
		t.Logf("[%s] Saved %d fsx artifact(s) to %s", time.Now().Format("15:04:05"), len(savedFsxLogs), tortureFsxLogDirectory(h.GetGitRoot()))
	}
	if len(fsxFailures) > 0 {
		t.Errorf("Invariant 2 violated (%d/%d fsx instances did not run to the end and exit 0):\n%s",
			len(fsxFailures), len(fsxList), strings.Join(fsxFailures, "\n\n"))
		dumpAllDiagnosticLogs(t, h, pod1Name, pod2Name)
		if anyFsxHung {
			captureGoroutineDumpsOnHang(t, h)
		}
		t.FailNow()
	}
	t.Logf("Invariant 2: PASS (all %d fsx instances ran to the end and exited 0)", len(fsxList))

	// Run explicit sync on both pods to ensure all written dirty buffers and metadata are committed
	t.Logf("Flushing and syncing filesystems on both worker nodes...")
	if out, err := runInPodWithDeadline(testCtx, h, pod1Name, "final_sync_pod1", stepDeadline, nil, "sync", "/data"); err != nil {
		failWithDiagnostics("Invariant 1 violated: final sync on %s failed: %v (out: %s)", pod1Name, err, out)
	}
	if out, err := runInPodWithDeadline(testCtx, h, pod2Name, "final_sync_pod2", stepDeadline, nil, "sync", "/data"); err != nil {
		failWithDiagnostics("Invariant 1 violated: final sync on %s failed: %v (out: %s)", pod2Name, err, out)
	}

	// -------------------------------------------------------------------------
	// Invariant 4: Bounded failure during outages (EIO only during outage window)
	// and shell workload progress
	// -------------------------------------------------------------------------
	t.Logf("Checking Invariant 4 (Bounded failure during outages and shell workload progress)...")
	t.Logf("Shell workload summary: churn=%d writer=%d reader_checkpoints=%d reader_churn=%d eio_during_outage=%d unexpected_errors=%d",
		churnSteps, writerSteps, readerCheckpointSteps, readerChurnSteps, tracker.eioDuringOutage, len(tracker.unexpectedErrors))
	if len(tracker.unexpectedErrors) > 0 {
		failWithDiagnostics("Invariant 4 violated: observed %d unexpected shell workload errors:\n%s",
			len(tracker.unexpectedErrors), strings.Join(tracker.unexpectedErrors, "\n"))
	}
	minSteps := max(1, int(duration/time.Minute))
	if churnSteps < minSteps || writerSteps < minSteps || readerCheckpointSteps < minSteps || readerChurnSteps < minSteps {
		failWithDiagnostics("Invariant 4 violated: shell workload progress below minimum %d for %v (churn=%d, writer=%d, reader_checkpoints=%d, reader_churn=%d)",
			minSteps, duration, churnSteps, writerSteps, readerCheckpointSteps, readerChurnSteps)
	}
	t.Logf("Invariant 4: PASS (all errors strictly EIO within outage windows; all shell workloads met progress minimum)")

	// -------------------------------------------------------------------------
	// Take final snapshot, run end-of-run blob GC, and create verifier pods
	// -------------------------------------------------------------------------
	t.Logf("Creating final snapshot at end of torture run...")
	finalSnapOut, err := h.RunInPod("objectfs-admin-pod", "default", "objectfsctl", "--server", "objectfs-controller:50051", "snapshots", "create", volumeID)
	if err != nil {
		failWithDiagnostics("Failed to create final snapshot: %v (out: %s)", err, finalSnapOut)
	}
	t.Logf("Final snapshot: %s", strings.TrimSpace(finalSnapOut))

	// Run a second blob GC pass once the mid-run snapshot and snapshot-only file
	// have aged past blobGCGracePeriod so GC must retain snapshot-referenced blobs.
	runBlobGC("post-final-snapshot")
	if gcPassesRun < 2 {
		failWithDiagnostics("Expected at least 2 blob GC passes (mid-run and post-final-snapshot), ran %d", gcPassesRun)
	}

	verifierPodName := "torture-fresh-mount-verifier"
	t.Logf("Deploying fresh cross-node verifier pod on %s", node2)
	h.KubectlApplyContent(verifierPodName, torturePVCPodYAML(verifierPodName, node2, sharedPVCName, 3600))
	if err := h.WaitForPodReady(verifierPodName, "default", 2*time.Minute); err != nil {
		failWithDiagnostics("Verifier pod failed to start: %v", err)
	}

	// -------------------------------------------------------------------------
	// Invariant 3: Durability across restarts, fresh cross-node mount, and
	// point-in-time VolumeSnapshot clone verification
	// -------------------------------------------------------------------------
	t.Logf("Checking Invariant 3 (Durability across acknowledged writes on fresh cross-node mount and mid-run VolumeSnapshot clone)...")
	manifestMu.RLock()
	manifestCopy := maps.Clone(manifest)
	manifestMu.RUnlock()

	durabilityChecked := 0
	for relPath, expectedHash := range manifestCopy {
		checkCmd := fmt.Sprintf("dd if=/data/%s of=/tmp/durability.bin bs=4k status=none && sha256sum /tmp/durability.bin | awk '{print $1}'", relPath)
		out, err := runInPodWithDeadline(testCtx, h, verifierPodName, "durability_verify_"+relPath, stepDeadline, nil, "/bin/sh", "-c", checkCmd)
		if err != nil {
			failWithDiagnostics("Invariant 3 violated: failed to read %s on verifier pod: %v", relPath, err)
		}
		gotHash := strings.TrimSpace(out)
		if gotHash != expectedHash {
			failWithDiagnostics("Invariant 3 violated: file %s hash mismatch on fresh mount: expected %s, got %s", relPath, expectedHash, gotHash)
		}
		durabilityChecked++
	}
	if durabilityChecked == 0 {
		failWithDiagnostics("Invariant 3 violated: verified 0 checkpointed files on fresh cross-node mount")
	}

	if !snapshotDone {
		failWithDiagnostics("Invariant 3 violated: mid-run VolumeSnapshot was never created")
	}
	if len(midRunManifest) == 0 {
		failWithDiagnostics("Invariant 3 violated: recorded 0 checkpointed files before mid-run VolumeSnapshot")
	}
	liveMarkerCmd := fmt.Sprintf("test ! -e /data/%s && test -f /data/%s", snapshotOnlyFile, postMidRunSentinelFile)
	if out, err := runInPodWithDeadline(testCtx, h, verifierPodName, "verify_live_snapshot_markers", stepDeadline, nil, "/bin/sh", "-c", liveMarkerCmd); err != nil {
		failWithDiagnostics("Invariant 3 violated: unexpected live snapshot marker state on %s: %v (out: %s)", verifierPodName, err, strings.TrimSpace(out))
	}

	midRunClonePVCYaml := fmt.Sprintf(`
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: %s
  namespace: default
spec:
  accessModes: [ReadWriteOnce]
  storageClassName: objectfs-standard
  dataSource:
    apiGroup: snapshot.storage.k8s.io
    kind: VolumeSnapshot
    name: %s
  resources:
    requests:
      storage: 10Gi
`, midRunClonePVCName, midRunSnapshotName)

	t.Logf("Provisioning cloned PVC %s from mid-run VolumeSnapshot %s and mounting in %s on %s",
		midRunClonePVCName, midRunSnapshotName, midRunVerifierPodName, node2)
	h.KubectlApplyContent(midRunClonePVCName, midRunClonePVCYaml)
	h.KubectlApplyContent(midRunVerifierPodName, torturePVCPodYAML(midRunVerifierPodName, node2, midRunClonePVCName, 3600))
	if err := h.WaitForPodReady(midRunVerifierPodName, "default", 5*time.Minute); err != nil {
		failWithDiagnostics("Snapshot clone verifier pod %s failed to start: %v", midRunVerifierPodName, err)
	}

	expectedCloneFiles := make([]string, 0, len(midRunManifest)+1)
	expectedCloneHashes := make(map[string]string, len(midRunManifest)+1)
	for relPath, expectedHash := range midRunManifest {
		expectedCloneFiles = append(expectedCloneFiles, relPath)
		expectedCloneHashes[relPath] = expectedHash
	}
	expectedCloneFiles = append(expectedCloneFiles, snapshotOnlyFile)
	expectedCloneHashes[snapshotOnlyFile] = snapshotOnlyHash
	slices.Sort(expectedCloneFiles)

	const cloneHashBatchSize = 50
	for start := 0; start < len(expectedCloneFiles); start += cloneHashBatchSize {
		batch := expectedCloneFiles[start:min(start+cloneHashBatchSize, len(expectedCloneFiles))]
		args := make([]string, 0, len(batch)+1)
		args = append(args, "sha256sum")
		for _, relPath := range batch {
			args = append(args, "/data/"+relPath)
		}
		out, err := runInPodWithDeadline(testCtx, h, midRunVerifierPodName, fmt.Sprintf("snapshot_clone_verify_%d", start), stepDeadline, nil, args...)
		if err != nil {
			failWithDiagnostics("Invariant 3 violated: failed to hash snapshot clone files starting at %s: %v (out: %s)", batch[0], err, strings.TrimSpace(out))
		}
		gotHashes := make(map[string]string, len(batch))
		for _, line := range strings.Split(strings.TrimSpace(out), "\n") {
			fields := strings.Fields(line)
			if len(fields) != 2 {
				failWithDiagnostics("Invariant 3 violated: unexpected sha256sum output line on snapshot clone: %q", line)
			}
			gotHashes[strings.TrimPrefix(fields[1], "/data/")] = fields[0]
		}
		for _, relPath := range batch {
			gotHash, ok := gotHashes[relPath]
			if !ok {
				failWithDiagnostics("Invariant 3 violated: snapshot clone missing expected file %s", relPath)
			}
			if gotHash != expectedCloneHashes[relPath] {
				failWithDiagnostics("Invariant 3 violated: snapshot clone file %s hash mismatch: expected %s, got %s", relPath, expectedCloneHashes[relPath], gotHash)
			}
		}
	}
	cloneMarkerCmd := fmt.Sprintf("test ! -e /data/%s", postMidRunSentinelFile)
	if out, err := runInPodWithDeadline(testCtx, h, midRunVerifierPodName, "verify_clone_excludes_post_snapshot", stepDeadline, nil, "/bin/sh", "-c", cloneMarkerCmd); err != nil {
		failWithDiagnostics("Invariant 3 violated: post-snapshot sentinel %s unexpectedly present on snapshot clone: %v (out: %s)", postMidRunSentinelFile, err, strings.TrimSpace(out))
	}
	t.Logf("Invariant 3: PASS (%d live checkpointed files verified on fresh cross-node mount; %d pre-snapshot checkpointed files + deleted snapshot-only blob verified with exact hashes on mid-run VolumeSnapshot clone after %d GC pass(es))",
		durabilityChecked, len(midRunManifest), gcPassesRun)

	// -------------------------------------------------------------------------
	// Invariant 5: No silent divergence (byte-identical tree across nodes and verifier)
	// -------------------------------------------------------------------------
	t.Logf("Checking Invariant 5 (No silent divergence)...")

	treeHashCmd := "/bin/sh -c 'find /data -type f | sort | xargs sha256sum | sha256sum | awk \"{print \\$1}\"'"
	hashPod1, err1 := runInPodWithDeadline(testCtx, h, pod1Name, "tree_hash_pod1", stepDeadline, nil, "/bin/sh", "-c", treeHashCmd)
	hashPod2, err2 := runInPodWithDeadline(testCtx, h, pod2Name, "tree_hash_pod2", stepDeadline, nil, "/bin/sh", "-c", treeHashCmd)
	hashVerifier, err3 := runInPodWithDeadline(testCtx, h, verifierPodName, "tree_hash_verifier", stepDeadline, nil, "/bin/sh", "-c", treeHashCmd)

	if err1 != nil || err2 != nil || err3 != nil {
		failWithDiagnostics("Failed to calculate tree hashes: err1=%v, err2=%v, err3=%v", err1, err2, err3)
	}

	h1 := strings.TrimSpace(hashPod1)
	h2 := strings.TrimSpace(hashPod2)
	hV := strings.TrimSpace(hashVerifier)
	t.Logf("Recursive file tree hashes: Node 1=%s, Node 2=%s, Fresh Mount Verifier=%s", h1, h2, hV)

	if h1 != h2 || h2 != hV {
		failWithDiagnostics("Invariant 5 violated: silent tree divergence detected: Node 1=%s, Node 2=%s, Verifier=%s", h1, h2, hV)
	}
	t.Logf("Invariant 5: PASS (no unexpected container restarts and tree hashes are byte-identical across all nodes and fresh mount verifier)")

	// Verify deferred compaction cleanup directly against fakes3 once the oldest
	// merged pass has matured past the delete grace period (+2s margin for
	// second-precision LastModified timestamps). Run one final compaction pass
	// after controller kills have stopped so cleanup is never left incomplete
	// by a late controller restart.
	const graceMargin = packCompactionDeleteGracePeriod + 2*time.Second
	if len(mergedPasses) > 0 && time.Since(mergedPasses[0].completedAt) >= graceMargin {
		finalCompactStart := time.Now()
		finalOutput, finalErr := h.RunInPod(
			"objectfs-admin-pod", "default",
			"objectfsctl", "--server", "objectfs-controller:50051",
			"blobs", "compact",
			"--volume", volumeID,
			"--max-input-pack-bytes", strconv.Itoa(packCompactionMaxInputBytes),
			"--target-pack-bytes", strconv.Itoa(packCompactionTargetBytes),
		)
		if finalErr != nil {
			failWithDiagnostics("Final pack compaction failed: %v (out: %s)", finalErr, strings.TrimSpace(finalOutput))
		}
		finalSummary, finalOutputPack, finalInputPacks := parseCompactPacksOutput(finalOutput)
		t.Logf("Final pack compaction completed in %v: %s", time.Since(finalCompactStart).Round(time.Millisecond), finalSummary)
		if finalOutputPack != "" {
			mergedPasses = append(mergedPasses, compactPassRecord{
				outputPack:  finalOutputPack,
				inputPacks:  finalInputPacks,
				completedAt: time.Now(),
			})
		}

		var packsInStore map[string]struct{}
		var err error
		if externalBackendURL != "" {
			packsInStore, err = listVolumePacksFromStore(testCtx, externalBackendURL, volumeID)
		} else {
			packsInStore, err = listVolumePacks(testCtx, h, pod1Name, volumeID)
		}
		if err != nil {
			failWithDiagnostics("Failed to list packs under packs/%s/: %v", volumeID, err)
		}

		maturedInputs := make(map[string]struct{})
		allInputs := make(map[string]struct{})
		for _, pass := range mergedPasses {
			for _, inputKey := range pass.inputPacks {
				allInputs[inputKey] = struct{}{}
			}
			if finalCompactStart.Sub(pass.completedAt) >= graceMargin {
				for _, inputKey := range pass.inputPacks {
					maturedInputs[inputKey] = struct{}{}
				}
			}
		}
		for inputKey := range maturedInputs {
			if _, stillPresent := packsInStore[inputKey]; stillPresent {
				failWithDiagnostics("Expected matured compacted input pack %s to be deleted from object store, but it is still present (%d packs remaining)", inputKey, len(packsInStore))
			}
		}
		for deletedKey := range gcDeletedPacks {
			if _, stillPresent := packsInStore[deletedKey]; stillPresent {
				failWithDiagnostics("Expected GC-deleted pack %s to be absent from object store, but it is still present (%d packs remaining)", deletedKey, len(packsInStore))
			}
		}
		for _, pass := range mergedPasses {
			if _, superseded := allInputs[pass.outputPack]; superseded {
				continue
			}
			if _, deletedByGC := gcDeletedPacks[pass.outputPack]; deletedByGC {
				continue
			}
			if _, present := packsInStore[pass.outputPack]; !present {
				failWithDiagnostics("Expected compacted output pack %s to be present in object store, but it is missing (%d packs remaining)", pass.outputPack, len(packsInStore))
			}
		}
		t.Logf("Pack compaction and GC verified against object store: %d matured input packs deleted, %d GC-deleted packs confirmed absent, %d merged pass(es) checked, %d packs remaining under packs/%s/",
			len(maturedInputs), len(gcDeletedPacks), len(mergedPasses), len(packsInStore), volumeID)
	}

	resourceSampler.Sample(testCtx, t, "end")
	resourceSampler.LogSummary(t)

	t.Logf("================================================================================")
	t.Logf("ALL 5 INVARIANTS PASSED! ObjectFS Torture E2E Test SUCCESSFUL")
	t.Logf("================================================================================")
}
