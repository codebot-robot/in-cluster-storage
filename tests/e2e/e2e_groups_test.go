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
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"sigs.k8s.io/yaml"
)

func findE2ETestFunctions(t *testing.T, dir string) (map[string]*ast.FuncDecl, *token.FileSet) {
	t.Helper()
	fset := token.NewFileSet()
	pkgs, err := parser.ParseDir(fset, dir, func(fi os.FileInfo) bool {
		// Only check Go test files, excluding this test itself. Non-e2e tests in this package must live in that file.
		name := fi.Name()
		return strings.HasSuffix(name, "_test.go") && name != "e2e_groups_test.go"
	}, parser.ParseComments)
	if err != nil {
		t.Fatalf("failed to parse directory %s: %v", dir, err)
	}

	tests := make(map[string]*ast.FuncDecl)
	for _, pkg := range pkgs {
		for _, file := range pkg.Files {
			for _, decl := range file.Decls {
				fn, ok := decl.(*ast.FuncDecl)
				if !ok {
					continue
				}
				if strings.HasPrefix(fn.Name.Name, "Test") && fn.Name.Name != "TestMain" {
					tests[fn.Name.Name] = fn
				}
			}
		}
	}
	return tests, fset
}

func inspectRequireE2EGroup(fn *ast.FuncDecl) (group string, err error) {
	if fn.Body == nil || len(fn.Body.List) == 0 {
		return "", fmt.Errorf("function has an empty body")
	}

	// Verify that the first statement is a call to requireE2EGroup
	var firstCall *ast.CallExpr
	if exprStmt, ok := fn.Body.List[0].(*ast.ExprStmt); ok {
		if call, ok := exprStmt.X.(*ast.CallExpr); ok {
			if ident, ok := call.Fun.(*ast.Ident); ok && ident.Name == "requireE2EGroup" {
				firstCall = call
			}
		}
	}
	if firstCall == nil {
		return "", fmt.Errorf("must call requireE2EGroup as its first statement")
	}

	// Count all calls to requireE2EGroup in the function body
	callCount := 0
	ast.Inspect(fn.Body, func(n ast.Node) bool {
		if call, ok := n.(*ast.CallExpr); ok {
			if ident, ok := call.Fun.(*ast.Ident); ok && ident.Name == "requireE2EGroup" {
				callCount++
			}
		}
		return true
	})
	if callCount != 1 {
		return "", fmt.Errorf("calls requireE2EGroup %d times; must be called exactly once", callCount)
	}

	// Verify argument to requireE2EGroup(t, "<group>")
	if len(firstCall.Args) != 2 {
		return "", fmt.Errorf("requireE2EGroup expected 2 arguments, got %d", len(firstCall.Args))
	}
	lit, ok := firstCall.Args[1].(*ast.BasicLit)
	if !ok || lit.Kind != token.STRING {
		return "", fmt.Errorf("requireE2EGroup group argument must be a string literal")
	}
	val, err := strconv.Unquote(lit.Value)
	if err != nil || val == "" {
		return "", fmt.Errorf("requireE2EGroup group argument must be a non-empty string literal")
	}

	return val, nil
}

func TestE2EGroups_NoDrift(t *testing.T) {
	tests, _ := findE2ETestFunctions(t, ".")
	if len(tests) == 0 {
		t.Fatal("no E2E tests found in tests/e2e")
	}

	repoRoot := filepath.Join("..", "..")
	groups := make(map[string]bool)

	for testName, fn := range tests {
		grp, err := inspectRequireE2EGroup(fn)
		if err != nil {
			t.Errorf("test %s: %v", testName, err)
			continue
		}
		groups[grp] = true
	}

	// Every non-core group must have a dev/ci/presubmits/ap-e2e-<group> or dev/ci/periodics/ap-<group> script
	for grp := range groups {
		if grp == "core" {
			continue
		}
		presubmitScript := filepath.Join(repoRoot, "dev", "ci", "presubmits", "ap-e2e-"+grp)
		periodicScript := filepath.Join(repoRoot, "dev", "ci", "periodics", "ap-"+grp)
		_, errPre := os.Stat(presubmitScript)
		_, errPer := os.Stat(periodicScript)
		if os.IsNotExist(errPre) && os.IsNotExist(errPer) {
			t.Errorf("group %q has no matching script (expected %s or %s)", grp, presubmitScript, periodicScript)
		}
	}
}

func checkScriptNoRunFlag(data []byte) error {
	// Join escaped newlines so multi-line shell commands are evaluated as full invocations
	fullCommands := strings.ReplaceAll(string(data), "\\\n", " ")
	for _, line := range strings.Split(fullCommands, "\n") {
		// Strip comments so innocent comments mentioning -run do not trigger a false positive
		if idx := strings.Index(line, "#"); idx >= 0 {
			line = line[:idx]
		}
		trimmed := strings.TrimSpace(line)
		if strings.Contains(trimmed, "go test") && strings.Contains(trimmed, "-run") {
			return fmt.Errorf("go test invocation must not contain -run list (%s); sharding is controlled by OBJECTFS_E2E_GROUP", trimmed)
		}
	}
	return nil
}

func TestE2EScripts_NoRunLists(t *testing.T) {
	repoRoot := filepath.Join("..", "..")
	scriptDirs := []string{
		filepath.Join(repoRoot, "dev", "ci", "presubmits"),
		filepath.Join(repoRoot, "dev", "ci", "periodics"),
	}

	for _, dir := range scriptDirs {
		entries, err := os.ReadDir(dir)
		if err != nil {
			t.Fatalf("failed to read dir %s: %v", dir, err)
		}
		for _, e := range entries {
			if !strings.HasPrefix(e.Name(), "ap-e2e") && !strings.HasPrefix(e.Name(), "ap-torture") {
				continue
			}
			scriptPath := filepath.Join(dir, e.Name())
			data, err := os.ReadFile(scriptPath)
			if err != nil {
				t.Fatalf("failed to read %s: %v", scriptPath, err)
			}
			if err := checkScriptNoRunFlag(data); err != nil {
				t.Errorf("script %s: %v", scriptPath, err)
			}
			if strings.Contains(string(data), "gotestsum@") {
				t.Errorf("script %s contains gotestsum@ literal; gotestsum must be invoked via tools module", scriptPath)
			}
		}
	}
}

func TestE2EGroups_DriftGuardDetection(t *testing.T) {
	cases := []struct {
		name      string
		code      string
		wantErr   string
		wantGroup string
	}{
		{
			name: "valid core",
			code: `package test
func TestValid(t *testing.T) {
	requireE2EGroup(t, "core")
}`,
			wantGroup: "core",
		},
		{
			name: "valid multinode",
			code: `package test
func TestValidMulti(t *testing.T) {
	requireE2EGroup(t, "multinode")
}`,
			wantGroup: "multinode",
		},
		{
			name: "missing requireE2EGroup",
			code: `package test
func TestMissing(t *testing.T) {
	t.Log("no gating")
}`,
			wantErr: "must call requireE2EGroup as its first statement",
		},
		{
			name: "not first statement",
			code: `package test
func TestNotFirst(t *testing.T) {
	t.Log("hello")
	requireE2EGroup(t, "core")
}`,
			wantErr: "must call requireE2EGroup as its first statement",
		},
		{
			name: "multiple calls",
			code: `package test
func TestMultiple(t *testing.T) {
	requireE2EGroup(t, "core")
	requireE2EGroup(t, "core")
}`,
			wantErr: "calls requireE2EGroup 2 times; must be called exactly once",
		},
		{
			name: "non-literal argument first",
			code: `package test
func TestNonLit(t *testing.T) {
	requireE2EGroup(t, someVar)
}`,
			wantErr: "requireE2EGroup group argument must be a string literal",
		},
		{
			name: "empty string argument",
			code: `package test
func TestEmptyStr(t *testing.T) {
	requireE2EGroup(t, "")
}`,
			wantErr: "requireE2EGroup group argument must be a non-empty string literal",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fset := token.NewFileSet()
			file, err := parser.ParseFile(fset, "test.go", tc.code, 0)
			if err != nil {
				t.Fatalf("failed to parse test code: %v", err)
			}
			fn := file.Decls[0].(*ast.FuncDecl)
			grp, err := inspectRequireE2EGroup(fn)
			if tc.wantErr != "" {
				if err == nil {
					t.Fatalf("expected error containing %q, got nil", tc.wantErr)
				}
				if !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("expected error containing %q, got %v", tc.wantErr, err)
				}
			} else {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				if grp != tc.wantGroup {
					t.Fatalf("expected group %q, got %q", tc.wantGroup, grp)
				}
			}
		})
	}

	// Verify checkScriptNoRunFlag ignores innocent comments with -run and detects actual go test -run invocations
	scriptCases := []struct {
		name    string
		script  string
		wantErr bool
	}{
		{
			name: "innocent comment with -run",
			script: `#!/bin/bash
# Note: we previously used -run '^(TestFoo)$' here
RUN_E2E=1 go test -v -count=1 -timeout 15m -json ./tests/e2e/ | tee out.json
`,
			wantErr: false,
		},
		{
			name: "inline comment with -run",
			script: `#!/bin/bash
RUN_E2E=1 go test -v -count=1 -timeout 15m -json ./tests/e2e/ # formerly had -run
`,
			wantErr: false,
		},
		{
			name: "actual go test with -run flag",
			script: `#!/bin/bash
RUN_E2E=1 go test -v -count=1 -timeout 15m -run '^(TestFoo)$' -json ./tests/e2e/
`,
			wantErr: true,
		},
		{
			name: "actual go test with multiline -run flag",
			script: `#!/bin/bash
RUN_E2E=1 go test -v -count=1 \
  -timeout 15m \
  -run '^(TestFoo)$' \
  -json ./tests/e2e/
`,
			wantErr: true,
		},
	}

	for _, sc := range scriptCases {
		t.Run("script_"+sc.name, func(t *testing.T) {
			err := checkScriptNoRunFlag([]byte(sc.script))
			if sc.wantErr && err == nil {
				t.Fatalf("expected error for script %q, got nil", sc.name)
			}
			if !sc.wantErr && err != nil {
				t.Fatalf("unexpected error for script %q: %v", sc.name, err)
			}
		})
	}
}

func TestNoCommittedPrivateKeys(t *testing.T) {
	repoRoot := filepath.Clean(filepath.Join(".", "..", ".."))

	err := filepath.Walk(repoRoot, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		if info.IsDir() {
			if info.Name() == ".git" || info.Name() == ".build" || info.Name() == "bin" {
				return filepath.SkipDir
			}
			return nil
		}

		if strings.HasSuffix(path, ".key") {
			t.Errorf("found private key file committed to repository: %s", path)
		}

		if strings.HasSuffix(path, ".pem") {
			data, readErr := os.ReadFile(path)
			if readErr == nil && strings.Contains(string(data), "PRIVATE KEY") {
				t.Errorf("found PEM file containing private key committed to repository: %s", path)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("walking repo: %v", err)
	}
}

func TestRBAC_TLSInitSecurity(t *testing.T) {
	manifestPath := filepath.Clean(filepath.Join(".", "..", "..", "k8s", "objectfs.yaml"))
	data, err := os.ReadFile(manifestPath)
	if err != nil {
		t.Fatalf("failed to read %s: %v", manifestPath, err)
	}
	content := string(data)

	// Verify certsigner Job runs under dedicated serviceAccountName: objectfs-certsigner
	if !strings.Contains(content, "serviceAccountName: objectfs-certsigner") {
		t.Errorf("objectfs-certsigner Job must run under dedicated serviceAccountName: objectfs-certsigner")
	}

	// Verify controller does not have secret write privileges
	docs := strings.Split(content, "---")
	foundCertsignerRole := false
	for _, doc := range docs {
		if strings.Contains(doc, "kind: Role") && !strings.Contains(doc, "kind: RoleBinding") && strings.Contains(doc, "name: objectfs-certsigner-role") {
			foundCertsignerRole = true
			for _, secretName := range []string{
				"objectfs-controller-server",
				"objectfs-node-daemon-client",
				"objectfs-admin-client",
				"streamserver-server",
			} {
				if !strings.Contains(doc, secretName) {
					t.Errorf("objectfs-certsigner-role must include %q in resourceNames", secretName)
				}
			}
		}
		if strings.Contains(doc, "kind: Role") || strings.Contains(doc, "kind: ClusterRole") {
			if strings.Contains(doc, "name: objectfs-controller") {
				if strings.Contains(doc, "resources: [\"secrets\"]") || strings.Contains(doc, "\"secrets\"") {
					t.Errorf("controller role must not grant permissions on secrets")
				}
			}
		}
		// Verify node daemon DaemonSet never mounts the server secret
		if strings.Contains(doc, "kind: DaemonSet") && strings.Contains(doc, "name: objectfs-node-daemon") {
			if strings.Contains(doc, "objectfs-controller-server") {
				t.Errorf("objectfs-node-daemon DaemonSet must not mount objectfs-controller-server")
			}
			if !strings.Contains(doc, "objectfs-node-daemon-client") {
				t.Errorf("objectfs-node-daemon DaemonSet must mount objectfs-node-daemon-client")
			}
		}
		// Verify controller StatefulSet never mounts the admin client secret
		if strings.Contains(doc, "kind: StatefulSet") && strings.Contains(doc, "name: objectfs-controller") {
			if strings.Contains(doc, "objectfs-admin-client") {
				t.Errorf("objectfs-controller StatefulSet must not mount objectfs-admin-client")
			}
		}
	}
	if !foundCertsignerRole {
		t.Errorf("k8s/objectfs.yaml missing Role objectfs-certsigner-role")
	}
}

func TestSharedClusterSystemPodRetention(t *testing.T) {
	cases := []struct {
		podName  string
		isSystem bool
	}{
		{"fakes3-6dc78bc8bd-abcde", true},
		{"objectfs-controller-0", true},
		{"streamserver-0", true},
		{"objectfs-node-daemon-w7x2k", true},
		{"objectfs-fuse-holder-z9y1m", true},
		{"objectfs-admin-pod", true},
		{"test-pod-1", false},
		{"failover-writer", false},
		{"outage-client", false},
	}
	for _, tc := range cases {
		if got := isSharedClusterSystemPod(tc.podName); got != tc.isSystem {
			t.Errorf("isSharedClusterSystemPod(%q) = %v; want %v", tc.podName, got, tc.isSystem)
		}
	}
}

func TestExtractGoroutineTrace(t *testing.T) {
	cases := []struct {
		name     string
		input    string
		wantSub  string
		wantNone bool
	}{
		{
			name: "sigquit header with goroutine trace",
			input: `2026-11-20T02:08:09.332 uploaded sealed pack
2026-11-20T02:08:39.000 timeout waiting
SIGQUIT: quit
PC=0x40d96e m=0 sigcode=0

goroutine 1 [select]:
main.main()
	/app/cmd/objectfs-controller/main.go:429
`,
			wantSub: "SIGQUIT: quit\nPC=0x40d96e m=0 sigcode=0\n\ngoroutine 1 [select]:\nmain.main()",
		},
		{
			name: "multiple sigquit dumps returns latest",
			input: `SIGQUIT: quit
earlier crash trace
SIGQUIT: quit
latest crash trace
goroutine 42 [sleep]:
`,
			wantSub: "SIGQUIT: quit\nlatest crash trace\ngoroutine 42 [sleep]:",
		},
		{
			name: "normal logs without crash dump",
			input: `2026-11-20T02:08:09 uploaded sealed pack
2026-11-20T02:08:10 sync completed
`,
			wantNone: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := extractGoroutineTrace(tc.input)
			if tc.wantNone {
				if got != "" {
					t.Fatalf("expected empty trace, got: %q", got)
				}
				return
			}
			if !strings.Contains(got, tc.wantSub) {
				t.Fatalf("expected extracted trace to contain %q, got: %q", tc.wantSub, got)
			}
		})
	}
}

type testProcess struct {
	processID int
	done      chan struct{}
	waitErr   error
}

func startTestSleep(t *testing.T, sleepPath string) *testProcess {
	t.Helper()
	command := exec.Command(sleepPath, "30")
	command.Dir = t.TempDir()
	if err := command.Start(); err != nil {
		t.Fatalf("start %s: %v", sleepPath, err)
	}
	process := &testProcess{processID: command.Process.Pid, done: make(chan struct{})}
	go func() {
		process.waitErr = command.Wait()
		close(process.done)
	}()
	t.Cleanup(func() {
		select {
		case <-process.done:
			return
		default:
		}
		if killErr := command.Process.Kill(); killErr != nil && !errors.Is(killErr, os.ErrProcessDone) {
			t.Logf("cleanup kill %s: %v", sleepPath, killErr)
		}
		<-process.done
	})
	return process
}

func writeFakeProcEntry(t *testing.T, procDirectory, name, cmdline, cgroup string) {
	t.Helper()
	entryDirectory := filepath.Join(procDirectory, name)
	if err := os.MkdirAll(entryDirectory, 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", entryDirectory, err)
	}
	for fileName, content := range map[string]string{"cmdline": cmdline, "cgroup": cgroup} {
		if err := os.WriteFile(filepath.Join(entryDirectory, fileName), []byte(content), 0o644); err != nil {
			t.Fatalf("write %s for %s: %v", fileName, name, err)
		}
	}
}

func TestSigquitDaemonScript(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("sigquitDaemonScript targets Linux /proc")
	}
	sleepPath, err := exec.LookPath("sleep")
	if err != nil {
		t.Fatalf("locate sleep binary: %v", err)
	}

	const (
		targetBinary = "/usr/local/bin/objectfs-node-daemon"
		targetCgroup = "0::/kubelet.slice/pod-a/cri-containerd-target.scope\n"
		otherCgroup  = "0::/kubelet.slice/pod-b/cri-containerd-other.scope\n"
	)

	t.Run("signals target daemon in same cgroup and skips prefix collision, other cgroup, and PID 1", func(t *testing.T) {
		targetProcess := startTestSleep(t, sleepPath)
		prefixCollisionProcess := startTestSleep(t, sleepPath)
		otherContainerProcess := startTestSleep(t, sleepPath)

		procDirectory := t.TempDir()
		writeFakeProcEntry(t, procDirectory, "self", "/bin/sh\x00", targetCgroup)
		writeFakeProcEntry(t, procDirectory, "1", "/sbin/init\x00", "0::/init.scope\n")
		writeFakeProcEntry(t, procDirectory, strconv.Itoa(prefixCollisionProcess.processID), targetBinary+"-extra\x00--v=2\x00", targetCgroup)
		writeFakeProcEntry(t, procDirectory, strconv.Itoa(otherContainerProcess.processID), targetBinary+"\x00--v=2\x00", otherCgroup)
		writeFakeProcEntry(t, procDirectory, strconv.Itoa(targetProcess.processID), targetBinary+"\x00--v=2\x00", targetCgroup)

		if output, runErr := exec.Command("/bin/sh", "-c", sigquitDaemonScript, "_", targetBinary, procDirectory).CombinedOutput(); runErr != nil {
			t.Fatalf("sigquitDaemonScript failed: %v (output: %s)", runErr, strings.TrimSpace(string(output)))
		}
		select {
		case <-targetProcess.done:
		case <-time.After(5 * time.Second):
			t.Fatalf("timed out waiting for process %d to exit on SIGQUIT", targetProcess.processID)
		}
		var exitError *exec.ExitError
		if !errors.As(targetProcess.waitErr, &exitError) {
			t.Fatalf("expected SIGQUIT exit, got err=%v", targetProcess.waitErr)
		}
		if waitStatus, ok := exitError.Sys().(syscall.WaitStatus); !ok || waitStatus.Signal() != syscall.SIGQUIT {
			t.Fatalf("expected SIGQUIT termination, got status=%v", waitStatus)
		}
		for name, survivor := range map[string]*testProcess{
			"prefix-colliding binary": prefixCollisionProcess,
			"other container cgroup":  otherContainerProcess,
		} {
			if aliveErr := syscall.Kill(survivor.processID, 0); aliveErr != nil {
				t.Fatalf("%s process should still be alive: %v", name, aliveErr)
			}
		}
	})

	t.Run("errors without signaling when target binary is absent", func(t *testing.T) {
		procDirectory := t.TempDir()
		writeFakeProcEntry(t, procDirectory, "self", "/bin/sh\x00", targetCgroup)
		writeFakeProcEntry(t, procDirectory, "1", "/sbin/init\x00", "0::/init.scope\n")

		output, runErr := exec.Command("/bin/sh", "-c", sigquitDaemonScript, "_", targetBinary, procDirectory).CombinedOutput()
		if runErr == nil || !strings.Contains(string(output), "no matching process found") {
			t.Fatalf("expected missing process error, got err=%v output=%q", runErr, string(output))
		}
	})
}

func TestOutageTracker_RecordResult(t *testing.T) {
	base := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	cases := []struct {
		name           string
		setup          func(*outageTracker)
		now            time.Time
		out            string
		err            error
		wantEIO        int
		wantUnexpected int
	}{
		{
			name:    "musl I/O error counted",
			setup:   func(tracker *outageTracker) { tracker.startOutageAt(base) },
			out:     "dd: /data/ckpt/f_1.bin: I/O error\ncommand terminated with exit code 1",
			err:     fmt.Errorf("exit status 1"),
			wantEIO: 1,
		},
		{
			name:           "non-EIO error inside outage recorded",
			setup:          func(tracker *outageTracker) { tracker.startOutageAt(base) },
			out:            "sha256sum: can't open '/data/churn/dir_1/file1.bin': No such file or directory",
			err:            fmt.Errorf("exit status 1"),
			wantUnexpected: 1,
		},
		{
			name:           "non-EIO error outside outage recorded",
			out:            "sha256sum: can't open '/data/churn/dir_1/file1.bin': No such file or directory",
			err:            fmt.Errorf("exit status 1"),
			wantUnexpected: 1,
		},
		{
			name: "EIO after recovery bound recorded",
			setup: func(tracker *outageTracker) {
				tracker.startOutageAt(base)
				tracker.endOutageAt(base.Add(10*time.Second), 5*time.Second)
			},
			now:            base.Add(16 * time.Second),
			out:            "dd: /data/ckpt/f_1.bin: I/O error",
			err:            fmt.Errorf("exit status 1"),
			wantUnexpected: 1,
		},
		{
			name:    "nil error ignored",
			out:     "I/O error",
			err:     nil,
			wantEIO: 0,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var tracker outageTracker
			if tc.setup != nil {
				tc.setup(&tracker)
			}
			now := tc.now
			if now.IsZero() {
				now = base
			}
			detail := tracker.recordResultAt(now, "step", tc.out, tc.err)
			if tracker.eioDuringOutage != tc.wantEIO || len(tracker.unexpectedErrors) != tc.wantUnexpected {
				t.Fatalf("got (during=%d, unexpected=%d), want (during=%d, unexpected=%d)",
					tracker.eioDuringOutage, len(tracker.unexpectedErrors), tc.wantEIO, tc.wantUnexpected)
			}
			if (detail != "") != (tc.wantUnexpected > 0) {
				t.Fatalf("got detail=%q, wantUnexpected=%d", detail, tc.wantUnexpected)
			}
		})
	}
}

func TestIsStepHung(t *testing.T) {
	base := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)
	window := func(startSeconds, endSeconds int) outageWindow {
		return outageWindow{
			start: base.Add(time.Duration(startSeconds) * time.Second),
			end:   base.Add(time.Duration(endSeconds) * time.Second),
		}
	}

	cases := []struct {
		name         string
		windows      []outageWindow
		openStart    time.Time
		stepStart    time.Time
		now          time.Time
		wantHung     bool
		wantDowntime time.Duration
	}{
		{
			name:      "no overlapping window at stepDeadline",
			stepStart: base,
			now:       base.Add(stepDeadline),
		},
		{
			name:      "no overlapping window past stepDeadline",
			stepStart: base,
			now:       base.Add(stepDeadline + time.Millisecond),
			wantHung:  true,
		},
		{
			name:      "window ended before step started adds nothing",
			windows:   []outageWindow{window(0, 30)},
			stepStart: base.Add(32 * time.Second),
			now:       base.Add(32*time.Second + stepDeadline + time.Millisecond),
			wantHung:  true,
		},
		{
			name:         "two back-to-back windows allow elapsed during recovery",
			windows:      []outageWindow{window(1, 31), window(31, 66)},
			stepStart:    base,
			now:          base.Add(67 * time.Second),
			wantDowntime: 65 * time.Second,
		},
		{
			name:         "two back-to-back windows exact boundary",
			windows:      []outageWindow{window(1, 31), window(31, 66)},
			stepStart:    base,
			now:          base.Add(stepDeadline + 65*time.Second),
			wantDowntime: 65 * time.Second,
		},
		{
			name:         "two back-to-back windows hang past combined budget",
			windows:      []outageWindow{window(1, 31), window(31, 66)},
			stepStart:    base,
			now:          base.Add(stepDeadline + 65*time.Second + time.Millisecond),
			wantHung:     true,
			wantDowntime: 65 * time.Second,
		},
		{
			name:         "window started before step is clipped to step start",
			windows:      []outageWindow{window(0, 30)},
			stepStart:    base.Add(10 * time.Second),
			now:          base.Add(10*time.Second + stepDeadline + 20*time.Second + time.Millisecond),
			wantHung:     true,
			wantDowntime: 20 * time.Second,
		},
		{
			name:         "open window counts up to now alongside completed window",
			windows:      []outageWindow{window(5, 35)},
			openStart:    base.Add(35 * time.Second),
			stepStart:    base,
			now:          base.Add(60 * time.Second),
			wantDowntime: 55 * time.Second,
		},
	}

	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			var tracker outageTracker
			for _, completed := range testCase.windows {
				tracker.startOutageAt(completed.start)
				tracker.endOutageAt(completed.end, 5*time.Second)
			}
			if !testCase.openStart.IsZero() {
				tracker.startOutageAt(testCase.openStart)
			}
			hung, elapsed, downtime := isStepHung(&tracker, testCase.stepStart, testCase.now, stepDeadline)
			wantElapsed := testCase.now.Sub(testCase.stepStart)
			if hung != testCase.wantHung || elapsed != wantElapsed || downtime != testCase.wantDowntime {
				t.Fatalf("isStepHung() = (hung=%v, elapsed=%v, downtime=%v); want (hung=%v, elapsed=%v, downtime=%v)",
					hung, elapsed, downtime, testCase.wantHung, wantElapsed, testCase.wantDowntime)
			}
		})
	}
}

func TestWriteTortureLog(t *testing.T) {
	t.Run("uses ARTIFACTS directory", func(t *testing.T) {
		artifactsDirectory := t.TempDir()
		t.Setenv("ARTIFACTS", artifactsDirectory)

		controllerPath := writeTortureLog(t, "/unused", "objectfs-controller-0", "controller", "before-kill", 1, "controller line")
		streamServerPath := writeTortureLog(t, "/unused", "streamserver-0", "streamserver", "before-kill", 2, "stream server line")
		nodeDaemonPath := writeTortureLog(t, "/unused", "objectfs-node-daemon-abc12", "node-daemon", "end-abc12", 1, "node daemon line")

		expectedDirectory := filepath.Join(artifactsDirectory, "torture-controller-logs")
		cases := []struct {
			path       string
			wantPrefix string
			wantSuffix string
			wantBody   string
		}{
			{controllerPath, "controller-01-", "-before-kill.log", "controller line\n"},
			{streamServerPath, "streamserver-02-", "-before-kill.log", "stream server line\n"},
			{nodeDaemonPath, "node-daemon-01-", "-end-abc12.log", "node daemon line\n"},
		}
		for _, testCase := range cases {
			if filepath.Dir(testCase.path) != expectedDirectory {
				t.Fatalf("log dir = %q; want %q", filepath.Dir(testCase.path), expectedDirectory)
			}
			baseName := filepath.Base(testCase.path)
			if !strings.HasPrefix(baseName, testCase.wantPrefix) || !strings.HasSuffix(baseName, testCase.wantSuffix) {
				t.Fatalf("log filename = %q; want prefix %q and suffix %q", baseName, testCase.wantPrefix, testCase.wantSuffix)
			}
			data, err := os.ReadFile(testCase.path)
			if err != nil {
				t.Fatalf("reading saved log %s: %v", testCase.path, err)
			}
			if string(data) != testCase.wantBody {
				t.Fatalf("log content = %q; want %q", string(data), testCase.wantBody)
			}
		}
	})

	t.Run("falls back to repository .artifacts when ARTIFACTS is unset", func(t *testing.T) {
		repositoryRoot := t.TempDir()
		t.Setenv("ARTIFACTS", "")

		savedPath := writeTortureLog(t, repositoryRoot, "streamserver-0", "streamserver", "end", 1, "final streamserver log")
		expectedDirectory := filepath.Join(repositoryRoot, ".artifacts", "torture-controller-logs")
		if filepath.Dir(savedPath) != expectedDirectory {
			t.Fatalf("log dir = %q; want %q", filepath.Dir(savedPath), expectedDirectory)
		}
	})
}

func TestInjectOTelEnvironment(t *testing.T) {
	objectfsBytes, err := os.ReadFile(filepath.Join("..", "..", "k8s", "objectfs.yaml"))
	if err != nil {
		t.Fatalf("reading k8s/objectfs.yaml: %v", err)
	}
	walBytes, err := os.ReadFile(filepath.Join("..", "..", "k8s", "wal.yaml"))
	if err != nil {
		t.Fatalf("reading k8s/wal.yaml: %v", err)
	}
	for _, variable := range []string{"OTEL_EXPORTER_OTLP_ENDPOINT", "OTEL_METRIC_EXPORT_INTERVAL"} {
		if strings.Contains(string(objectfsBytes), variable) || strings.Contains(string(walBytes), variable) {
			t.Fatalf("default manifests under k8s/ must not set %s", variable)
		}
	}

	objectfsManifest, walManifest := injectOTelEnvironment(string(objectfsBytes), string(walBytes), otelEndpoint)
	for _, variable := range []string{"OTEL_EXPORTER_OTLP_ENDPOINT", "OTEL_METRIC_EXPORT_INTERVAL"} {
		if count := strings.Count(objectfsManifest, variable); count != 2 {
			t.Fatalf("objectfs manifest %s count = %d; want 2 (controller and node-daemon)", variable, count)
		}
		if count := strings.Count(walManifest, variable); count != 1 {
			t.Fatalf("wal manifest %s count = %d; want 1 (streamserver)", variable, count)
		}
	}
}

func TestInjectNodeDaemonGRPCLogging(t *testing.T) {
	objectfsBytes, err := os.ReadFile(filepath.Join("..", "..", "k8s", "objectfs.yaml"))
	if err != nil {
		t.Fatalf("reading k8s/objectfs.yaml: %v", err)
	}
	walBytes, err := os.ReadFile(filepath.Join("..", "..", "k8s", "wal.yaml"))
	if err != nil {
		t.Fatalf("reading k8s/wal.yaml: %v", err)
	}
	if strings.Contains(string(objectfsBytes), "GRPC_GO_LOG_SEVERITY_LEVEL") || strings.Contains(string(walBytes), "GRPC_GO_LOG_SEVERITY_LEVEL") {
		t.Fatal("default manifests under k8s/ must not set GRPC_GO_LOG_SEVERITY_LEVEL")
	}

	// Run in the real cluster setup order: textual OTEL injection first, then YAML round-trip injection last.
	withOTel, _ := injectOTelEnvironment(string(objectfsBytes), string(walBytes), otelEndpoint)
	got, err := injectNodeDaemonGRPCLogging(withOTel)
	if err != nil {
		t.Fatalf("injectNodeDaemonGRPCLogging failed: %v", err)
	}

	var (
		otelEndpointCount int
		grpcLogCount      int
		grpcLogInDaemon   bool
	)
	for _, rawDocument := range splitYAMLDocuments(got) {
		var document map[string]any
		if err := yaml.Unmarshal([]byte(rawDocument), &document); err != nil {
			t.Fatalf("unmarshaling output manifest document: %v", err)
		}
		if len(document) == 0 {
			continue
		}
		containers, err := podTemplateContainers(document)
		if err != nil {
			continue
		}
		kind, _ := document["kind"].(string)
		metadata, _ := document["metadata"].(map[string]any)
		documentName, _ := metadata["name"].(string)

		for _, item := range containers {
			container, ok := item.(map[string]any)
			if !ok {
				continue
			}
			containerName, _ := container["name"].(string)
			envList, _ := container["env"].([]any)
			for _, envItem := range envList {
				envVar, ok := envItem.(map[string]any)
				if !ok {
					continue
				}
				switch envVar["name"] {
				case "OTEL_EXPORTER_OTLP_ENDPOINT":
					otelEndpointCount++
				case "GRPC_GO_LOG_SEVERITY_LEVEL":
					grpcLogCount++
					if kind != "DaemonSet" || documentName != "objectfs-node-daemon" || containerName != "objectfs-node-daemon" {
						t.Fatalf("unexpected GRPC_GO_LOG_SEVERITY_LEVEL in %s/%s container %q", kind, documentName, containerName)
					}
					if envVar["value"] != "info" {
						t.Fatalf("GRPC_GO_LOG_SEVERITY_LEVEL value = %v; want %q", envVar["value"], "info")
					}
					grpcLogInDaemon = true
				}
			}
		}
	}

	if otelEndpointCount != 2 {
		t.Fatalf("parsed manifest OTEL_EXPORTER_OTLP_ENDPOINT count = %d; want 2", otelEndpointCount)
	}
	if grpcLogCount != 1 || !grpcLogInDaemon {
		t.Fatalf("parsed manifest GRPC_GO_LOG_SEVERITY_LEVEL count = %d (in node daemon = %v); want 1 in objectfs-node-daemon", grpcLogCount, grpcLogInDaemon)
	}

	if _, err := injectNodeDaemonGRPCLogging("apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: other\n"); err == nil {
		t.Fatal("injectNodeDaemonGRPCLogging succeeded on manifest without objectfs-node-daemon DaemonSet; want error")
	}

	missingContainerManifest := `apiVersion: apps/v1
kind: DaemonSet
metadata:
  name: objectfs-node-daemon
spec:
  template:
    spec:
      containers:
        - name: other-container
          image: busybox
`
	if _, err := injectNodeDaemonGRPCLogging(missingContainerManifest); err == nil {
		t.Fatal("injectNodeDaemonGRPCLogging succeeded on DaemonSet without objectfs-node-daemon container; want error")
	}

	if _, err := exec.LookPath("kubectl"); err == nil {
		t.Run("fuse_only_overlay", func(t *testing.T) {
			overlayPath := filepath.Join("..", "..", "k8s-overlays", "fuse-only")
			rendered, err := renderKustomizeOverlay(overlayPath)
			if err != nil {
				t.Fatalf("renderKustomizeOverlay(%s): %v", overlayPath, err)
			}
			adapted := strings.ReplaceAll(rendered, "namespace: kube-objectfs-system", "namespace: default")
			adapted = prependEnvBefore(adapted, "POD_NAMESPACE", [][2]string{
				{"AWS_ACCESS_KEY_ID", "fakes3"},
				{"AWS_SECRET_ACCESS_KEY", "fakes3"},
				{"AWS_REGION", "us-east-1"},
			})
			withOTel, _ := injectOTelEnvironment(adapted, "", otelEndpoint)
			gotOverlay, err := injectNodeDaemonGRPCLogging(withOTel)
			if err != nil {
				t.Fatalf("injectNodeDaemonGRPCLogging on fuse-only overlay failed: %v", err)
			}

			var overlayOTelCount, overlayGRPCCount int
			for _, rawDocument := range splitYAMLDocuments(gotOverlay) {
				var document map[string]any
				if err := yaml.Unmarshal([]byte(rawDocument), &document); err != nil {
					t.Fatalf("unmarshaling fuse-only overlay document: %v", err)
				}
				containers, err := podTemplateContainers(document)
				if err != nil {
					continue
				}
				for _, item := range containers {
					container, ok := item.(map[string]any)
					if !ok {
						continue
					}
					envList, _ := container["env"].([]any)
					for _, envItem := range envList {
						envVar, ok := envItem.(map[string]any)
						if !ok {
							continue
						}
						switch envVar["name"] {
						case "OTEL_EXPORTER_OTLP_ENDPOINT":
							overlayOTelCount++
						case "GRPC_GO_LOG_SEVERITY_LEVEL":
							overlayGRPCCount++
						}
					}
				}
			}
			if overlayOTelCount != 3 {
				t.Fatalf("fuse-only overlay OTEL_EXPORTER_OTLP_ENDPOINT count = %d; want 3 (controller, streamserver, and node-daemon)", overlayOTelCount)
			}
			if overlayGRPCCount != 1 {
				t.Fatalf("fuse-only overlay GRPC_GO_LOG_SEVERITY_LEVEL count = %d; want 1", overlayGRPCCount)
			}
		})
	}
}

func TestOTelDisabledWhenArtifactsUnset(t *testing.T) {
	t.Setenv("ARTIFACTS", "")
	previousRunner := runBoundedCommand
	t.Cleanup(func() {
		runBoundedCommand = previousRunner
	})
	runBoundedCommand = func(_ time.Duration, _, name string, args ...string) (string, error) {
		t.Fatalf("unexpected telemetry command executed with ARTIFACTS unset: %s %v", name, args)
		return "", nil
	}

	if directory := otelArtifactsDirectory(sharedSingleNodeClusterName); directory != "" {
		t.Fatalf("otelArtifactsDirectory = %q; want empty when ARTIFACTS is unset", directory)
	}

	objectfsInput := "            - name: POD_NAMESPACE\n            - name: NODE_ID\n"
	walInput := "            - name: POD_NAMESPACE\n"
	gotObjectFS, gotWAL, enabled := enableClusterOTel(t.Logf, sharedSingleNodeClusterName, objectfsInput, walInput)
	if enabled {
		t.Fatal("enableClusterOTel returned true; want false when ARTIFACTS is unset")
	}
	if gotObjectFS != objectfsInput || gotWAL != walInput {
		t.Fatal("manifests were modified when ARTIFACTS is unset")
	}

	saveOTelArtifacts(t.Logf, sharedSingleNodeClusterName)

	t.Setenv("ARTIFACTS", "/tmp/test-artifacts")
	wantDirectory := filepath.Join("/tmp/test-artifacts", "otel-data", sharedSingleNodeClusterName)
	if gotDirectory := otelArtifactsDirectory(sharedSingleNodeClusterName); gotDirectory != wantDirectory {
		t.Fatalf("otelArtifactsDirectory = %q; want %q", gotDirectory, wantDirectory)
	}
}

func TestCompareContainerStates(t *testing.T) {
	controller := containerKey{pod: "objectfs-controller-0", container: "objectfs-controller"}
	daemon := containerKey{pod: "objectfs-node-daemon-a", container: "objectfs-node-daemon"}
	daemonNew := containerKey{pod: "objectfs-node-daemon-b", container: "objectfs-node-daemon"}
	expected := map[containerKey]containerState{
		controller: {uid: "ctrl-1", restartCount: 0},
		daemon:     {uid: "nd-1", restartCount: 1},
	}

	cases := []struct {
		name     string
		current  map[containerKey]containerState
		wantKeys []containerKey
	}{
		{name: "matching", current: map[containerKey]containerState{controller: {uid: "ctrl-1", restartCount: 0}, daemon: {uid: "nd-1", restartCount: 1}}},
		{name: "restart in same pod", current: map[containerKey]containerState{controller: {uid: "ctrl-1", restartCount: 1}, daemon: {uid: "nd-1", restartCount: 1}}, wantKeys: []containerKey{controller}},
		{name: "unexpected uid change", current: map[containerKey]containerState{controller: {uid: "ctrl-2", restartCount: 0}, daemon: {uid: "nd-1", restartCount: 1}}, wantKeys: []containerKey{controller}},
		{name: "pod replaced", current: map[containerKey]containerState{controller: {uid: "ctrl-1", restartCount: 0}, daemonNew: {uid: "nd-2", restartCount: 0}}, wantKeys: []containerKey{daemon, daemonNew}},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			got := compareContainerStates(expected, testCase.current)
			if len(got) != len(testCase.wantKeys) {
				t.Fatalf("compareContainerStates() = %v; want keys %v", got, testCase.wantKeys)
			}
			for _, key := range testCase.wantKeys {
				if got[key] == "" {
					t.Fatalf("missing mismatch for %+v in %v", key, got)
				}
			}
		})
	}
}

func TestRecordExpectedPodReplacement(t *testing.T) {
	holder := containerKey{pod: "objectfs-fuse-holder-a", container: "objectfs-fuse-holder"}
	daemonOld := containerKey{pod: "objectfs-node-daemon-a", container: "objectfs-node-daemon"}
	daemonNew := containerKey{pod: "objectfs-node-daemon-b", container: "objectfs-node-daemon"}
	expected := map[containerKey]containerState{
		holder:    {uid: "holder-1", restartCount: 0},
		daemonOld: {uid: "nd-1", restartCount: 0},
	}
	if err := recordExpectedPodReplacement(expected, daemonOld.pod, daemonNew.pod, "objectfs-node-daemon", "nd-1"); err == nil {
		t.Fatal("expected error when replacement UID matches previous UID")
	}
	if err := recordExpectedPodReplacement(expected, daemonOld.pod, daemonNew.pod, "objectfs-node-daemon", "nd-2"); err != nil {
		t.Fatalf("recordExpectedPodReplacement failed: %v", err)
	}
	current := map[containerKey]containerState{holder: {uid: "holder-1"}, daemonNew: {uid: "nd-2"}}
	if mismatches := compareContainerStates(expected, current); len(mismatches) != 0 {
		t.Fatalf("unexpected mismatches after recorded daemon replacement: %v", mismatches)
	}
	current[holder] = containerState{uid: "holder-1", restartCount: 1}
	if mismatches := compareContainerStates(expected, current); len(mismatches) != 1 || mismatches[holder] == "" {
		t.Fatalf("expected fuse-holder restart mismatch, got: %v", mismatches)
	}

	pods, err := parseDaemonPodList("objectfs-node-daemon-a\tuid-1\tTrue\nobjectfs-node-daemon-b\tuid-2\t\n")
	if err != nil || len(pods) != 2 || !pods[0].ready || pods[1].ready {
		t.Fatalf("parseDaemonPodList = %+v, %v", pods, err)
	}
	if _, err := parseDaemonPodList("malformed-line\n"); err == nil {
		t.Fatal("expected error for malformed daemon pod line")
	}
}

func TestFsxErrorBlock(t *testing.T) {
	var logBuilder strings.Builder
	logBuilder.WriteString("Seed set to 42\n200 read\t0x0 thru 0x1000\n")
	logBuilder.WriteString("READ BAD DATA: offset = 0x10000, size = 0x10000, fname = /data/fsx_n1_0.bin\n")
	logBuilder.WriteString("OFFSET      GOOD    BAD     RANGE\n")
	for index := 0; index < 16; index++ {
		fmt.Fprintf(&logBuilder, "0x%-8x  0x1234  0x0000  0x%x\n", 0x10000+index, index)
		logBuilder.WriteString("operation# (mod 256) for the bad data unknown, check HOLE and EXTEND ops\n")
	}
	logBuilder.WriteString("LOG DUMP (100 total operations):\n")
	for op := 1; op <= 100; op++ {
		fmt.Fprintf(&logBuilder, "%d(%3d mod 256): WRITE 0x0 thru 0x100\n", op, op%256)
	}
	logBuilder.WriteString("Correct content saved for comparison\n")
	badDataLog := logBuilder.String()

	block := fsxErrorBlock(badDataLog)
	for _, want := range []string{"READ BAD DATA: offset = 0x10000", "OFFSET      GOOD    BAD     RANGE", "0x1000f     0x1234  0x0000  0xf"} {
		if !strings.Contains(block, want) {
			t.Fatalf("fsxErrorBlock() missing %q:\n%s", want, block)
		}
	}
	if strings.Contains(block, "LOG DUMP") {
		t.Fatalf("fsxErrorBlock() unexpectedly included LOG DUMP:\n%s", block)
	}

	instance := fsxInstance{name: "fsx_n1_0", pod: "torture-worker-node1", seed: 42, fileName: "/data/fsx_n1_0.bin"}
	detail := formatFsxFailureDetail(instance, "110", badDataLog, "write 0x0 0x10 0x0\n")
	for _, want := range []string{"--- error block ---", "READ BAD DATA: offset = 0x10000", "--- last log lines ---", "Correct content saved for comparison", "--- fsx_n1_0.bin.fsxops ---"} {
		if !strings.Contains(detail, want) {
			t.Fatalf("formatFsxFailureDetail() missing %q:\n%s", want, detail)
		}
	}

	noDumpLog := "Seed set to 42\nfsx: domapwrite: ftruncate: Input/output error\n"
	if got := fsxErrorBlock(noDumpLog); got != strings.TrimRight(noDumpLog, "\n") {
		t.Fatalf("fsxErrorBlock(noDumpLog) = %q; want %q", got, strings.TrimRight(noDumpLog, "\n"))
	}
	if noDumpDetail := formatFsxFailureDetail(instance, "201", noDumpLog, ""); strings.Contains(noDumpDetail, "--- error block ---") {
		t.Fatalf("formatFsxFailureDetail() duplicated error block when no LOG DUMP present:\n%s", noDumpDetail)
	}

	if got := fsxErrorBlock(""); got != "" {
		t.Fatalf("fsxErrorBlock(\"\") = %q; want empty", got)
	}
}

var directBaseImagePattern = regexp.MustCompile(`(?i)\bimage:\s*['"]?(?:[^\s'",}]*/)?(?:alpine|debian)(?:[:@\s'",}]|$)`)

func checkNoDirectBaseImages(filename string, source []byte) error {
	fileSet := token.NewFileSet()
	file, err := parser.ParseFile(fileSet, filename, source, 0)
	if err != nil {
		return fmt.Errorf("parse %s: %w", filename, err)
	}
	var violations []string
	ast.Inspect(file, func(node ast.Node) bool {
		literal, ok := node.(*ast.BasicLit)
		if !ok || literal.Kind != token.STRING {
			return true
		}
		value, unquoteErr := strconv.Unquote(literal.Value)
		if unquoteErr != nil {
			violations = append(violations, fmt.Sprintf("%s:%d: unquote: %v", filename, fileSet.Position(literal.Pos()).Line, unquoteErr))
			return true
		}
		if match := directBaseImagePattern.FindString(value); match != "" {
			violations = append(violations, fmt.Sprintf("%s:%d: %q", filename, fileSet.Position(literal.Pos()).Line, strings.TrimSpace(match)))
		}
		return true
	})
	if len(violations) > 0 {
		return fmt.Errorf("direct alpine/debian image pull(s) found (use e2eTestClientImage): %s", strings.Join(violations, "; "))
	}
	return nil
}

func checkDockerfileMirroredAndPinned(path string) error {
	content, err := os.ReadFile(path)
	if err != nil {
		return fmt.Errorf("read %s: %w", path, err)
	}
	fromCount := 0
	for _, rawLine := range strings.Split(string(content), "\n") {
		line := strings.TrimSpace(rawLine)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 2 || !strings.EqualFold(fields[0], "FROM") {
			continue
		}
		baseImage := ""
		for _, field := range fields[1:] {
			if strings.HasPrefix(field, "--") {
				continue
			}
			baseImage = field
			break
		}
		fromCount++
		tagIndex := strings.LastIndex(baseImage, ":")
		tag := ""
		if tagIndex >= 0 && tagIndex > strings.LastIndex(baseImage, "/") {
			tag = baseImage[tagIndex+1:]
		}
		if !strings.HasPrefix(baseImage, "mirror.gcr.io/") || tag == "" || tag == "latest" {
			return fmt.Errorf("%s: FROM %q must use mirror.gcr.io/ with an explicit non-latest tag", path, baseImage)
		}
	}
	if fromCount == 0 {
		return fmt.Errorf("%s: no FROM instruction found", path)
	}
	return nil
}

func TestE2EImages_LocalClientImage(t *testing.T) {
	const wantClientImage = "images.local/e2e-test-client:e2e"
	if e2eTestClientImage != wantClientImage {
		t.Errorf("e2eTestClientImage = %q; want %q", e2eTestClientImage, wantClientImage)
	}
	if err := checkDockerfileMirroredAndPinned(filepath.Join("images", "e2e-test-client", "Dockerfile")); err != nil {
		t.Error(err)
	}

	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatalf("read tests/e2e directory: %v", err)
	}
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasSuffix(name, ".go") || name == "e2e_groups_test.go" {
			continue
		}
		source, readErr := os.ReadFile(name)
		if readErr != nil {
			t.Fatalf("read %s: %v", name, readErr)
		}
		if checkErr := checkNoDirectBaseImages(name, source); checkErr != nil {
			t.Error(checkErr)
		}
	}
	cases := []struct {
		name, source string
		wantErr      bool
	}{
		{name: "unpinned alpine", source: "package p\nvar y = `image: alpine`", wantErr: true},
		{name: "alpine tag", source: "package p\nvar y = `image: alpine:3.21`", wantErr: true},
		{name: "docker.io alpine", source: "package p\nvar y = \"image: docker.io/library/alpine:3.21\\n\"", wantErr: true},
		{name: "mirror.gcr.io alpine", source: "package p\nvar y = `image: mirror.gcr.io/library/alpine:3.21`", wantErr: true},
		{name: "debian tag", source: "package p\nvar y = `image: debian:bookworm-slim`", wantErr: true},
		{name: "mirror.gcr.io debian", source: "package p\nvar y = `image: mirror.gcr.io/library/debian:bookworm-slim`", wantErr: true},
		{name: "local client image", source: "package p\nvar y = `image: images.local/e2e-test-client:e2e`", wantErr: false},
		{name: "comment only", source: "package p\n// image: alpine\nvar y = `image: fakes3`", wantErr: false},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			checkErr := checkNoDirectBaseImages("fixture.go", []byte(testCase.source))
			if (checkErr != nil) != testCase.wantErr {
				t.Fatalf("checkNoDirectBaseImages(%s) err = %v; wantErr = %v", testCase.name, checkErr, testCase.wantErr)
			}
		})
	}
}

func TestDeriveBackendRunURL(t *testing.T) {
	cases := []struct {
		rawURL, subPrefix, wantURL, wantScheme string
		wantError                              bool
	}{
		{"gs://my-bucket", "torture-123", "gs://my-bucket/torture-123", "gs", false},
		{"gs://my-bucket/soak/", "dr-plaintext-456", "gs://my-bucket/soak/dr-plaintext-456", "gs", false},
		{"s3://my-bucket/soak?region=us-west-2&endpoint=https://s3.example.com&use_path_style=true", "torture-789", "s3://my-bucket/soak/torture-789?region=us-west-2&endpoint=https://s3.example.com&use_path_style=true", "s3", false},
		{"s3://my-bucket?region=eu-west-1", "dr-encrypted-001", "s3://my-bucket/dr-encrypted-001?region=eu-west-1", "s3", false},
		{"file:///tmp/bucket", "run-1", "", "", true},
		{"gs:///only-prefix", "run-1", "", "", true},
	}
	for _, testCase := range cases {
		gotURL, gotScheme, err := deriveBackendRunURL(testCase.rawURL, testCase.subPrefix)
		if testCase.wantError {
			if err == nil {
				t.Errorf("deriveBackendRunURL(%q, %q) = (%q, %q, nil), want error", testCase.rawURL, testCase.subPrefix, gotURL, gotScheme)
			}
			continue
		}
		if err != nil || gotURL != testCase.wantURL || gotScheme != testCase.wantScheme {
			t.Errorf("deriveBackendRunURL(%q, %q) = (%q, %q, %v), want (%q, %q, nil)", testCase.rawURL, testCase.subPrefix, gotURL, gotScheme, err, testCase.wantURL, testCase.wantScheme)
		}
	}
}

func TestCleanupExternalBackendPrefix(t *testing.T) {
	rootDirectory := t.TempDir()
	const objectCount = 100
	for i := range objectCount {
		objectPath := filepath.Join(rootDirectory, "packs", fmt.Sprintf("bucket-%d", i%5), fmt.Sprintf("object-%03d.pack", i))
		if err := os.MkdirAll(filepath.Dir(objectPath), 0o755); err != nil {
			t.Fatalf("mkdir %s: %v", filepath.Dir(objectPath), err)
		}
		if err := os.WriteFile(objectPath, []byte("payload"), 0o600); err != nil {
			t.Fatalf("write %s: %v", objectPath, err)
		}
	}

	backendURL := "file://" + rootDirectory
	t.Run("cleanup_after_cancel", func(subtest *testing.T) {
		subtest.Cleanup(func() {
			cleanupExternalBackendPrefix(subtest, backendURL)
		})
	})

	var remaining []string
	err := filepath.WalkDir(rootDirectory, func(path string, entry os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if !entry.IsDir() {
			remaining = append(remaining, path)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("walk %s: %v", rootDirectory, err)
	}
	if len(remaining) != 0 {
		t.Fatalf("expected 0 remaining files after cleanup, found %d (first: %s)", len(remaining), remaining[0])
	}
}

func TestRunCommandStdout(t *testing.T) {
	stdout, err := runCommandStdout(context.Background(), "/bin/sh", "-c",
		"printf 'E1224 websocket.go:296] Unknown stream id 1\\n' >&2; printf 'hash1 hash2\\n'")
	if err != nil {
		t.Fatalf("expected success despite stderr warning, got err=%v", err)
	}
	if stdout != "hash1 hash2\n" {
		t.Fatalf("stdout = %q, want %q", stdout, "hash1 hash2\n")
	}

	stdout, err = runCommandStdout(context.Background(), "/bin/sh", "-c",
		"printf 'partial\\n'; printf 'cat: /data/x: Input/output error\\n' >&2; exit 1")
	if err == nil {
		t.Fatal("expected non-zero exit error, got nil")
	}
	if stdout != "partial\n" {
		t.Fatalf("stdout on error = %q, want %q", stdout, "partial\n")
	}
	if !strings.Contains(err.Error(), "Input/output error") {
		t.Fatalf("expected stderr in error, got %v", err)
	}
	var exitErr *exec.ExitError
	if !errors.As(err, &exitErr) {
		t.Fatalf("expected wrapped *exec.ExitError, got %T (%v)", err, err)
	}

	stdout, err = runCommandStdout(context.Background(), "/bin/sh", "-c", "exit 2")
	if err == nil || stdout != "" || strings.HasSuffix(err.Error(), ":") {
		t.Fatalf("unexpected empty-stderr failure: stdout=%q err=%v", stdout, err)
	}
}

func TestParseGarbageCollectOutput(t *testing.T) {
	applyOutput := `Mode:              apply
Packs scanned:     12
Packs skipped:     3 (grace period)
Packs retained:    6
Rewritten packs:   1
Deleted packs:     2
Deleted bytes:     65536
  packs/pvc-1/100-200.pack
  packs/pvc-1/201-300.pack
`
	summary, deletedPacks := parseGarbageCollectOutput(applyOutput)
	wantSummary := "mode=apply scanned=12 skipped=3 retained=6 rewritten=1 packs=2 bytes=65536"
	if summary != wantSummary {
		t.Fatalf("summary = %q, want %q", summary, wantSummary)
	}
	wantDeleted := []string{"packs/pvc-1/100-200.pack", "packs/pvc-1/201-300.pack"}
	if !slices.Equal(deletedPacks, wantDeleted) {
		t.Fatalf("deletedPacks = %v, want %v", deletedPacks, wantDeleted)
	}

	dryRunOutput := `Mode:              dry-run
Packs scanned:     4
Packs skipped:     1 (grace period)
Packs retained:    2
Rewritten packs:   0
Candidate packs:   1
Reclaimable bytes: 4096
  packs/pvc-1/500-600.pack
`
	summary, deletedPacks = parseGarbageCollectOutput(dryRunOutput)
	wantDrySummary := "mode=dry-run scanned=4 skipped=1 retained=2 rewritten=0 packs=1 bytes=4096"
	if summary != wantDrySummary {
		t.Fatalf("dry-run summary = %q, want %q", summary, wantDrySummary)
	}
	if len(deletedPacks) != 0 {
		t.Fatalf("expected 0 deleted packs in dry-run output, got %v", deletedPacks)
	}
}

func TestTransientKubectlExecRetry(t *testing.T) {
	transientErr := errors.New("exit status 1: Error from server: etcdserver: request timed out")
	for _, message := range []string{
		transientErr.Error(),
		"exit status 1: Error from server (ServiceUnavailable): the server is currently unable to handle the request",
		"exit status 1: Unable to connect to the server: net/http: TLS handshake timeout",
		"exit status 1: error: unable to upgrade connection: timeout",
	} {
		if !isTransientKubectlExecError("", errors.New(message)) {
			t.Fatalf("expected transient error for %q", message)
		}
	}
	realErr := errors.New("exit status 1: dd: /data/ckpt/f_1.bin: I/O error\ncommand terminated with exit code 1")
	if isTransientKubectlExecError("", nil) || isTransientKubectlExecError("", realErr) ||
		isTransientKubectlExecError("", errors.New("exit status 1: etcdserver: request timed out\ncommand terminated with exit code 1")) ||
		isTransientKubectlExecError("partial-stdout", transientErr) {
		t.Fatal("real container error or non-empty stdout must not be classified as transient")
	}

	run := func(timeout, backoff time.Duration, logf func(string, ...any), execute func() (string, error)) (string, error) {
		return runWithDeadlineAndTransientRetry(context.Background(), "step", timeout, nil, 3, backoff, logf, func(context.Context) (string, error) { return execute() })
	}
	attempts, logged := 0, 0
	output, err := run(time.Second, time.Millisecond, func(string, ...any) { logged++ }, func() (string, error) {
		if attempts++; attempts < 3 {
			return "", transientErr
		}
		return "ok\n", nil
	})
	if err != nil || output != "ok\n" || attempts != 3 || logged != 2 {
		t.Fatalf("transient retry = (%q, %v, attempts=%d, logged=%d), want (\"ok\\n\", nil, 3, 2)", output, err, attempts, logged)
	}
	attempts = 0
	if _, err := run(time.Second, time.Millisecond, nil, func() (string, error) { attempts++; return "", realErr }); err == nil || attempts != 1 {
		t.Fatalf("real error attempts=%d err=%v, want 1 and non-nil", attempts, err)
	}
	attempts = 0
	if _, err := run(time.Second, time.Millisecond, nil, func() (string, error) { attempts++; return "", transientErr }); err == nil || attempts != 3 {
		t.Fatalf("exhausted attempts=%d err=%v, want 3 and non-nil", attempts, err)
	}
	if _, err := run(20*time.Millisecond, 50*time.Millisecond, nil, func() (string, error) { return "", transientErr }); err == nil || !strings.Contains(err.Error(), "HANG_DETECTED") {
		t.Fatalf("expected HANG_DETECTED, got %v", err)
	}
}
