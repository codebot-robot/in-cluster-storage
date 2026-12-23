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
	"flag"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gke-labs/in-cluster-storage/pkg/spiffe"
	"github.com/gke-labs/in-cluster-storage/pkg/wal/streamserver"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestNewAuthorizer(t *testing.T) {
	authorizer := newAuthorizer(spiffe.DefaultTrustDomain, defaultNamespace)
	testCases := []struct {
		name     string
		identity spiffe.ID
		wantCode codes.Code
	}{
		{
			name:     "controller_allowed",
			identity: spiffe.ID{TrustDomain: spiffe.DefaultTrustDomain, Namespace: defaultNamespace, ServiceAccount: "objectfs-controller"},
			wantCode: codes.OK,
		},
		{
			name:     "admin_allowed",
			identity: spiffe.ID{TrustDomain: spiffe.DefaultTrustDomain, Namespace: defaultNamespace, ServiceAccount: "objectfs-admin"},
			wantCode: codes.OK,
		},
		{
			name:     "node_daemon_denied",
			identity: spiffe.ID{TrustDomain: spiffe.DefaultTrustDomain, Namespace: defaultNamespace, ServiceAccount: "objectfs-node-daemon"},
			wantCode: codes.PermissionDenied,
		},
		{
			name:     "wrong_namespace_denied",
			identity: spiffe.ID{TrustDomain: spiffe.DefaultTrustDomain, Namespace: "other-namespace", ServiceAccount: "objectfs-controller"},
			wantCode: codes.PermissionDenied,
		},
		{
			name:     "wrong_trust_domain_denied",
			identity: spiffe.ID{TrustDomain: "other.local", Namespace: defaultNamespace, ServiceAccount: "objectfs-controller"},
			wantCode: codes.PermissionDenied,
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			_, err := authorizer(t.Context(), testCase.identity, "/wal.v1alpha1.StreamServer/Append")
			if status.Code(err) != testCase.wantCode {
				t.Fatalf("authorizer(%s) code = %v, want %v (err: %v)", testCase.identity.String(), status.Code(err), testCase.wantCode, err)
			}
		})
	}
}

func TestResolveNamespace(t *testing.T) {
	t.Setenv("POD_NAMESPACE", "env-namespace")
	if got := resolveNamespace("flag-namespace"); got != "flag-namespace" {
		t.Fatalf("resolveNamespace(flag) = %q, want %q", got, "flag-namespace")
	}
	if got := resolveNamespace(""); got != "env-namespace" {
		t.Fatalf("resolveNamespace(env) = %q, want %q", got, "env-namespace")
	}
	t.Setenv("POD_NAMESPACE", "")
	if got := resolveNamespace(""); got != defaultNamespace {
		t.Fatalf("resolveNamespace(default) = %q, want %q", got, defaultNamespace)
	}
}

func TestBuildGRPCServerOptionsValidation(t *testing.T) {
	ctx := t.Context()

	_, _, err := buildGRPCServerOptions(ctx, serverAuthConfig{
		serverCertDir: t.TempDir(),
		insecure:      false,
		trustDomain:   "INVALID DOMAIN!",
	})
	if err == nil || !strings.Contains(err.Error(), "--trust-domain") {
		t.Fatalf("expected --trust-domain validation error, got: %v", err)
	}

	missingDirectory := filepath.Join(t.TempDir(), "does-not-exist")
	_, _, err = buildGRPCServerOptions(ctx, serverAuthConfig{
		serverCertDir: missingDirectory,
		insecure:      false,
		trustDomain:   spiffe.DefaultTrustDomain,
	})
	if err == nil || !strings.Contains(err.Error(), "--insecure") {
		t.Fatalf("expected missing cert dir error mentioning --insecure, got: %v", err)
	}
}

func TestOptionsParseAndValidate(t *testing.T) {
	defaultFlags := flag.NewFlagSet("streamserver", flag.ContinueOnError)
	defaults, err := parseOptions(defaultFlags, nil)
	if err != nil {
		t.Fatalf("parseOptions(defaults): %v", err)
	}
	wantDefaults := Options{
		ServerConfig: streamserver.ServerConfig{
			DataDir:            "/data",
			DataDirLockTimeout: 30 * time.Second,
			FlushInterval:      streamserver.DefaultFlushInterval,
			FlushBytes:         streamserver.DefaultFlushBytes,
			BatchMaxDelay:      streamserver.DefaultBatchDelay,
			BatchMaxSize:       streamserver.DefaultBatchSize,
			WriterLockGrace:    streamserver.DefaultWriterLockGrace,
		},
		Port:          50051,
		ServerCertDir: "/etc/objectfs/certs/server",
		TrustDomain:   spiffe.DefaultTrustDomain,
	}
	if defaults != wantDefaults {
		t.Fatalf("defaults = %+v, want %+v", defaults, wantDefaults)
	}
	for _, excludedFlag := range []string{"clock", "no-fsync", "stream-seal-interval", "stream-seal-bytes"} {
		if defaultFlags.Lookup(excludedFlag) != nil {
			t.Fatalf("unexpected CLI flag registered for runtime/test-only field: --%s", excludedFlag)
		}
	}
	if err := defaults.Validate(); err == nil || !strings.Contains(err.Error(), "--backend") {
		t.Fatalf("Validate(missing backend) = %v, want --backend error", err)
	}

	t.Setenv("STORAGE_BACKEND", "memory://")
	t.Setenv("STORAGE_PORT", "60000")
	t.Setenv("STORAGE_FLUSH_INTERVAL", "15s")
	t.Setenv("STORAGE_ACCEPT_UNVERSIONED_SEGMENTS", "true")
	t.Setenv("STORAGE_NAMESPACE", "storage-ns")
	t.Setenv("STORAGE_DATA_DIR", "")
	t.Setenv("STORAGE_NO_FSYNC", "true")
	t.Setenv("STORAGE_STREAM_SEAL_INTERVAL", "1s")
	t.Setenv("STORAGE_STREAM_SEAL_BYTES", "1024")
	t.Setenv("POD_NAMESPACE", "pod-ns")
	parsed, err := parseOptions(flag.NewFlagSet("streamserver", flag.ContinueOnError), []string{"--port=50052", "--v=0"})
	if err != nil {
		t.Fatalf("parseOptions(env+cli): %v", err)
	}
	if parsed.Backend != "memory://" || parsed.Port != 50052 || parsed.ServerConfig.FlushInterval != 15*time.Second ||
		parsed.ServerConfig.DataDir != "/data" || !parsed.ServerConfig.AcceptUnversionedSegments ||
		resolveNamespace(parsed.Namespace) != "storage-ns" {
		t.Fatalf("parsed = %+v, want backend=memory:// port=50052 flush=15s dataDir=/data acceptUnversioned=true ns=storage-ns", parsed)
	}
	if parsed.ServerConfig.Backend != nil || parsed.ServerConfig.Clock != nil || parsed.ServerConfig.NoFsync ||
		parsed.ServerConfig.StreamSealInterval != 0 || parsed.ServerConfig.StreamSealBytes != 0 {
		t.Fatalf("runtime/test-only ServerConfig fields unexpectedly populated: %+v", parsed.ServerConfig)
	}
	if err := parsed.Validate(); err != nil {
		t.Fatalf("Validate(valid) = %v", err)
	}

	parsed.TrustDomain = "INVALID DOMAIN!"
	if err := parsed.Validate(); err == nil || !strings.Contains(err.Error(), "--trust-domain") {
		t.Fatalf("Validate(bad trust domain) = %v, want --trust-domain error", err)
	}
	parsed.Insecure = true
	if err := parsed.Validate(); err != nil {
		t.Fatalf("Validate(insecure skips trust domain) = %v", err)
	}
}
