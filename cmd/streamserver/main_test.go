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
	"path/filepath"
	"strings"
	"testing"

	"github.com/gke-labs/in-cluster-storage/pkg/spiffe"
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
