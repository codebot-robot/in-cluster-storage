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
	"crypto/tls"
	"crypto/x509"
	"net/url"
	"path/filepath"
	"strings"
	"testing"

	"github.com/gke-labs/in-cluster-storage/pkg/spiffe"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
)

type fakeServerStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (f *fakeServerStream) Context() context.Context {
	return f.ctx
}

func contextWithSPIFFEURI(t *testing.T, rawURI string) context.Context {
	t.Helper()
	parsed, err := url.Parse(rawURI)
	if err != nil {
		t.Fatalf("url.Parse(%q): %v", rawURI, err)
	}
	tlsInfo := credentials.TLSInfo{
		State: tls.ConnectionState{
			VerifiedChains: [][]*x509.Certificate{{{URIs: []*url.URL{parsed}}}},
		},
	}
	return peer.NewContext(t.Context(), &peer.Peer{AuthInfo: tlsInfo})
}

func TestServerAuthInterceptor(t *testing.T) {
	tests := []struct {
		name              string
		expectedNamespace string
		spiffeURI         string
		wantCode          codes.Code
	}{
		{"controller allowed", "test-ns", "spiffe://cluster.local/ns/test-ns/sa/objectfs-controller", codes.OK},
		{"admin allowed", "test-ns", "spiffe://cluster.local/ns/test-ns/sa/objectfs-admin", codes.OK},
		{"node-daemon denied", "test-ns", "spiffe://cluster.local/ns/test-ns/sa/objectfs-node-daemon", codes.PermissionDenied},
		{"wal-buffer self denied", "test-ns", "spiffe://cluster.local/ns/test-ns/sa/wal-buffer", codes.PermissionDenied},
		{"wrong namespace denied", "test-ns", "spiffe://cluster.local/ns/other-ns/sa/objectfs-controller", codes.PermissionDenied},
		{"wrong trust domain denied", "test-ns", "spiffe://evil.local/ns/test-ns/sa/objectfs-controller", codes.PermissionDenied},
		{"empty expected namespace denied", "", "spiffe://cluster.local/ns/test-ns/sa/objectfs-controller", codes.PermissionDenied},
	}

	for _, testCase := range tests {
		t.Run(testCase.name, func(t *testing.T) {
			interceptor := newServerAuthInterceptor(false, spiffe.DefaultTrustDomain, testCase.expectedNamespace)
			peerCtx := contextWithSPIFFEURI(t, testCase.spiffeURI)

			_, unaryErr := interceptor.UnaryServerInterceptor()(peerCtx, nil, &grpc.UnaryServerInfo{FullMethod: "/wal.v1alpha1.StreamServer/Flush"}, func(ctx context.Context, request any) (any, error) {
				return "ok", nil
			})
			if status.Code(unaryErr) != testCase.wantCode {
				t.Errorf("unary code = %v (%v), want %v", status.Code(unaryErr), unaryErr, testCase.wantCode)
			}

			streamErr := interceptor.StreamServerInterceptor()(nil, &fakeServerStream{ctx: peerCtx}, &grpc.StreamServerInfo{FullMethod: "/wal.v1alpha1.StreamServer/Append"}, func(server any, serverStream grpc.ServerStream) error {
				return nil
			})
			if status.Code(streamErr) != testCase.wantCode {
				t.Errorf("stream code = %v (%v), want %v", status.Code(streamErr), streamErr, testCase.wantCode)
			}
		})
	}
}

func TestResolveNamespaceAndTLSValidation(t *testing.T) {
	t.Setenv("POD_NAMESPACE", "")
	if got := resolveNamespace(""); got != "kube-objectfs-system" {
		t.Errorf("resolveNamespace with empty env = %q, want kube-objectfs-system", got)
	}
	t.Setenv("POD_NAMESPACE", "custom-ns")
	if got := resolveNamespace(""); got != "custom-ns" {
		t.Errorf("resolveNamespace with POD_NAMESPACE = %q, want custom-ns", got)
	}
	if got := resolveNamespace("flag-ns"); got != "flag-ns" {
		t.Errorf("resolveNamespace(flag-ns) = %q, want flag-ns", got)
	}

	if err := validateTLSFlags(true, ""); err != nil {
		t.Errorf("validateTLSFlags(true, empty) unexpected error: %v", err)
	}
	if err := validateTLSFlags(false, "cluster.local"); err != nil {
		t.Errorf("validateTLSFlags(false, cluster.local) unexpected error: %v", err)
	}
	for _, bad := range []string{"", "CLUSTER.LOCAL", "cluster.local:8443"} {
		if err := validateTLSFlags(false, bad); err == nil {
			t.Errorf("validateTLSFlags(false, %q) succeeded, want error", bad)
		}
	}

	missingDir := filepath.Join(t.TempDir(), "missing")
	_, _, err := newGRPCServer(t.Context(), false, missingDir, spiffe.DefaultTrustDomain, "kube-objectfs-system")
	if err == nil || !strings.Contains(err.Error(), "--insecure") {
		t.Errorf("newGRPCServer missing cert dir error = %v, want error mentioning --insecure", err)
	}
}
