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

package spiffe

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"net/url"
	"strings"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
)

func mustParseURL(t *testing.T, rawURI string) *url.URL {
	t.Helper()
	parsed, err := url.Parse(rawURI)
	if err != nil {
		t.Fatalf("url.Parse(%q) failed: %v", rawURI, err)
	}
	return parsed
}

func TestParseURI(t *testing.T) {
	tests := []struct {
		name    string
		rawURI  string
		want    ID
		wantErr bool
	}{
		{
			name:   "valid workload SPIFFE ID",
			rawURI: "spiffe://cluster.local/ns/kube-objectfs-system/sa/objectfs-node-daemon",
			want: ID{
				TrustDomain:    "cluster.local",
				Namespace:      "kube-objectfs-system",
				ServiceAccount: "objectfs-node-daemon",
			},
		},
		{
			name:   "custom trust domain",
			rawURI: "spiffe://example.org/ns/default/sa/streamserver",
			want: ID{
				TrustDomain:    "example.org",
				Namespace:      "default",
				ServiceAccount: "streamserver",
			},
		},
		{
			name:    "wrong scheme",
			rawURI:  "objectfs://node-daemon/kube-objectfs-system/objectfs-node-daemon",
			wantErr: true,
		},
		{
			name:    "opaque URI rejected",
			rawURI:  "spiffe:cluster.local/ns/default/sa/app",
			wantErr: true,
		},
		{
			name:    "empty trust domain",
			rawURI:  "spiffe:///ns/default/sa/app",
			wantErr: true,
		},
		{
			name:    "uppercase trust domain rejected",
			rawURI:  "spiffe://CLUSTER.LOCAL/ns/default/sa/app",
			wantErr: true,
		},
		{
			name:    "trust domain with port",
			rawURI:  "spiffe://cluster.local:8443/ns/default/sa/app",
			wantErr: true,
		},
		{
			name:    "trust domain exceeding 255 characters",
			rawURI:  "spiffe://" + strings.Repeat("a", 256) + "/ns/default/sa/app",
			wantErr: true,
		},
		{
			name:    "trust domain with percent-encoded dot",
			rawURI:  "spiffe://cluster%2elocal/ns/default/sa/app",
			wantErr: true,
		},
		{
			name:    "percent-encoded slash in path",
			rawURI:  "spiffe://cluster.local/ns/kube-objectfs-system%2Fsa%2Fobjectfs-admin",
			wantErr: true,
		},
		{
			name:    "percent-encoded letter in path",
			rawURI:  "spiffe://cluster.local/ns/kube-objectfs-system/sa/objectfs-%61dmin",
			wantErr: true,
		},
		{
			name:    "trailing slash rejected",
			rawURI:  "spiffe://cluster.local/ns/default/sa/app/",
			wantErr: true,
		},
		{
			name:    "extra path segment rejected",
			rawURI:  "spiffe://cluster.local/ns/default/sa/app/extra",
			wantErr: true,
		},
		{
			name:    "missing serviceaccount segment",
			rawURI:  "spiffe://cluster.local/ns/default/sa",
			wantErr: true,
		},
		{
			name:    "empty namespace segment",
			rawURI:  "spiffe://cluster.local/ns//sa/app",
			wantErr: true,
		},
		{
			name:    "wrong path markers",
			rawURI:  "spiffe://cluster.local/namespace/default/serviceaccount/app",
			wantErr: true,
		},
		{
			name:    "dot segment rejected",
			rawURI:  "spiffe://cluster.local/ns/../sa/app",
			wantErr: true,
		},
		{
			name:    "invalid character in namespace",
			rawURI:  "spiffe://cluster.local/ns/bad space/sa/app",
			wantErr: true,
		},
		{
			name:    "invalid character in serviceaccount",
			rawURI:  "spiffe://cluster.local/ns/default/sa/app@home",
			wantErr: true,
		},
		{
			name:    "query string rejected",
			rawURI:  "spiffe://cluster.local/ns/default/sa/app?foo=bar",
			wantErr: true,
		},
		{
			name:    "fragment rejected",
			rawURI:  "spiffe://cluster.local/ns/default/sa/app#section",
			wantErr: true,
		},
		{
			name:    "empty fragment rejected",
			rawURI:  "spiffe://cluster.local/ns/default/sa/app#",
			wantErr: true,
		},
		{
			name:    "userinfo rejected",
			rawURI:  "spiffe://user@cluster.local/ns/default/sa/app",
			wantErr: true,
		},
		{
			name:    "SPIFFE ID exceeding 2048 bytes",
			rawURI:  "spiffe://cluster.local/ns/default/sa/" + strings.Repeat("a", 2020),
			wantErr: true,
		},
	}

	for _, testCase := range tests {
		t.Run(testCase.name, func(t *testing.T) {
			got, err := ParseURI(testCase.rawURI)
			if (err != nil) != testCase.wantErr {
				t.Fatalf("ParseURI(%q) error = %v, wantErr %v", testCase.rawURI, err, testCase.wantErr)
			}
			if testCase.wantErr {
				return
			}
			if got != testCase.want {
				t.Errorf("ParseURI(%q) = %+v, want %+v", testCase.rawURI, got, testCase.want)
			}
			if got.String() != testCase.rawURI {
				t.Errorf("ID.String() = %q, want %q", got.String(), testCase.rawURI)
			}
		})
	}
}

func TestParseURL_BypassCases(t *testing.T) {
	cases := []struct {
		name string
		uri  *url.URL
	}{
		{
			name: "nil URL",
			uri:  nil,
		},
		{
			name: "percent-encoded slash decoded by url.Parse",
			uri:  mustParseURL(t, "spiffe://cluster.local/ns/kube-objectfs-system%2Fsa%2Fobjectfs-admin"),
		},
		{
			name: "percent-encoded letter decoded by url.Parse",
			uri:  mustParseURL(t, "spiffe://cluster.local/ns/kube-objectfs-system/sa/objectfs-%61dmin"),
		},
		{
			name: "opaque URI",
			uri:  mustParseURL(t, "spiffe:cluster.local/ns/default/sa/app"),
		},
		{
			name: "raw fragment set",
			uri: &url.URL{
				Scheme:      "spiffe",
				Host:        "cluster.local",
				Path:        "/ns/default/sa/app",
				RawFragment: "frag",
			},
		},
		{
			name: "uppercase trust domain",
			uri:  mustParseURL(t, "spiffe://CLUSTER.LOCAL/ns/default/sa/app"),
		},
		{
			name: "exceeds max SPIFFE ID length",
			uri: &url.URL{
				Scheme: "spiffe",
				Host:   "cluster.local",
				Path:   "/ns/default/sa/" + strings.Repeat("a", 2020),
			},
		},
	}

	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			if _, err := ParseURL(testCase.uri); err == nil {
				t.Errorf("ParseURL(%v) succeeded, want error", testCase.uri)
			}
		})
	}
}

func TestFromCertificate(t *testing.T) {
	validURI := mustParseURL(t, "spiffe://cluster.local/ns/default/sa/objectfs-controller")
	secondURI := mustParseURL(t, "spiffe://cluster.local/ns/default/sa/objectfs-admin")
	otherSchemeURI := mustParseURL(t, "https://example.com/workload")

	if _, err := FromCertificate(nil); err == nil {
		t.Error("expected error for nil certificate")
	}

	if _, err := FromCertificate(&x509.Certificate{}); err == nil {
		t.Error("expected error for certificate with no URI SANs")
	}

	if _, err := FromCertificate(&x509.Certificate{URIs: []*url.URL{otherSchemeURI}}); err == nil {
		t.Error("expected error for certificate without spiffe:// URI SAN")
	}

	if _, err := FromCertificate(&x509.Certificate{URIs: []*url.URL{validURI, secondURI}}); err == nil {
		t.Error("expected error for certificate with multiple spiffe:// URI SANs")
	}

	if _, err := FromCertificate(&x509.Certificate{IsCA: true, URIs: []*url.URL{validURI}}); err == nil {
		t.Error("expected error for CA certificate")
	}

	if _, err := FromCertificate(&x509.Certificate{KeyUsage: x509.KeyUsageCertSign, URIs: []*url.URL{validURI}}); err == nil {
		t.Error("expected error for certificate with KeyUsageCertSign")
	}

	if _, err := FromCertificate(&x509.Certificate{KeyUsage: x509.KeyUsageCRLSign, URIs: []*url.URL{validURI}}); err == nil {
		t.Error("expected error for certificate with KeyUsageCRLSign")
	}

	got, err := FromCertificate(&x509.Certificate{URIs: []*url.URL{otherSchemeURI, validURI}})
	if err != nil {
		t.Fatalf("FromCertificate() unexpected error: %v", err)
	}
	want := ID{TrustDomain: "cluster.local", Namespace: "default", ServiceAccount: "objectfs-controller"}
	if got != want {
		t.Errorf("FromCertificate() = %+v, want %+v", got, want)
	}
}

func contextWithPeerCertificate(ctx context.Context, certificate *x509.Certificate) context.Context {
	tlsInfo := credentials.TLSInfo{
		State: tls.ConnectionState{
			VerifiedChains: [][]*x509.Certificate{{certificate}},
		},
	}
	return peer.NewContext(ctx, &peer.Peer{AuthInfo: tlsInfo})
}

type fakeServerStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (f *fakeServerStream) Context() context.Context {
	return f.ctx
}

func TestServerAuthInterceptor(t *testing.T) {
	validURI := mustParseURL(t, "spiffe://cluster.local/ns/default/sa/objectfs-controller")
	validCertificate := &x509.Certificate{URIs: []*url.URL{validURI}}
	badCertificate := &x509.Certificate{}

	type customKey struct{}
	interceptor := NewServerAuthInterceptor(false, func(ctx context.Context, id ID, fullMethod string) (context.Context, error) {
		if id.ServiceAccount != "objectfs-controller" {
			return nil, status.Error(codes.PermissionDenied, "denied")
		}
		return context.WithValue(ctx, customKey{}, fullMethod), nil
	})

	// Missing peer -> Unauthenticated.
	_, err := interceptor.UnaryServerInterceptor()(t.Context(), nil, &grpc.UnaryServerInfo{FullMethod: "/svc/Method"}, func(ctx context.Context, request any) (any, error) {
		return nil, nil
	})
	if status.Code(err) != codes.Unauthenticated {
		t.Errorf("missing peer: got %v, want Unauthenticated", err)
	}

	// Missing SPIFFE URI -> Unauthenticated.
	_, err = interceptor.UnaryServerInterceptor()(contextWithPeerCertificate(t.Context(), badCertificate), nil, &grpc.UnaryServerInfo{FullMethod: "/svc/Method"}, func(ctx context.Context, request any) (any, error) {
		return nil, nil
	})
	if status.Code(err) != codes.Unauthenticated {
		t.Errorf("missing SPIFFE SAN: got %v, want Unauthenticated", err)
	}

	// Nil authorizer fails closed with PermissionDenied.
	nilAuthInterceptor := NewServerAuthInterceptor(false, nil)
	_, err = nilAuthInterceptor.UnaryServerInterceptor()(contextWithPeerCertificate(t.Context(), validCertificate), nil, &grpc.UnaryServerInfo{FullMethod: "/svc/Method"}, func(ctx context.Context, request any) (any, error) {
		return nil, nil
	})
	if status.Code(err) != codes.PermissionDenied {
		t.Errorf("nil authorizer: got %v, want PermissionDenied", err)
	}

	// Valid unary call attaches SPIFFE ID and authorizer context values.
	result, err := interceptor.UnaryServerInterceptor()(contextWithPeerCertificate(t.Context(), validCertificate), nil, &grpc.UnaryServerInfo{FullMethod: "/svc/Method"}, func(ctx context.Context, request any) (any, error) {
		id, ok := IDFromContext(ctx)
		if !ok {
			t.Error("expected SPIFFE ID in handler context")
		}
		if ctx.Value(customKey{}) != "/svc/Method" {
			t.Errorf("expected custom context value from authorizer, got %v", ctx.Value(customKey{}))
		}
		return id, nil
	})
	if err != nil {
		t.Fatalf("valid unary call failed: %v", err)
	}
	if result.(ID).ServiceAccount != "objectfs-controller" {
		t.Errorf("got ServiceAccount %q, want objectfs-controller", result.(ID).ServiceAccount)
	}

	// Valid stream call wraps ServerStream with authorized context.
	stream := &fakeServerStream{ctx: contextWithPeerCertificate(t.Context(), validCertificate)}
	err = interceptor.StreamServerInterceptor()(nil, stream, &grpc.StreamServerInfo{FullMethod: "/svc/Stream"}, func(server any, serverStream grpc.ServerStream) error {
		id, ok := IDFromContext(serverStream.Context())
		if !ok || id.ServiceAccount != "objectfs-controller" {
			t.Errorf("unexpected stream SPIFFE ID: %+v (ok=%v)", id, ok)
		}
		if serverStream.Context().Value(customKey{}) != "/svc/Stream" {
			t.Errorf("expected custom context value in stream, got %v", serverStream.Context().Value(customKey{}))
		}
		return nil
	})
	if err != nil {
		t.Fatalf("valid stream call failed: %v", err)
	}

	// Authorizer rejection propagates PermissionDenied.
	otherURI := mustParseURL(t, "spiffe://cluster.local/ns/default/sa/other")
	otherCertificate := &x509.Certificate{URIs: []*url.URL{otherURI}}
	err = interceptor.StreamServerInterceptor()(nil, &fakeServerStream{ctx: contextWithPeerCertificate(t.Context(), otherCertificate)}, &grpc.StreamServerInfo{FullMethod: "/svc/Stream"}, func(server any, serverStream grpc.ServerStream) error {
		return nil
	})
	if status.Code(err) != codes.PermissionDenied {
		t.Errorf("rejected stream: got %v, want PermissionDenied", err)
	}

	// Insecure mode bypasses authentication and authorization.
	insecureInterceptor := NewServerAuthInterceptor(true, func(ctx context.Context, id ID, fullMethod string) (context.Context, error) {
		return nil, status.Error(codes.PermissionDenied, "should not be called")
	})
	if _, err := insecureInterceptor.UnaryServerInterceptor()(t.Context(), nil, &grpc.UnaryServerInfo{FullMethod: "/svc/Method"}, func(ctx context.Context, request any) (any, error) {
		return "ok", nil
	}); err != nil {
		t.Errorf("insecure unary call failed: %v", err)
	}
}
