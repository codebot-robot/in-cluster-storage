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

// Package spiffe parses and verifies Kubernetes workload SPIFFE X.509-SVID
// identities (spiffe://<trust-domain>/ns/<namespace>/sa/<serviceaccount>) for
// cross-pod gRPC mutual TLS authentication.
package spiffe

import (
	"context"
	"crypto/x509"
	"fmt"
	"net/url"
	"strings"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
)

const (
	// DefaultTrustDomain is the standard Kubernetes cluster SPIFFE trust domain.
	DefaultTrustDomain = "cluster.local"
)

// ID represents a Kubernetes workload SPIFFE identity:
// spiffe://<trust-domain>/ns/<namespace>/sa/<serviceaccount>.
type ID struct {
	TrustDomain    string
	Namespace      string
	ServiceAccount string
}

// String returns the canonical SPIFFE URI for id.
func (id ID) String() string {
	return fmt.Sprintf("spiffe://%s/ns/%s/sa/%s", id.TrustDomain, id.Namespace, id.ServiceAccount)
}

// ParseURI parses a raw SPIFFE URI string into a Kubernetes workload ID.
func ParseURI(rawURI string) (ID, error) {
	parsed, err := url.Parse(rawURI)
	if err != nil {
		return ID{}, fmt.Errorf("invalid SPIFFE URI %q: %w", rawURI, err)
	}
	return ParseURL(parsed)
}

// ParseURL validates and extracts a Kubernetes workload SPIFFE ID from a parsed URL.
// It requires the exact form spiffe://<trust-domain>/ns/<namespace>/sa/<serviceaccount>
// with non-empty components and no trailing slash, port, query, fragment, or extra segments.
func ParseURL(uri *url.URL) (ID, error) {
	if uri == nil {
		return ID{}, fmt.Errorf("SPIFFE URI is nil")
	}
	if uri.Scheme != "spiffe" {
		return ID{}, fmt.Errorf("invalid SPIFFE URI %q: scheme must be spiffe", uri.String())
	}
	if uri.User != nil || uri.RawQuery != "" || uri.ForceQuery || uri.Fragment != "" {
		return ID{}, fmt.Errorf("invalid SPIFFE URI %q: userinfo, query, and fragment are not permitted", uri.String())
	}
	trustDomain := uri.Host
	if trustDomain == "" || strings.Contains(trustDomain, ":") {
		return ID{}, fmt.Errorf("invalid SPIFFE URI %q: trust domain must be non-empty without a port", uri.String())
	}
	if strings.HasSuffix(uri.Path, "/") {
		return ID{}, fmt.Errorf("invalid SPIFFE URI %q: trailing slash not permitted", uri.String())
	}
	if !strings.HasPrefix(uri.Path, "/") {
		return ID{}, fmt.Errorf("invalid SPIFFE URI %q: expected format spiffe://<trust-domain>/ns/<namespace>/sa/<serviceaccount>", uri.String())
	}
	parts := strings.Split(strings.TrimPrefix(uri.Path, "/"), "/")
	if len(parts) != 4 || parts[0] != "ns" || parts[1] == "" || parts[2] != "sa" || parts[3] == "" {
		return ID{}, fmt.Errorf("invalid SPIFFE URI %q: expected format spiffe://<trust-domain>/ns/<namespace>/sa/<serviceaccount>", uri.String())
	}
	if parts[1] == "." || parts[1] == ".." || parts[3] == "." || parts[3] == ".." {
		return ID{}, fmt.Errorf("invalid SPIFFE URI %q: dot segments are not permitted", uri.String())
	}
	return ID{
		TrustDomain:    trustDomain,
		Namespace:      parts[1],
		ServiceAccount: parts[3],
	}, nil
}

// FromCertificate extracts and validates the single SPIFFE ID URI SAN from a
// verified leaf X.509-SVID certificate.
func FromCertificate(certificate *x509.Certificate) (ID, error) {
	if certificate == nil {
		return ID{}, fmt.Errorf("client certificate is nil")
	}
	var matchedURI *url.URL
	for _, candidate := range certificate.URIs {
		if candidate != nil && candidate.Scheme == "spiffe" {
			if matchedURI != nil {
				return ID{}, fmt.Errorf("certificate carries multiple spiffe:// URI SANs")
			}
			matchedURI = candidate
		}
	}
	if matchedURI == nil {
		return ID{}, fmt.Errorf("certificate missing spiffe:// URI SAN")
	}
	return ParseURL(matchedURI)
}

// FromPeerContext extracts and validates the peer's SPIFFE ID from the verified
// TLS client certificate attached to a gRPC server context.
func FromPeerContext(ctx context.Context) (ID, error) {
	peerInfo, ok := peer.FromContext(ctx)
	if !ok || peerInfo.AuthInfo == nil {
		return ID{}, status.Error(codes.Unauthenticated, "missing peer authentication")
	}
	tlsInfo, ok := peerInfo.AuthInfo.(credentials.TLSInfo)
	if !ok || len(tlsInfo.State.VerifiedChains) == 0 || len(tlsInfo.State.VerifiedChains[0]) == 0 {
		return ID{}, status.Error(codes.Unauthenticated, "missing verified client certificate")
	}
	id, err := FromCertificate(tlsInfo.State.VerifiedChains[0][0])
	if err != nil {
		return ID{}, status.Errorf(codes.Unauthenticated, "invalid client certificate identity: %v", err)
	}
	return id, nil
}

type idContextKey struct{}

// WithID returns a derived context carrying the authenticated SPIFFE ID.
func WithID(ctx context.Context, id ID) context.Context {
	return context.WithValue(ctx, idContextKey{}, id)
}

// IDFromContext retrieves the authenticated SPIFFE ID stored in ctx by
// ServerAuthInterceptor.
func IDFromContext(ctx context.Context) (ID, bool) {
	value := ctx.Value(idContextKey{})
	if value == nil {
		return ID{}, false
	}
	id, ok := value.(ID)
	return id, ok
}

// Authorizer validates an authenticated SPIFFE peer identity for fullMethod and
// may return a derived context (for example carrying role metadata). Returning
// a non-nil error rejects the RPC with that error.
type Authorizer func(ctx context.Context, id ID, fullMethod string) (context.Context, error)

// ServerAuthInterceptor enforces SPIFFE X.509-SVID peer authentication and
// delegates authorization policy to an Authorizer hook.
type ServerAuthInterceptor struct {
	insecure   bool
	authorizer Authorizer
}

// NewServerAuthInterceptor creates an interceptor enforcing mTLS SPIFFE peer
// authentication and optional authorization via authorizer. When insecure is
// true, peer verification and authorization are bypassed.
func NewServerAuthInterceptor(insecure bool, authorizer Authorizer) *ServerAuthInterceptor {
	return &ServerAuthInterceptor{
		insecure:   insecure,
		authorizer: authorizer,
	}
}

func (s *ServerAuthInterceptor) authenticateAndAuthorize(ctx context.Context, fullMethod string) (context.Context, error) {
	if s.insecure {
		return ctx, nil
	}
	id, err := FromPeerContext(ctx)
	if err != nil {
		return nil, err
	}
	ctx = WithID(ctx, id)
	if s.authorizer != nil {
		authorizedCtx, authErr := s.authorizer(ctx, id, fullMethod)
		if authErr != nil {
			return nil, authErr
		}
		if authorizedCtx != nil {
			ctx = authorizedCtx
		}
	}
	return ctx, nil
}

// UnaryServerInterceptor returns a grpc.UnaryServerInterceptor enforcing SPIFFE
// mTLS authentication and authorization.
func (s *ServerAuthInterceptor) UnaryServerInterceptor() grpc.UnaryServerInterceptor {
	return func(ctx context.Context, request any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		authorizedCtx, err := s.authenticateAndAuthorize(ctx, info.FullMethod)
		if err != nil {
			return nil, err
		}
		return handler(authorizedCtx, request)
	}
}

type wrappedServerStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (w *wrappedServerStream) Context() context.Context {
	return w.ctx
}

// StreamServerInterceptor returns a grpc.StreamServerInterceptor enforcing
// SPIFFE mTLS authentication and authorization.
func (s *ServerAuthInterceptor) StreamServerInterceptor() grpc.StreamServerInterceptor {
	return func(server any, serverStream grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		authorizedCtx, err := s.authenticateAndAuthorize(serverStream.Context(), info.FullMethod)
		if err != nil {
			return err
		}
		return handler(server, &wrappedServerStream{ServerStream: serverStream, ctx: authorizedCtx})
	}
}
