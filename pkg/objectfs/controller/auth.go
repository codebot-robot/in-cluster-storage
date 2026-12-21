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

package controller

import (
	"context"
	"crypto/x509"
	"fmt"

	"github.com/gke-labs/in-cluster-storage/pkg/scoped"
	"github.com/gke-labs/in-cluster-storage/pkg/spiffe"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Role represents the authorization level granted to an authenticated caller.
type Role string

const (
	// RoleNone represents an unprivileged or unrecognized caller (all RPCs denied).
	RoleNone Role = "none"

	// RoleNode represents an authenticated node daemon (filesystem and CSI operations allowed).
	RoleNode Role = "node-daemon"

	// RoleAdmin represents an administrative caller (full access to all RPCs).
	RoleAdmin Role = "admin"
)

// nodeAllowedMethods is the set of gRPC methods permitted for the node-daemon role.
var nodeAllowedMethods = map[string]bool{
	// Filesystem operations (FUSE driver and checkpoint replay)
	"/objectfs.v1alpha1.ObjectFSController/GetAttr":      true,
	"/objectfs.v1alpha1.ObjectFSController/SetAttr":      true,
	"/objectfs.v1alpha1.ObjectFSController/Lookup":       true,
	"/objectfs.v1alpha1.ObjectFSController/ReadDir":      true,
	"/objectfs.v1alpha1.ObjectFSController/Mkdir":        true,
	"/objectfs.v1alpha1.ObjectFSController/CreateFile":   true,
	"/objectfs.v1alpha1.ObjectFSController/ReadFile":     true,
	"/objectfs.v1alpha1.ObjectFSController/WriteFile":    true,
	"/objectfs.v1alpha1.ObjectFSController/TruncateFile": true,
	"/objectfs.v1alpha1.ObjectFSController/PunchHole":    true,
	"/objectfs.v1alpha1.ObjectFSController/Unlink":       true,
	"/objectfs.v1alpha1.ObjectFSController/Rmdir":        true,
	"/objectfs.v1alpha1.ObjectFSController/Rename":       true,
	"/objectfs.v1alpha1.ObjectFSController/Fsync":        true,
	"/objectfs.v1alpha1.ObjectFSController/Symlink":      true,
	"/objectfs.v1alpha1.ObjectFSController/Readlink":     true,
	"/objectfs.v1alpha1.ObjectFSController/Link":         true,
	"/objectfs.v1alpha1.ObjectFSController/Open":         true,
	"/objectfs.v1alpha1.ObjectFSController/Release":      true,
	"/objectfs.v1alpha1.ObjectFSController/GetXAttr":     true,
	"/objectfs.v1alpha1.ObjectFSController/SetXAttr":     true,
	"/objectfs.v1alpha1.ObjectFSController/ListXAttr":    true,
	"/objectfs.v1alpha1.ObjectFSController/RemoveXAttr":  true,

	// Volume metadata, statistics, and sync (materialisation and health monitoring)
	"/objectfs.v1alpha1.ObjectFSController/GetManifest":    true,
	"/objectfs.v1alpha1.ObjectFSController/GetVolumeStats": true,

	// Invalidation and checkpoint event streams
	"/objectfs.v1alpha1.ObjectFSController/WatchVolume":   true,
	"/objectfs.v1alpha1.ObjectFSController/AckCheckpoint": true,

	// Exclusive-local volume lease management (#315)
	"/objectfs.v1alpha1.ObjectFSController/AcquireExclusive": true,
	"/objectfs.v1alpha1.ObjectFSController/RenewExclusive":   true,
	"/objectfs.v1alpha1.ObjectFSController/ReleaseExclusive": true,
	"/objectfs.v1alpha1.ObjectFSController/GetExclusiveHold": true,

	// Blob access and prefetch (disk cache and blob downloads)
	"/objectfs.v1alpha1.ObjectFSController/GetBlob":   true,
	"/objectfs.v1alpha1.ObjectFSController/ListBlobs": true,

	// Volume meta resolution and lease operations
	"/objectfs.v1alpha1.ObjectFSMeta/ResolveVolume": true,
	"/objectfs.v1alpha1.ObjectFSMeta/AcquireLease":  true,
	"/objectfs.v1alpha1.ObjectFSMeta/RenewLease":    true,
	"/objectfs.v1alpha1.ObjectFSMeta/ReleaseLease":  true,
	"/objectfs.v1alpha1.ObjectFSMeta/GetLease":      true,
}

// AuthConfig controls controller authentication and role-based authorization.
type AuthConfig struct {
	TrustDomain string
	Namespace   string
	Insecure    bool
}

// DefaultAuthConfig returns default authorization configuration.
func DefaultAuthConfig() *AuthConfig {
	return &AuthConfig{
		TrustDomain: spiffe.DefaultTrustDomain,
		Namespace:   "kube-objectfs-system",
		Insecure:    false,
	}
}

// Authorize determines whether a role is permitted to call fullMethod.
func (c *AuthConfig) Authorize(role Role, fullMethod string) error {
	if c.Insecure {
		return nil
	}

	switch role {
	case RoleAdmin:
		return nil
	case RoleNode:
		if nodeAllowedMethods[fullMethod] {
			return nil
		}
		return status.Errorf(codes.PermissionDenied, "role %s is not authorized to call %s", role, fullMethod)
	default:
		return status.Errorf(codes.PermissionDenied, "unauthorized caller (%s) cannot call %s", role, fullMethod)
	}
}

// AuthIdentity holds the identity extracted from a verified client X.509-SVID.
type AuthIdentity struct {
	Username       string
	Role           Role
	TrustDomain    string
	Namespace      string
	ServiceAccount string
}

type authIdentityKey struct{}

// AuthIdentityFromContext retrieves the authenticated identity from ctx.
func AuthIdentityFromContext(ctx context.Context) (AuthIdentity, bool) {
	value := ctx.Value(authIdentityKey{})
	if value == nil {
		return AuthIdentity{}, false
	}
	identity, ok := value.(AuthIdentity)
	return identity, ok
}

func identityFromSPIFFE(id spiffe.ID, expectedTrustDomain, expectedNamespace string) AuthIdentity {
	if expectedTrustDomain == "" {
		expectedTrustDomain = spiffe.DefaultTrustDomain
	}

	identity := AuthIdentity{
		Username:       fmt.Sprintf("system:serviceaccount:%s:%s", id.Namespace, id.ServiceAccount),
		Role:           RoleNone,
		TrustDomain:    id.TrustDomain,
		Namespace:      id.Namespace,
		ServiceAccount: id.ServiceAccount,
	}

	if id.TrustDomain != expectedTrustDomain {
		return identity
	}
	if expectedNamespace != "" && id.Namespace != expectedNamespace {
		return identity
	}

	switch id.ServiceAccount {
	case "objectfs-node-daemon":
		identity.Role = RoleNode
	case "objectfs-admin", "objectfs-controller":
		identity.Role = RoleAdmin
	default:
		identity.Role = RoleNone
	}
	return identity
}

// ParseCertificateIdentity extracts caller identity and role from a client certificate's
// SPIFFE URI SAN formatted as spiffe://<trust-domain>/ns/<namespace>/sa/<serviceaccount>.
func ParseCertificateIdentity(certificate *x509.Certificate, expectedTrustDomain, expectedNamespace string) (AuthIdentity, error) {
	id, err := spiffe.FromCertificate(certificate)
	if err != nil {
		return AuthIdentity{}, err
	}
	return identityFromSPIFFE(id, expectedTrustDomain, expectedNamespace), nil
}

// ServerAuthInterceptor enforces SPIFFE client certificate verification and role-based authorization.
type ServerAuthInterceptor struct {
	inner *spiffe.ServerAuthInterceptor
}

// NewServerAuthInterceptor creates an interceptor enforcing mTLS SPIFFE authorization.
func NewServerAuthInterceptor(config *AuthConfig) *ServerAuthInterceptor {
	if config == nil {
		config = DefaultAuthConfig()
	}
	expectedTrustDomain := config.TrustDomain
	if expectedTrustDomain == "" {
		expectedTrustDomain = spiffe.DefaultTrustDomain
	}
	authorizer := func(ctx context.Context, id spiffe.ID, fullMethod string) (context.Context, error) {
		identity := identityFromSPIFFE(id, expectedTrustDomain, config.Namespace)
		if err := config.Authorize(identity.Role, fullMethod); err != nil {
			scoped.Log(ctx).Info("authorization denied",
				"spiffeID", id.String(),
				"user", identity.Username,
				"role", identity.Role,
				"method", fullMethod,
				"error", err,
			)
			return nil, err
		}
		return context.WithValue(ctx, authIdentityKey{}, identity), nil
	}
	return &ServerAuthInterceptor{
		inner: spiffe.NewServerAuthInterceptor(config.Insecure, authorizer),
	}
}

// UnaryServerInterceptor returns a grpc.UnaryServerInterceptor enforcing client certificate auth.
func (s *ServerAuthInterceptor) UnaryServerInterceptor() grpc.UnaryServerInterceptor {
	return s.inner.UnaryServerInterceptor()
}

// StreamServerInterceptor returns a grpc.StreamServerInterceptor enforcing client certificate auth.
func (s *ServerAuthInterceptor) StreamServerInterceptor() grpc.StreamServerInterceptor {
	return s.inner.StreamServerInterceptor()
}
