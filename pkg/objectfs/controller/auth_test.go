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
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"net/url"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"

	pb "github.com/gke-labs/in-cluster-storage/pkg/api/objectfs/v1alpha1"
)

func TestParseCertificateIdentity(t *testing.T) {
	tests := []struct {
		name              string
		uri               string
		multipleURIs      []string
		expectTrustDomain string
		expectNamespace   string
		wantRole          Role
		wantUsername      string
		wantErr           bool
	}{
		{
			name:              "node-daemon in expected trust domain and namespace",
			uri:               "spiffe://cluster.local/ns/kube-objectfs-system/sa/objectfs-node-daemon",
			expectTrustDomain: "cluster.local",
			expectNamespace:   "kube-objectfs-system",
			wantRole:          RoleNode,
			wantUsername:      "system:serviceaccount:kube-objectfs-system:objectfs-node-daemon",
		},
		{
			name:              "admin in expected trust domain and namespace",
			uri:               "spiffe://cluster.local/ns/kube-objectfs-system/sa/objectfs-admin",
			expectTrustDomain: "cluster.local",
			expectNamespace:   "kube-objectfs-system",
			wantRole:          RoleAdmin,
			wantUsername:      "system:serviceaccount:kube-objectfs-system:objectfs-admin",
		},
		{
			name:              "controller in expected trust domain and namespace gets RoleAdmin",
			uri:               "spiffe://cluster.local/ns/kube-objectfs-system/sa/objectfs-controller",
			expectTrustDomain: "cluster.local",
			expectNamespace:   "kube-objectfs-system",
			wantRole:          RoleAdmin,
			wantUsername:      "system:serviceaccount:kube-objectfs-system:objectfs-controller",
		},
		{
			name:              "trust domain mismatch gets RoleNone",
			uri:               "spiffe://evil.local/ns/kube-objectfs-system/sa/objectfs-admin",
			expectTrustDomain: "cluster.local",
			expectNamespace:   "kube-objectfs-system",
			wantRole:          RoleNone,
			wantUsername:      "system:serviceaccount:kube-objectfs-system:objectfs-admin",
		},
		{
			name:              "empty expected namespace fails closed with RoleNone",
			uri:               "spiffe://cluster.local/ns/kube-objectfs-system/sa/objectfs-admin",
			expectTrustDomain: "cluster.local",
			expectNamespace:   "",
			wantRole:          RoleNone,
			wantUsername:      "system:serviceaccount:kube-objectfs-system:objectfs-admin",
		},
		{
			name:              "tenant isolation: node-daemon in evil namespace gets RoleNone",
			uri:               "spiffe://cluster.local/ns/evil/sa/objectfs-node-daemon",
			expectTrustDomain: "cluster.local",
			expectNamespace:   "kube-objectfs-system",
			wantRole:          RoleNone,
			wantUsername:      "system:serviceaccount:evil:objectfs-node-daemon",
		},
		{
			name:              "tenant isolation: admin in evil namespace gets RoleNone",
			uri:               "spiffe://cluster.local/ns/evil/sa/objectfs-admin",
			expectTrustDomain: "cluster.local",
			expectNamespace:   "kube-objectfs-system",
			wantRole:          RoleNone,
			wantUsername:      "system:serviceaccount:evil:objectfs-admin",
		},
		{
			name:              "unknown service account gets RoleNone",
			uri:               "spiffe://cluster.local/ns/kube-objectfs-system/sa/attacker-sa",
			expectTrustDomain: "cluster.local",
			expectNamespace:   "kube-objectfs-system",
			wantRole:          RoleNone,
			wantUsername:      "system:serviceaccount:kube-objectfs-system:attacker-sa",
		},
		{
			name:              "uppercase service account gets RoleNone",
			uri:               "spiffe://cluster.local/ns/kube-objectfs-system/sa/OBJECTFS-ADMIN",
			expectTrustDomain: "cluster.local",
			expectNamespace:   "kube-objectfs-system",
			wantRole:          RoleNone,
			wantUsername:      "system:serviceaccount:kube-objectfs-system:OBJECTFS-ADMIN",
		},
		{
			name:              "legacy objectfs scheme rejected",
			uri:               "objectfs://admin/kube-objectfs-system/objectfs-admin",
			expectTrustDomain: "cluster.local",
			expectNamespace:   "kube-objectfs-system",
			wantErr:           true,
		},
		{
			name:              "malformed uri path missing serviceaccount",
			uri:               "spiffe://cluster.local/ns/kube-objectfs-system/sa",
			expectTrustDomain: "cluster.local",
			expectNamespace:   "kube-objectfs-system",
			wantErr:           true,
		},
		{
			name:              "trailing slash rejected",
			uri:               "spiffe://cluster.local/ns/kube-objectfs-system/sa/objectfs-admin/",
			expectTrustDomain: "cluster.local",
			expectNamespace:   "kube-objectfs-system",
			wantErr:           true,
		},
		{
			name:              "extra path segment rejected",
			uri:               "spiffe://cluster.local/ns/kube-objectfs-system/sa/objectfs-admin/extra",
			expectTrustDomain: "cluster.local",
			expectNamespace:   "kube-objectfs-system",
			wantErr:           true,
		},
		{
			name:              "empty path segment rejected",
			uri:               "spiffe://cluster.local/ns//sa/objectfs-admin",
			expectTrustDomain: "cluster.local",
			expectNamespace:   "kube-objectfs-system",
			wantErr:           true,
		},
		{
			name:              "multiple spiffe URIs rejected",
			multipleURIs:      []string{"spiffe://cluster.local/ns/kube-objectfs-system/sa/objectfs-admin", "spiffe://cluster.local/ns/kube-objectfs-system/sa/objectfs-node-daemon"},
			expectTrustDomain: "cluster.local",
			expectNamespace:   "kube-objectfs-system",
			wantErr:           true,
		},
		{
			name:              "missing URI SAN",
			expectTrustDomain: "cluster.local",
			expectNamespace:   "kube-objectfs-system",
			wantErr:           true,
		},
	}

	for _, testCase := range tests {
		t.Run(testCase.name, func(t *testing.T) {
			certificate := &x509.Certificate{}
			if len(testCase.multipleURIs) > 0 {
				for _, rawURI := range testCase.multipleURIs {
					parsed, err := url.Parse(rawURI)
					if err != nil {
						t.Fatalf("failed to parse URI %q: %v", rawURI, err)
					}
					certificate.URIs = append(certificate.URIs, parsed)
				}
			} else if testCase.uri != "" {
				parsed, err := url.Parse(testCase.uri)
				if err != nil {
					t.Fatalf("failed to parse test URI %q: %v", testCase.uri, err)
				}
				certificate.URIs = []*url.URL{parsed}
			}

			identity, err := ParseCertificateIdentity(certificate, testCase.expectTrustDomain, testCase.expectNamespace)
			if (err != nil) != testCase.wantErr {
				t.Fatalf("ParseCertificateIdentity() error = %v, wantErr %v", err, testCase.wantErr)
			}
			if testCase.wantErr {
				return
			}
			if identity.Role != testCase.wantRole {
				t.Errorf("got role %q, want %q", identity.Role, testCase.wantRole)
			}
			if identity.Username != testCase.wantUsername {
				t.Errorf("got username %q, want %q", identity.Username, testCase.wantUsername)
			}
		})
	}
}

func contextWithPeerCert(ctx context.Context, cert *x509.Certificate) context.Context {
	tlsInfo := credentials.TLSInfo{
		State: tls.ConnectionState{
			VerifiedChains: [][]*x509.Certificate{{cert}},
		},
	}
	p := &peer.Peer{
		AuthInfo: tlsInfo,
	}
	return peer.NewContext(ctx, p)
}

func mustParseURL(t *testing.T, rawURI string) *url.URL {
	t.Helper()
	parsed, err := url.Parse(rawURI)
	if err != nil {
		t.Fatalf("url.Parse(%q) failed: %v", rawURI, err)
	}
	return parsed
}

func TestServerAuthInterceptor(t *testing.T) {
	config := &AuthConfig{
		TrustDomain: "cluster.local",
		Namespace:   "kube-objectfs-system",
		Insecure:    false,
	}
	interceptor := NewServerAuthInterceptor(config)

	nodeURI := mustParseURL(t, "spiffe://cluster.local/ns/kube-objectfs-system/sa/objectfs-node-daemon")
	nodeCert := &x509.Certificate{URIs: []*url.URL{nodeURI}}

	adminURI := mustParseURL(t, "spiffe://cluster.local/ns/kube-objectfs-system/sa/objectfs-admin")
	adminCert := &x509.Certificate{URIs: []*url.URL{adminURI}}

	controllerURI := mustParseURL(t, "spiffe://cluster.local/ns/kube-objectfs-system/sa/objectfs-controller")
	controllerCert := &x509.Certificate{URIs: []*url.URL{controllerURI}}

	evilURI := mustParseURL(t, "spiffe://cluster.local/ns/evil/sa/objectfs-admin")
	evilCert := &x509.Certificate{URIs: []*url.URL{evilURI}}

	wrongDomainURI := mustParseURL(t, "spiffe://other.local/ns/kube-objectfs-system/sa/objectfs-admin")
	wrongDomainCert := &x509.Certificate{URIs: []*url.URL{wrongDomainURI}}

	handler := func(ctx context.Context, request any) (any, error) {
		identity, ok := AuthIdentityFromContext(ctx)
		if !ok {
			return nil, fmt.Errorf("missing AuthIdentity in context")
		}
		return identity, nil
	}

	// 1. Missing peer info -> Unauthenticated
	_, err := interceptor.UnaryServerInterceptor()(t.Context(), nil, &grpc.UnaryServerInfo{FullMethod: "/objectfs.v1alpha1.ObjectFSController/GetAttr"}, handler)
	if status.Code(err) != codes.Unauthenticated {
		t.Errorf("expected Unauthenticated for missing peer info, got %v", err)
	}

	// 2. Node cert calling allowed method (GetAttr) -> succeeds
	ctxNode := contextWithPeerCert(t.Context(), nodeCert)
	result, err := interceptor.UnaryServerInterceptor()(ctxNode, nil, &grpc.UnaryServerInfo{FullMethod: "/objectfs.v1alpha1.ObjectFSController/GetAttr"}, handler)
	if err != nil {
		t.Fatalf("expected node calling GetAttr to succeed, got %v", err)
	}
	identity := result.(AuthIdentity)
	if identity.Role != RoleNode {
		t.Errorf("expected RoleNode, got %v", identity.Role)
	}

	// 3. Node cert calling admin method (CreateSnapshot) -> PermissionDenied
	_, err = interceptor.UnaryServerInterceptor()(ctxNode, nil, &grpc.UnaryServerInfo{FullMethod: "/objectfs.v1alpha1.ObjectFSController/CreateSnapshot"}, handler)
	if status.Code(err) != codes.PermissionDenied {
		t.Errorf("expected PermissionDenied for node calling CreateSnapshot, got %v", err)
	}

	// 4. Admin cert calling admin method (CreateSnapshot) -> succeeds
	ctxAdmin := contextWithPeerCert(t.Context(), adminCert)
	_, err = interceptor.UnaryServerInterceptor()(ctxAdmin, nil, &grpc.UnaryServerInfo{FullMethod: "/objectfs.v1alpha1.ObjectFSController/CreateSnapshot"}, handler)
	if err != nil {
		t.Fatalf("expected admin calling CreateSnapshot to succeed, got %v", err)
	}

	// 5. Controller cert calling admin/meta method (RegisterVolumeController) -> succeeds
	ctxController := contextWithPeerCert(t.Context(), controllerCert)
	_, err = interceptor.UnaryServerInterceptor()(ctxController, nil, &grpc.UnaryServerInfo{FullMethod: "/objectfs.v1alpha1.ObjectFSMeta/RegisterVolumeController"}, handler)
	if err != nil {
		t.Fatalf("expected controller calling RegisterVolumeController to succeed, got %v", err)
	}

	// 6. Cross-namespace tenant cert calling GetAttr -> PermissionDenied
	ctxEvil := contextWithPeerCert(t.Context(), evilCert)
	_, err = interceptor.UnaryServerInterceptor()(ctxEvil, nil, &grpc.UnaryServerInfo{FullMethod: "/objectfs.v1alpha1.ObjectFSController/GetAttr"}, handler)
	if status.Code(err) != codes.PermissionDenied {
		t.Errorf("expected PermissionDenied for cross-namespace cert, got %v", err)
	}

	// 7. Wrong trust domain cert calling GetAttr -> PermissionDenied
	ctxWrongDomain := contextWithPeerCert(t.Context(), wrongDomainCert)
	_, err = interceptor.UnaryServerInterceptor()(ctxWrongDomain, nil, &grpc.UnaryServerInfo{FullMethod: "/objectfs.v1alpha1.ObjectFSController/GetAttr"}, handler)
	if status.Code(err) != codes.PermissionDenied {
		t.Errorf("expected PermissionDenied for wrong trust domain cert, got %v", err)
	}

	// 8. Empty expected namespace fails closed -> PermissionDenied
	emptyNamespaceInterceptor := NewServerAuthInterceptor(&AuthConfig{TrustDomain: "cluster.local"})
	_, err = emptyNamespaceInterceptor.UnaryServerInterceptor()(ctxAdmin, nil, &grpc.UnaryServerInfo{FullMethod: "/objectfs.v1alpha1.ObjectFSController/GetAttr"}, handler)
	if status.Code(err) != codes.PermissionDenied {
		t.Errorf("expected PermissionDenied when AuthConfig.Namespace is empty, got %v", err)
	}

	// 9. Insecure mode allows any caller without peer info
	insecureConfig := &AuthConfig{Insecure: true}
	insecureInterceptor := NewServerAuthInterceptor(insecureConfig)
	_, err = insecureInterceptor.UnaryServerInterceptor()(t.Context(), nil, &grpc.UnaryServerInfo{FullMethod: "/objectfs.v1alpha1.ObjectFSController/CreateSnapshot"}, func(ctx context.Context, request any) (any, error) {
		return "ok", nil
	})
	if err != nil {
		t.Errorf("expected insecure mode to allow all callers, got %v", err)
	}
}

func TestAuthMethodClassificationDriftGuard(t *testing.T) {
	// expectedClassification explicitly classifies every RPC exposed by ObjectFSController
	// as either RoleNode (node-allowed) or RoleAdmin (admin-only).
	expectedClassification := map[string]Role{
		// Filesystem operations (FUSE driver and checkpoint replay)
		pb.ObjectFSController_GetAttr_FullMethodName:      RoleNode,
		pb.ObjectFSController_SetAttr_FullMethodName:      RoleNode,
		pb.ObjectFSController_Lookup_FullMethodName:       RoleNode,
		pb.ObjectFSController_ReadDir_FullMethodName:      RoleNode,
		pb.ObjectFSController_Mkdir_FullMethodName:        RoleNode,
		pb.ObjectFSController_CreateFile_FullMethodName:   RoleNode,
		pb.ObjectFSController_ReadFile_FullMethodName:     RoleNode,
		pb.ObjectFSController_WriteFile_FullMethodName:    RoleNode,
		pb.ObjectFSController_TruncateFile_FullMethodName: RoleNode,
		pb.ObjectFSController_PunchHole_FullMethodName:    RoleNode,
		pb.ObjectFSController_Unlink_FullMethodName:       RoleNode,
		pb.ObjectFSController_Rmdir_FullMethodName:        RoleNode,
		pb.ObjectFSController_Rename_FullMethodName:       RoleNode,
		pb.ObjectFSController_Fsync_FullMethodName:        RoleNode,
		pb.ObjectFSController_Symlink_FullMethodName:      RoleNode,
		pb.ObjectFSController_Readlink_FullMethodName:     RoleNode,
		pb.ObjectFSController_Link_FullMethodName:         RoleNode,
		pb.ObjectFSController_Open_FullMethodName:         RoleNode,
		pb.ObjectFSController_Release_FullMethodName:      RoleNode,
		pb.ObjectFSController_GetXAttr_FullMethodName:     RoleNode,
		pb.ObjectFSController_SetXAttr_FullMethodName:     RoleNode,
		pb.ObjectFSController_ListXAttr_FullMethodName:    RoleNode,
		pb.ObjectFSController_RemoveXAttr_FullMethodName:  RoleNode,

		// Volume metadata, statistics, and sync (materialisation and health monitoring)
		pb.ObjectFSController_GetManifest_FullMethodName:    RoleNode,
		pb.ObjectFSController_GetVolumeStats_FullMethodName: RoleNode,

		// Invalidation and checkpoint event streams
		pb.ObjectFSController_WatchVolume_FullMethodName:   RoleNode,
		pb.ObjectFSController_AckCheckpoint_FullMethodName: RoleNode,

		// Exclusive-local volume lease management (#315)
		pb.ObjectFSController_AcquireExclusive_FullMethodName: RoleNode,
		pb.ObjectFSController_RenewExclusive_FullMethodName:   RoleNode,
		pb.ObjectFSController_ReleaseExclusive_FullMethodName: RoleNode,
		pb.ObjectFSController_GetExclusiveHold_FullMethodName: RoleNode,

		// Blob access and prefetch (disk cache and blob downloads)
		pb.ObjectFSController_GetBlob_FullMethodName:   RoleNode,
		pb.ObjectFSController_ListBlobs_FullMethodName: RoleNode,

		// Admin-only operations
		pb.ObjectFSController_ListVolumes_FullMethodName:          RoleAdmin,
		pb.ObjectFSController_ListSnapshots_FullMethodName:        RoleAdmin,
		pb.ObjectFSController_CreateSnapshot_FullMethodName:       RoleAdmin,
		pb.ObjectFSController_RestoreSnapshot_FullMethodName:      RoleAdmin,
		pb.ObjectFSController_DeleteSnapshot_FullMethodName:       RoleAdmin,
		pb.ObjectFSController_Checkpoint_FullMethodName:           RoleAdmin,
		pb.ObjectFSController_RepairVolume_FullMethodName:         RoleAdmin,
		pb.ObjectFSController_DeleteVolume_FullMethodName:         RoleAdmin,
		pb.ObjectFSController_CompactPacks_FullMethodName:         RoleAdmin,
		pb.ObjectFSController_GarbageCollectVolume_FullMethodName: RoleAdmin,
		pb.ObjectFSController_VerifyVolume_FullMethodName:         RoleAdmin,

		// Volume meta resolution and lease operations (node-allowed)
		pb.ObjectFSMeta_ResolveVolume_FullMethodName: RoleNode,
		pb.ObjectFSMeta_AcquireLease_FullMethodName:  RoleNode,
		pb.ObjectFSMeta_RenewLease_FullMethodName:    RoleNode,
		pb.ObjectFSMeta_ReleaseLease_FullMethodName:  RoleNode,
		pb.ObjectFSMeta_GetLease_FullMethodName:      RoleNode,

		// Volume meta administrative operations (admin-only)
		pb.ObjectFSMeta_CreateVolume_FullMethodName:             RoleAdmin,
		pb.ObjectFSMeta_GetVolume_FullMethodName:                RoleAdmin,
		pb.ObjectFSMeta_ListVolumes_FullMethodName:              RoleAdmin,
		pb.ObjectFSMeta_DeleteVolume_FullMethodName:             RoleAdmin,
		pb.ObjectFSMeta_RegisterVolumeController_FullMethodName: RoleAdmin,
	}

	discovered := make(map[string]bool)
	for _, service := range []grpc.ServiceDesc{pb.ObjectFSController_ServiceDesc, pb.ObjectFSMeta_ServiceDesc} {
		for _, method := range service.Methods {
			fullMethod := fmt.Sprintf("/%s/%s", service.ServiceName, method.MethodName)
			discovered[fullMethod] = true
		}
		for _, stream := range service.Streams {
			fullMethod := fmt.Sprintf("/%s/%s", service.ServiceName, stream.StreamName)
			discovered[fullMethod] = true
		}
	}

	cfg := DefaultAuthConfig()

	// 1. Every method and stream in registered ServiceDescs must be in the classification table.
	for fullMethod := range discovered {
		role, ok := expectedClassification[fullMethod]
		if !ok {
			t.Errorf("RPC %s is defined in ServiceDesc but missing from expectedClassification table; new RPCs must be explicitly classified as RoleNode or RoleAdmin", fullMethod)
			continue
		}

		switch role {
		case RoleNode:
			if !nodeAllowedMethods[fullMethod] {
				t.Errorf("RPC %s is classified as RoleNode but missing from nodeAllowedMethods", fullMethod)
			}
			if err := cfg.Authorize(RoleNode, fullMethod); err != nil {
				t.Errorf("expected RoleNode authorized for %s, got %v", fullMethod, err)
			}
			if err := cfg.Authorize(RoleAdmin, fullMethod); err != nil {
				t.Errorf("expected RoleAdmin authorized for %s, got %v", fullMethod, err)
			}
		case RoleAdmin:
			if nodeAllowedMethods[fullMethod] {
				t.Errorf("RPC %s is classified as RoleAdmin but present in nodeAllowedMethods", fullMethod)
			}
			if err := cfg.Authorize(RoleNode, fullMethod); err == nil {
				t.Errorf("expected RoleNode denied for admin-only RPC %s, got nil error", fullMethod)
			}
			if err := cfg.Authorize(RoleAdmin, fullMethod); err != nil {
				t.Errorf("expected RoleAdmin authorized for %s, got %v", fullMethod, err)
			}
		default:
			t.Errorf("RPC %s has unexpected role classification %q (must be RoleNode or RoleAdmin)", fullMethod, role)
		}
	}

	// 2. No stale entries in expectedClassification table that are not in registered ServiceDescs.
	for fullMethod := range expectedClassification {
		if !discovered[fullMethod] {
			t.Errorf("expectedClassification table contains %s which is not defined in registered ServiceDesc Methods or Streams", fullMethod)
		}
	}

	// 3. No stale entries in nodeAllowedMethods that are not in registered ServiceDescs.
	for fullMethod := range nodeAllowedMethods {
		if !discovered[fullMethod] {
			t.Errorf("nodeAllowedMethods contains %s which is not defined in registered ServiceDesc Methods or Streams", fullMethod)
		}
	}
}
