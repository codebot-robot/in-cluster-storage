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

package certsigner

import (
	"crypto/x509"
	"encoding/pem"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
)

func parseCert(t *testing.T, pemData string) *x509.Certificate {
	t.Helper()
	block, _ := pem.Decode([]byte(pemData))
	if block == nil {
		t.Fatalf("failed to decode PEM block")
	}
	cert, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		t.Fatalf("failed to parse certificate: %v", err)
	}
	return cert
}

func parseCertificates(t *testing.T, pemData string) []*x509.Certificate {
	t.Helper()
	var certs []*x509.Certificate
	rest := []byte(pemData)
	for len(rest) > 0 {
		var block *pem.Block
		block, rest = pem.Decode(rest)
		if block == nil {
			break
		}
		if block.Type != "CERTIFICATE" {
			continue
		}
		cert, err := x509.ParseCertificate(block.Bytes)
		if err != nil {
			t.Fatalf("failed to parse certificate: %v", err)
		}
		certs = append(certs, cert)
	}
	return certs
}

func hasDNSName(names []string, target string) bool {
	for _, name := range names {
		if name == target {
			return true
		}
	}
	return false
}

func TestGenerateCertificates(t *testing.T) {
	config := Config{
		Namespace:          "test-ns",
		TrustDomain:        "example.local",
		ServiceName:        "test-controller",
		ControllerSecret:   "test-controller-server",
		NodeDaemonSecret:   "test-node-daemon-client",
		AdminSecret:        "test-admin-client",
		StreamServerSecret: "test-streamserver-server",
	}

	secrets, err := GenerateCertificates(config, nil)
	if err != nil {
		t.Fatalf("GenerateCertificates failed: %v", err)
	}

	if len(secrets) != 4 {
		t.Fatalf("expected 4 secrets, got %d", len(secrets))
	}

	secretByName := make(map[string]GeneratedSecret, len(secrets))
	for _, generated := range secrets {
		secretByName[generated.Name] = generated
	}

	serverSecret, ok := secretByName[config.ControllerSecret]
	if !ok {
		t.Fatalf("missing server secret %s", config.ControllerSecret)
	}
	serverCertificate := parseCert(t, serverSecret.Data["tls.crt"])
	caCertificates := parseCertificates(t, serverSecret.Data["ca.crt"])
	if len(caCertificates) != 1 {
		t.Fatalf("expected 1 CA cert in bundle on initial generation, got %d", len(caCertificates))
	}
	caCertificate := caCertificates[0]

	if !caCertificate.IsCA {
		t.Errorf("expected caCertificate.IsCA to be true")
	}
	if caCertificate.Subject.CommonName != "objectfs-ca" {
		t.Errorf("expected CA CN objectfs-ca, got %q", caCertificate.Subject.CommonName)
	}
	if _, ok := serverSecret.Data["ca-previous.crt"]; ok {
		t.Errorf("ca-previous.crt should not be present; bundle is in ca.crt")
	}

	if serverCertificate.Subject.CommonName != config.ServiceName {
		t.Errorf("expected server CN %q, got %q", config.ServiceName, serverCertificate.Subject.CommonName)
	}
	if !hasDNSName(serverCertificate.DNSNames, "test-controller.test-ns.svc.cluster.local") {
		t.Errorf("expected full cluster DNS name in server cert DNS names: %v", serverCertificate.DNSNames)
	}
	if !hasDNSName(serverCertificate.DNSNames, "localhost") {
		t.Errorf("expected localhost in server cert DNS names: %v", serverCertificate.DNSNames)
	}

	expectedSPIFFE := map[string]string{
		config.ControllerSecret:   "spiffe://example.local/ns/test-ns/sa/objectfs-controller",
		config.NodeDaemonSecret:   "spiffe://example.local/ns/test-ns/sa/objectfs-node-daemon",
		config.AdminSecret:        "spiffe://example.local/ns/test-ns/sa/objectfs-admin",
		config.StreamServerSecret: "spiffe://example.local/ns/test-ns/sa/streamserver",
	}

	roots := x509.NewCertPool()
	roots.AddCert(caCertificate)

	for secretName, wantURI := range expectedSPIFFE {
		generated, ok := secretByName[secretName]
		if !ok {
			t.Fatalf("missing secret %s", secretName)
		}
		certificate := parseCert(t, generated.Data["tls.crt"])
		if len(certificate.URIs) != 1 || certificate.URIs[0].String() != wantURI {
			t.Errorf("secret %s: expected SPIFFE URI %q, got %v", secretName, wantURI, certificate.URIs)
		}
		for _, usage := range []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth} {
			if _, err := certificate.Verify(x509.VerifyOptions{Roots: roots, KeyUsages: []x509.ExtKeyUsage{usage}}); err != nil {
				t.Errorf("secret %s failed verification for EKU %v: %v", secretName, usage, err)
			}
		}
	}

	streamServerCertificate := parseCert(t, secretByName[config.StreamServerSecret].Data["tls.crt"])
	for _, wantDNS := range []string{
		"streamserver",
		"streamserver-client",
		"*.streamserver.test-ns.svc.cluster.local",
		"localhost",
	} {
		if !hasDNSName(streamServerCertificate.DNSNames, wantDNS) {
			t.Errorf("streamserver cert missing DNS SAN %q: %v", wantDNS, streamServerCertificate.DNSNames)
		}
	}
}

func TestGenerateCertificates_PreviousCA(t *testing.T) {
	config := Config{
		Namespace:          "test-ns",
		ServiceName:        "test-controller",
		ControllerSecret:   "test-controller-server",
		NodeDaemonSecret:   "test-node-daemon-client",
		AdminSecret:        "test-admin-client",
		StreamServerSecret: "test-streamserver-server",
	}

	initialSecrets, err := GenerateCertificates(config, nil)
	if err != nil {
		t.Fatalf("initial GenerateCertificates failed: %v", err)
	}
	initialCA := initialSecrets[0].Data["ca.crt"]
	initialCACert := parseCert(t, initialCA)

	// First rotation: previous CA provided
	rotated1, err := GenerateCertificates(config, []byte(initialCA))
	if err != nil {
		t.Fatalf("first rotated GenerateCertificates failed: %v", err)
	}

	for _, sec := range rotated1 {
		if _, ok := sec.Data["ca-previous.crt"]; ok {
			t.Errorf("expected ca-previous.crt to not be present")
		}

		caCerts := parseCertificates(t, sec.Data["ca.crt"])
		if len(caCerts) != 2 {
			t.Fatalf("expected 2 CA certs in bundle on rotation, got %d", len(caCerts))
		}
		newCACert := caCerts[0]
		prevCACert := caCerts[1]

		if newCACert.Equal(initialCACert) {
			t.Errorf("expected fresh CA on rotation, got same CA")
		}
		if !prevCACert.Equal(initialCACert) {
			t.Errorf("expected previous CA to be preserved as second cert in bundle")
		}

		pool := x509.NewCertPool()
		pool.AddCert(newCACert)
		pool.AddCert(prevCACert)

		leafCert := parseCert(t, sec.Data["tls.crt"])
		if _, err := leafCert.Verify(x509.VerifyOptions{Roots: pool, KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageAny}}); err != nil {
			t.Errorf("leaf certificate failed verification against trust pool with new and previous CA: %v", err)
		}
	}

	// Second rotation: keep 2, drop older
	rotated2, err := GenerateCertificates(config, []byte(rotated1[0].Data["ca.crt"]))
	if err != nil {
		t.Fatalf("second rotated GenerateCertificates failed: %v", err)
	}
	rotated1CACert := parseCertificates(t, rotated1[0].Data["ca.crt"])[0]

	for _, sec := range rotated2 {
		caCerts := parseCertificates(t, sec.Data["ca.crt"])
		if len(caCerts) != 2 {
			t.Fatalf("expected 2 CA certs in bundle on second rotation, got %d", len(caCerts))
		}
		if !caCerts[1].Equal(rotated1CACert) {
			t.Errorf("expected previous CA to be rotated1 CA")
		}
		for _, c := range caCerts {
			if c.Equal(initialCACert) {
				t.Errorf("expected oldest CA to be dropped from bundle")
			}
		}
	}
}

func TestEnsureSecrets_Rotate(t *testing.T) {
	config := Config{
		Namespace:          "test-ns",
		ServiceName:        "test-controller",
		ControllerSecret:   "server-sec",
		NodeDaemonSecret:   "node-sec",
		AdminSecret:        "admin-sec",
		StreamServerSecret: "streamserver-sec",
	}

	initialSecrets, err := GenerateCertificates(config, nil)
	if err != nil {
		t.Fatalf("initial cert generation failed: %v", err)
	}
	initialCA := initialSecrets[0].Data["ca.crt"]

	client := fake.NewClientset()
	for _, s := range initialSecrets {
		dataBytes := make(map[string][]byte, len(s.Data))
		for k, v := range s.Data {
			dataBytes[k] = []byte(v)
		}
		sec := &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{
				Name:      s.Name,
				Namespace: config.Namespace,
			},
			Type: corev1.SecretTypeTLS,
			Data: dataBytes,
		}
		if _, err := client.CoreV1().Secrets(config.Namespace).Create(t.Context(), sec, metav1.CreateOptions{}); err != nil {
			t.Fatalf("failed to seed initial secret %s: %v", s.Name, err)
		}
	}

	if err := EnsureSecrets(t.Context(), client, config); err != nil {
		t.Fatalf("EnsureSecrets rotation failed: %v", err)
	}

	for _, name := range []string{"server-sec", "node-sec", "admin-sec", "streamserver-sec"} {
		sec, err := client.CoreV1().Secrets(config.Namespace).Get(t.Context(), name, metav1.GetOptions{})
		if err != nil {
			t.Fatalf("failed to get rotated secret %s: %v", name, err)
		}
		if _, ok := sec.Data["ca-previous.crt"]; ok {
			t.Errorf("secret %s unexpectedly contains ca-previous.crt", name)
		}
		caCerts := parseCertificates(t, string(sec.Data["ca.crt"]))
		if len(caCerts) != 2 {
			t.Fatalf("expected 2 CA certs in bundle for secret %s, got %d", name, len(caCerts))
		}
		if !caCerts[1].Equal(parseCert(t, initialCA)) {
			t.Errorf("secret %s did not carry forward previous CA in ca.crt bundle", name)
		}
	}
}

func TestEnsureSecrets_Create(t *testing.T) {
	config := Config{
		Namespace:          "test-ns",
		ServiceName:        "test-controller",
		ControllerSecret:   "server-sec",
		NodeDaemonSecret:   "node-sec",
		AdminSecret:        "admin-sec",
		StreamServerSecret: "streamserver-sec",
	}

	client := fake.NewClientset()
	if err := EnsureSecrets(t.Context(), client, config); err != nil {
		t.Fatalf("EnsureSecrets failed: %v", err)
	}

	expected := []string{"server-sec", "node-sec", "admin-sec", "streamserver-sec"}
	for _, exp := range expected {
		sec, err := client.CoreV1().Secrets(config.Namespace).Get(t.Context(), exp, metav1.GetOptions{})
		if err != nil {
			t.Errorf("expected secret %s was not created: %v", exp, err)
			continue
		}
		if len(sec.Data["tls.key"]) == 0 || len(sec.Data["tls.crt"]) == 0 || len(sec.Data["ca.crt"]) == 0 {
			t.Errorf("secret %s missing required keys (tls.key, tls.crt, ca.crt)", exp)
		}
		if _, ok := sec.Data["ca-previous.crt"]; ok {
			t.Errorf("secret %s unexpectedly contains ca-previous.crt", exp)
		}
		caCerts := parseCertificates(t, string(sec.Data["ca.crt"]))
		if len(caCerts) != 1 {
			t.Errorf("expected 1 CA cert in bundle on initial creation for secret %s, got %d", exp, len(caCerts))
		}
	}
}

func TestGenerateCertificates_InvalidConfig(t *testing.T) {
	tests := []struct {
		name        string
		namespace   string
		trustDomain string
	}{
		{
			name:        "empty namespace",
			namespace:   "",
			trustDomain: "cluster.local",
		},
		{
			name:        "dot-dot namespace",
			namespace:   "..",
			trustDomain: "cluster.local",
		},
		{
			name:        "slash in namespace",
			namespace:   "bad/ns",
			trustDomain: "cluster.local",
		},
		{
			name:        "uppercase trust domain",
			namespace:   "test-ns",
			trustDomain: "CLUSTER.LOCAL",
		},
		{
			name:        "slash in trust domain",
			namespace:   "test-ns",
			trustDomain: "cluster.local/extra",
		},
		{
			name:        "colon in trust domain",
			namespace:   "test-ns",
			trustDomain: "cluster.local:8443",
		},
	}

	for _, testCase := range tests {
		t.Run(testCase.name, func(t *testing.T) {
			config := Config{
				Namespace:          testCase.namespace,
				TrustDomain:        testCase.trustDomain,
				ServiceName:        "test-controller",
				ControllerSecret:   "server-sec",
				NodeDaemonSecret:   "node-sec",
				AdminSecret:        "admin-sec",
				StreamServerSecret: "streamserver-sec",
			}
			if _, err := GenerateCertificates(config, nil); err == nil {
				t.Errorf("GenerateCertificates(%+v) succeeded, want error", config)
			}
		})
	}
}

func TestEnsureSecrets_NilClient(t *testing.T) {
	config := Config{
		Namespace:          "test-ns",
		ServiceName:        "test-controller",
		ControllerSecret:   "server-sec",
		NodeDaemonSecret:   "node-sec",
		AdminSecret:        "admin-sec",
		StreamServerSecret: "streamserver-sec",
	}
	err := EnsureSecrets(t.Context(), nil, config)
	if err == nil {
		t.Fatalf("expected error when running outside cluster with nil client, got nil")
	}
}
