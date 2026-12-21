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
	"bytes"
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"log"
	"math/big"
	"net"
	"net/url"
	"os"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
)

const (
	// DefaultTrustDomain is the standard Kubernetes cluster SPIFFE trust domain.
	DefaultTrustDomain = "cluster.local"
)

// GeneratedSecret holds PEM-encoded TLS material destined for a Kubernetes Secret.
type GeneratedSecret struct {
	Name string
	Data map[string]string
}

// Config specifies the configuration for issuing per-directory SPIFFE X.509-SVID Secrets.
type Config struct {
	Namespace          string
	TrustDomain        string
	ServiceName        string
	ControllerSecret   string
	NodeDaemonSecret   string
	AdminSecret        string
	StreamServerSecret string
}

// DefaultConfig returns Config populated from standard in-cluster environment variables and paths.
func DefaultConfig() Config {
	namespace := os.Getenv("POD_NAMESPACE")
	if namespace == "" {
		data, err := os.ReadFile("/var/run/secrets/kubernetes.io/serviceaccount/namespace")
		if err == nil {
			namespace = strings.TrimSpace(string(data))
		} else if !os.IsNotExist(err) {
			log.Printf("Warning: failed to read namespace file: %v", err)
		}
	}
	if namespace == "" {
		namespace = "kube-objectfs-system"
	}

	return Config{
		Namespace:          namespace,
		TrustDomain:        DefaultTrustDomain,
		ServiceName:        "objectfs-controller",
		ControllerSecret:   "objectfs-controller-server",
		NodeDaemonSecret:   "objectfs-node-daemon-client",
		AdminSecret:        "objectfs-admin-client",
		StreamServerSecret: "streamserver-server",
	}
}

func normalizeConfig(config Config) Config {
	if config.TrustDomain == "" {
		config.TrustDomain = DefaultTrustDomain
	}
	if config.StreamServerSecret == "" {
		config.StreamServerSecret = "streamserver-server"
	}
	return config
}

func validateConfig(config Config) error {
	if len(config.TrustDomain) == 0 || len(config.TrustDomain) > 255 {
		return fmt.Errorf("invalid SPIFFE trust domain %q: length must be between 1 and 255", config.TrustDomain)
	}
	for i := 0; i < len(config.TrustDomain); i++ {
		character := config.TrustDomain[i]
		isLower := character >= 'a' && character <= 'z'
		isDigit := character >= '0' && character <= '9'
		if !isLower && !isDigit && character != '.' && character != '_' && character != '-' {
			return fmt.Errorf("invalid SPIFFE trust domain %q: contains disallowed character %q", config.TrustDomain, character)
		}
	}
	if config.Namespace == "" || config.Namespace == "." || config.Namespace == ".." {
		return fmt.Errorf("invalid namespace %q", config.Namespace)
	}
	for i := 0; i < len(config.Namespace); i++ {
		character := config.Namespace[i]
		isAlpha := (character >= 'a' && character <= 'z') || (character >= 'A' && character <= 'Z')
		isDigit := character >= '0' && character <= '9'
		if !isAlpha && !isDigit && character != '.' && character != '_' && character != '-' {
			return fmt.Errorf("invalid namespace %q: contains disallowed character %q", config.Namespace, character)
		}
	}
	return nil
}

type workloadSpec struct {
	secretName     string
	serviceAccount string
	commonName     string
	dnsNames       []string
	ipAddresses    []net.IP
}

func issueWorkloadSVID(
	caTemplate *x509.Certificate,
	caKey *rsa.PrivateKey,
	trustDomain string,
	namespace string,
	serialNumber int64,
	now time.Time,
	spec workloadSpec,
) ([]byte, []byte, error) {
	privateKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to generate key for %s: %w", spec.secretName, err)
	}

	spiffeURI, err := url.Parse(fmt.Sprintf("spiffe://%s/ns/%s/sa/%s", trustDomain, namespace, spec.serviceAccount))
	if err != nil {
		return nil, nil, fmt.Errorf("failed to parse SPIFFE URI SAN for %s: %w", spec.secretName, err)
	}

	template := &x509.Certificate{
		SerialNumber: big.NewInt(serialNumber),
		Subject: pkix.Name{
			CommonName: spec.commonName,
		},
		DNSNames:    spec.dnsNames,
		IPAddresses: spec.ipAddresses,
		URIs:        []*url.URL{spiffeURI},
		NotBefore:   now.Add(-1 * time.Hour),
		NotAfter:    now.Add(365 * 24 * time.Hour),
		KeyUsage:    x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
	}

	certificateDER, err := x509.CreateCertificate(rand.Reader, template, caTemplate, &privateKey.PublicKey, caKey)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to create certificate for %s: %w", spec.secretName, err)
	}
	certificatePEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: certificateDER})
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(privateKey)})
	return certificatePEM, keyPEM, nil
}

// GenerateCertificates generates an in-memory self-signed CA (10-year validity, key never stored)
// and creates SPIFFE X.509-SVID leaf certificates (1-year validity) for the controller, node daemon,
// admin client, and streamserver workloads.
// If previousCA is provided, the CA trust bundle (ca.crt) contains the current CA followed by
// the previous CA (keeping two; dropping older); if previousCA is empty, ca.crt contains only
// the current CA.
func GenerateCertificates(config Config, previousCA []byte) ([]GeneratedSecret, error) {
	config = normalizeConfig(config)
	if err := validateConfig(config); err != nil {
		return nil, err
	}
	now := time.Now()

	caKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		return nil, fmt.Errorf("failed to generate CA private key: %w", err)
	}

	caTemplate := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject: pkix.Name{
			CommonName: "objectfs-ca",
		},
		NotBefore:             now.Add(-1 * time.Hour),
		NotAfter:              now.Add(10 * 365 * 24 * time.Hour),
		IsCA:                  true,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
	}

	caDER, err := x509.CreateCertificate(rand.Reader, caTemplate, caTemplate, &caKey.PublicKey, caKey)
	if err != nil {
		return nil, fmt.Errorf("failed to create CA certificate: %w", err)
	}
	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER})

	var caBundle bytes.Buffer
	caBundle.Write(caPEM)

	if len(previousCA) > 0 {
		block, _ := pem.Decode(previousCA)
		if block != nil && block.Type == "CERTIFICATE" {
			if !bytes.HasSuffix(caBundle.Bytes(), []byte("\n")) {
				caBundle.WriteByte('\n')
			}
			caBundle.Write(pem.EncodeToMemory(block))
		}
	}

	loopback := []net.IP{net.ParseIP("127.0.0.1")}
	workloads := []workloadSpec{
		{
			secretName:     config.ControllerSecret,
			serviceAccount: "objectfs-controller",
			commonName:     config.ServiceName,
			dnsNames: []string{
				config.ServiceName,
				fmt.Sprintf("%s.%s", config.ServiceName, config.Namespace),
				fmt.Sprintf("%s.%s.svc", config.ServiceName, config.Namespace),
				fmt.Sprintf("%s.%s.svc.cluster.local", config.ServiceName, config.Namespace),
				"localhost",
			},
			ipAddresses: loopback,
		},
		{
			secretName:     config.NodeDaemonSecret,
			serviceAccount: "objectfs-node-daemon",
			commonName:     "objectfs-node-daemon",
		},
		{
			secretName:     config.AdminSecret,
			serviceAccount: "objectfs-admin",
			commonName:     "objectfs-admin",
		},
		{
			secretName:     config.StreamServerSecret,
			serviceAccount: "streamserver",
			commonName:     "streamserver",
			dnsNames: []string{
				"streamserver",
				fmt.Sprintf("streamserver.%s", config.Namespace),
				fmt.Sprintf("streamserver.%s.svc", config.Namespace),
				fmt.Sprintf("streamserver.%s.svc.cluster.local", config.Namespace),
				fmt.Sprintf("*.streamserver.%s.svc", config.Namespace),
				fmt.Sprintf("*.streamserver.%s.svc.cluster.local", config.Namespace),
				"streamserver-client",
				fmt.Sprintf("streamserver-client.%s", config.Namespace),
				fmt.Sprintf("streamserver-client.%s.svc", config.Namespace),
				fmt.Sprintf("streamserver-client.%s.svc.cluster.local", config.Namespace),
				"localhost",
			},
			ipAddresses: loopback,
		},
	}

	secrets := make([]GeneratedSecret, 0, len(workloads))
	for i, workload := range workloads {
		certificatePEM, keyPEM, err := issueWorkloadSVID(
			caTemplate,
			caKey,
			config.TrustDomain,
			config.Namespace,
			int64(i+2),
			now,
			workload,
		)
		if err != nil {
			return nil, err
		}
		secrets = append(secrets, GeneratedSecret{
			Name: workload.secretName,
			Data: map[string]string{
				"tls.key": string(keyPEM),
				"tls.crt": string(certificatePEM),
				"ca.crt":  caBundle.String(),
			},
		})
	}

	return secrets, nil
}

// EnsureSecrets checks whether the required TLS Secrets exist in the configured namespace,
// creating them if absent or rotating them in place if present while carrying forward previous CA
// certificates in the trust bundle.
func EnsureSecrets(ctx context.Context, client kubernetes.Interface, config Config) error {
	config = normalizeConfig(config)
	if client == nil {
		restConfig, err := rest.InClusterConfig()
		if err != nil {
			return fmt.Errorf("failed to build in-cluster config: %w", err)
		}
		client, err = kubernetes.NewForConfig(restConfig)
		if err != nil {
			return fmt.Errorf("failed to create kubernetes client: %w", err)
		}
	}

	secretNames := []string{
		config.ControllerSecret,
		config.NodeDaemonSecret,
		config.AdminSecret,
		config.StreamServerSecret,
	}

	var previousCA []byte
	existingSecrets := make(map[string]*corev1.Secret)

	for _, name := range secretNames {
		secret, err := client.CoreV1().Secrets(config.Namespace).Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			if !apierrors.IsNotFound(err) {
				return fmt.Errorf("failed to get secret %s/%s: %w", config.Namespace, name, err)
			}
			continue
		}
		existingSecrets[name] = secret
		if len(previousCA) == 0 && len(secret.Data["ca.crt"]) > 0 {
			previousCA = secret.Data["ca.crt"]
		}
	}

	secrets, err := GenerateCertificates(config, previousCA)
	if err != nil {
		return err
	}

	for _, generated := range secrets {
		dataBytes := make(map[string][]byte, len(generated.Data))
		for key, value := range generated.Data {
			dataBytes[key] = []byte(value)
		}

		if existing, ok := existingSecrets[generated.Name]; ok {
			existing.Data = dataBytes
			existing.StringData = nil
			if _, err := client.CoreV1().Secrets(config.Namespace).Update(ctx, existing, metav1.UpdateOptions{}); err != nil {
				return fmt.Errorf("failed to update secret %s/%s: %w", config.Namespace, generated.Name, err)
			}
			log.Printf("Successfully updated TLS Secret %s/%s (carried forward previous CA in trust bundle)", config.Namespace, generated.Name)
		} else {
			secretObject := &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{
					Name:      generated.Name,
					Namespace: config.Namespace,
				},
				Type: corev1.SecretTypeTLS,
				Data: dataBytes,
			}
			if _, err := client.CoreV1().Secrets(config.Namespace).Create(ctx, secretObject, metav1.CreateOptions{}); err != nil {
				if !apierrors.IsAlreadyExists(err) {
					return fmt.Errorf("failed to create secret %s/%s: %w", config.Namespace, generated.Name, err)
				}
			}
			log.Printf("Successfully created TLS Secret %s/%s", config.Namespace, generated.Name)
		}
	}

	return nil
}
