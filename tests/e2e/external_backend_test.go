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
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/url"
	"os"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gke-labs/in-cluster-storage/pkg/crypto/aead"
	"github.com/gke-labs/in-cluster-storage/pkg/objectstore"
	"sigs.k8s.io/yaml"
)

const (
	externalBackendEnvironment    = "OBJECTFS_E2E_BACKEND"
	keepDataEnvironment           = "OBJECTFS_E2E_KEEP_DATA"
	gcsCredentialsFileEnvironment = "OBJECTFS_E2E_GCS_CREDENTIALS_FILE"
	encryptionEnabledEnvironment  = "OBJECTFS_E2E_ENCRYPTION"
	externalBackendCleanupWorkers = 32
)

func deriveBackendRunURL(rawURL, subPrefix string) (string, string, error) {
	parsedURL, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil {
		return "", "", fmt.Errorf("parse %s %q: %w", externalBackendEnvironment, rawURL, err)
	}
	if parsedURL.Scheme != "gs" && parsedURL.Scheme != "gcs" && parsedURL.Scheme != "s3" {
		return "", "", fmt.Errorf("unsupported %s scheme %q in %q (want gs, gcs, or s3)", externalBackendEnvironment, parsedURL.Scheme, rawURL)
	}
	if parsedURL.Host == "" {
		return "", "", fmt.Errorf("%s URL %q requires a bucket name", externalBackendEnvironment, rawURL)
	}
	trimmedSubPrefix := strings.Trim(subPrefix, "/")
	if trimmedSubPrefix == "" {
		return "", "", fmt.Errorf("sub-prefix must not be empty")
	}
	if basePath := strings.Trim(parsedURL.Path, "/"); basePath == "" {
		parsedURL.Path = "/" + trimmedSubPrefix
	} else {
		parsedURL.Path = "/" + basePath + "/" + trimmedSubPrefix
	}
	parsedURL.RawPath = ""
	return parsedURL.String(), parsedURL.Scheme, nil
}

func prepareExternalBackend(t *testing.T, label string) (string, string, bool) {
	t.Helper()
	rawURL := strings.TrimSpace(os.Getenv(externalBackendEnvironment))
	if rawURL == "" {
		return "", "", false
	}
	var suffix [4]byte
	if _, err := rand.Read(suffix[:]); err != nil {
		t.Fatalf("generate external backend run suffix: %v", err)
	}
	subPrefix := fmt.Sprintf("%s-%s-%s", label, time.Now().UTC().Format("20060102T150405Z"), hex.EncodeToString(suffix[:]))
	runURL, scheme, err := deriveBackendRunURL(rawURL, subPrefix)
	if err != nil {
		t.Fatalf("invalid %s: %v", externalBackendEnvironment, err)
	}
	if scheme == "gs" || scheme == "gcs" {
		if credentialsFile := strings.TrimSpace(os.Getenv(gcsCredentialsFileEnvironment)); credentialsFile != "" {
			t.Setenv("GOOGLE_APPLICATION_CREDENTIALS", credentialsFile)
		}
	}
	if os.Getenv(keepDataEnvironment) != "1" {
		t.Cleanup(func() { cleanupExternalBackendPrefix(t, runURL) })
	}
	t.Logf("Using external object-storage backend %s", runURL)
	return runURL, scheme, true
}

func cleanupExternalBackendPrefix(t *testing.T, backendURL string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 2*time.Minute)
	defer cancel()
	store, err := objectstore.Open(ctx, backendURL)
	if err != nil {
		t.Errorf("open external backend %s for cleanup: %v", backendURL, err)
		return
	}

	keys := make(chan string, externalBackendCleanupWorkers*2)
	var deleted atomic.Int64
	var waitGroup sync.WaitGroup
	for range externalBackendCleanupWorkers {
		waitGroup.Add(1)
		go func() {
			defer waitGroup.Done()
			for key := range keys {
				if ctx.Err() != nil {
					return
				}
				if deleteErr := store.DeleteObject(ctx, "", key); deleteErr != nil {
					t.Errorf("delete external backend object %s: %v", key, deleteErr)
					if ctx.Err() != nil {
						return
					}
					continue
				}
				deleted.Add(1)
			}
		}()
	}

	var listFailed bool
	for entry, listErr := range store.ListObjects(ctx, "", "") {
		if listErr != nil {
			t.Errorf("list external backend %s for cleanup: %v", backendURL, listErr)
			listFailed = true
			break
		}
		select {
		case keys <- entry.Key:
		case <-ctx.Done():
			t.Errorf("cleanup external backend %s timed out while listing: %v", backendURL, ctx.Err())
			listFailed = true
		}
		if listFailed {
			break
		}
	}
	close(keys)
	waitGroup.Wait()
	if !listFailed {
		t.Logf("Cleaned up %d object(s) under %s", deleted.Load(), backendURL)
	}
}

func listVolumePacksFromStore(ctx context.Context, backendURL, volumeID string) (map[string]struct{}, error) {
	store, err := objectstore.Open(ctx, backendURL)
	if err != nil {
		return nil, fmt.Errorf("open external backend %s: %w", backendURL, err)
	}
	packs := make(map[string]struct{})
	for entry, listErr := range store.ListObjects(ctx, "", "packs/"+volumeID+"/") {
		if listErr != nil {
			return nil, fmt.Errorf("list packs/%s/: %w", volumeID, listErr)
		}
		if strings.HasSuffix(entry.Key, ".pack") {
			packs[entry.Key] = struct{}{}
		}
	}
	return packs, nil
}

func countObjectsInStore(ctx context.Context, backendURL string) (int, error) {
	store, err := objectstore.Open(ctx, backendURL)
	if err != nil {
		return 0, fmt.Errorf("open external backend %s: %w", backendURL, err)
	}
	count := 0
	for _, listErr := range store.ListObjects(ctx, "", "") {
		if listErr != nil {
			return 0, fmt.Errorf("list objects in %s: %w", backendURL, listErr)
		}
		count++
	}
	return count, nil
}

func applySecretInDefault(t *testing.T, secretName, dataKey string, payload []byte) {
	t.Helper()
	manifest := fmt.Sprintf(`apiVersion: v1
kind: Secret
metadata:
  name: %s
  namespace: default
type: Opaque
data:
  %s: %s
`, secretName, dataKey, base64.StdEncoding.EncodeToString(payload))
	command := exec.Command("kubectl", "apply", "-f", "-")
	command.Stdin = strings.NewReader(manifest)
	if output, err := command.CombinedOutput(); err != nil {
		t.Fatalf("apply Secret %s: %v (%s)", secretName, err, strings.TrimSpace(string(output)))
	}
}

func injectStatefulSetSecretMount(manifest, statefulSetName, containerName, volumeName, secretName, mountDirectory string, defaultMode int, environmentName, environmentValue string) (string, error) {
	var marshaledDocuments []string
	var foundStatefulSet, foundContainer bool
	for _, rawDocument := range splitYAMLDocuments(manifest) {
		var document map[string]any
		if err := yaml.Unmarshal([]byte(rawDocument), &document); err != nil {
			return "", fmt.Errorf("unmarshaling manifest document: %w", err)
		}
		if len(document) == 0 {
			continue
		}
		metadata, _ := document["metadata"].(map[string]any)
		if document["kind"] == "StatefulSet" && metadata["name"] == statefulSetName {
			foundStatefulSet = true
			spec, _ := document["spec"].(map[string]any)
			template, _ := spec["template"].(map[string]any)
			podSpec, ok := template["spec"].(map[string]any)
			if !ok {
				return "", fmt.Errorf("StatefulSet %q missing spec.template.spec", statefulSetName)
			}
			volumes, _ := podSpec["volumes"].([]any)
			podSpec["volumes"] = append(volumes, map[string]any{
				"name":   volumeName,
				"secret": map[string]any{"secretName": secretName, "defaultMode": defaultMode},
			})
			containers, err := podTemplateContainers(document)
			if err != nil {
				return "", fmt.Errorf("StatefulSet %q: %w", statefulSetName, err)
			}
			for _, item := range containers {
				container, ok := item.(map[string]any)
				if !ok || container["name"] != containerName {
					continue
				}
				foundContainer = true
				volumeMounts, _ := container["volumeMounts"].([]any)
				container["volumeMounts"] = append(volumeMounts, map[string]any{"name": volumeName, "mountPath": mountDirectory, "readOnly": true})
				environment, _ := container["env"].([]any)
				container["env"] = append(environment, map[string]any{"name": environmentName, "value": environmentValue})
				break
			}
		}
		marshaled, err := yaml.Marshal(document)
		if err != nil {
			return "", fmt.Errorf("marshaling manifest document: %w", err)
		}
		marshaledDocuments = append(marshaledDocuments, string(marshaled))
	}
	if !foundStatefulSet || !foundContainer {
		return "", fmt.Errorf("StatefulSet %q container %q not found in manifest", statefulSetName, containerName)
	}
	return strings.Join(marshaledDocuments, "---\n"), nil
}

func configureTortureExternalCredentials(t *testing.T, scheme, objectfsManifest, walManifest string) (string, string) {
	t.Helper()
	switch scheme {
	case "gs", "gcs":
		credentialsFile := strings.TrimSpace(os.Getenv(gcsCredentialsFileEnvironment))
		if credentialsFile == "" {
			credentialsFile = strings.TrimSpace(os.Getenv("GOOGLE_APPLICATION_CREDENTIALS"))
		}
		if credentialsFile == "" {
			return objectfsManifest, walManifest
		}
		credentialsPayload, err := os.ReadFile(credentialsFile)
		if err != nil {
			t.Fatalf("read GCS credentials file %q: %v", credentialsFile, err)
		}
		const secretName, mountDirectory = "objectfs-e2e-gcs-credentials", "/var/run/secrets/gcp"
		applySecretInDefault(t, secretName, "credentials.json", credentialsPayload)
		objectfsManifest, err = injectStatefulSetSecretMount(objectfsManifest, "objectfs-controller", "objectfs-controller", "gcp-credentials", secretName, mountDirectory, 0o600, "GOOGLE_APPLICATION_CREDENTIALS", mountDirectory+"/credentials.json")
		if err != nil {
			t.Fatalf("mount GCS credentials on objectfs-controller: %v", err)
		}
		walManifest, err = injectStatefulSetSecretMount(walManifest, "streamserver", "streamserver", "gcp-credentials", secretName, mountDirectory, 0o600, "GOOGLE_APPLICATION_CREDENTIALS", mountDirectory+"/credentials.json")
		if err != nil {
			t.Fatalf("mount GCS credentials on streamserver: %v", err)
		}
	case "s3":
		var awsEntries [][2]string
		for _, key := range []string{"AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN", "AWS_REGION", "AWS_ENDPOINT_URL"} {
			if value := os.Getenv(key); value != "" {
				awsEntries = append(awsEntries, [2]string{key, value})
			}
		}
		if len(awsEntries) > 0 {
			objectfsManifest = prependEnvBefore(objectfsManifest, "POD_NAMESPACE", awsEntries)
			walManifest = prependEnvBefore(walManifest, "POD_NAMESPACE", awsEntries)
		}
	}
	return objectfsManifest, walManifest
}

func configureTortureEncryption(t *testing.T, objectfsManifest string) string {
	t.Helper()
	if os.Getenv(encryptionEnabledEnvironment) != "1" {
		return objectfsManifest
	}
	var rawKey [aead.KeySize]byte
	if _, err := rand.Read(rawKey[:]); err != nil {
		t.Fatalf("generate encryption key: %v", err)
	}
	keyRingPayload, err := json.Marshal(map[string]any{
		"primary_key_id": "e2e-kek-1",
		"keys":           map[string]string{"e2e-kek-1": base64.StdEncoding.EncodeToString(rawKey[:])},
	})
	if err != nil {
		t.Fatalf("marshal encryption key ring: %v", err)
	}
	const secretName, mountDirectory = "objectfs-e2e-encryption-keys", "/etc/objectfs/encryption"
	applySecretInDefault(t, secretName, "keys.json", keyRingPayload)
	updatedManifest, err := injectStatefulSetSecretMount(objectfsManifest, "objectfs-controller", "objectfs-controller", "encryption-keys", secretName, mountDirectory, 0o600, "STORAGE_ENCRYPTION_KEY_FILE", mountDirectory+"/keys.json")
	if err != nil {
		t.Fatalf("mount encryption key ring on objectfs-controller: %v", err)
	}
	t.Logf("Enabled client-side AEAD encryption on objectfs-controller (%s/keys.json)", mountDirectory)
	return updatedManifest
}
