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

package fakegcs

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestLatency(t *testing.T) {
	const baseLatency = 40 * time.Millisecond
	server := httptest.NewServer(New(WithBuckets("b"), WithLatency(baseLatency, 10*time.Millisecond)))
	t.Cleanup(server.Close)

	start := time.Now()
	upload, err := http.NewRequestWithContext(t.Context(), http.MethodPost, server.URL+"/upload/storage/v1/b/b/o?uploadType=media&name=k", strings.NewReader("data"))
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	response, err := http.DefaultClient.Do(upload)
	if err != nil {
		t.Fatalf("upload: %v", err)
	}
	if closeErr := response.Body.Close(); closeErr != nil {
		t.Errorf("close body: %v", closeErr)
	}
	if elapsed := time.Since(start); response.StatusCode != http.StatusOK || elapsed < baseLatency {
		t.Fatalf("upload status=%d elapsed=%v, want 200 and >= %v", response.StatusCode, elapsed, baseLatency)
	}

	slowHandler := New(WithBuckets("b"), WithLatency(5*time.Second, 0))
	slowServer := httptest.NewServer(slowHandler)
	t.Cleanup(slowServer.Close)

	cancelCtx, cancel := context.WithTimeout(t.Context(), 30*time.Millisecond)
	defer cancel()
	canceledUpload, err := http.NewRequestWithContext(cancelCtx, http.MethodPost, slowServer.URL+"/upload/storage/v1/b/b/o?uploadType=media&name=canceled", strings.NewReader("nope"))
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	cancelStart := time.Now()
	if canceledResponse, err := http.DefaultClient.Do(canceledUpload); err == nil {
		if closeErr := canceledResponse.Body.Close(); closeErr != nil {
			t.Errorf("close body: %v", closeErr)
		}
		t.Fatal("canceled upload succeeded, want error")
	}
	if elapsed := time.Since(cancelStart); elapsed > time.Second {
		t.Fatalf("canceled upload elapsed = %v, want prompt abort", elapsed)
	}
	slowServer.Close()
	if len(slowHandler.buckets["b"]) != 0 {
		t.Fatalf("canceled upload stored %d objects, want 0", len(slowHandler.buckets["b"]))
	}
}
