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
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestLatency(t *testing.T) {
	ctx := t.Context()
	const base = 30 * time.Millisecond
	delayedServer := httptest.NewServer(New(WithBuckets("b"), WithLatency(base, 15*time.Millisecond)))
	t.Cleanup(delayedServer.Close)

	for _, step := range []struct{ method, path, body string }{
		{http.MethodPost, "/upload/storage/v1/b/b/o?uploadType=media&name=k", "data"},
		{http.MethodGet, "/b/k", ""},
	} {
		var body io.Reader
		if step.body != "" {
			body = strings.NewReader(step.body)
		}
		request, err := http.NewRequestWithContext(ctx, step.method, delayedServer.URL+step.path, body)
		if err != nil {
			t.Fatalf("NewRequest(%s): %v", step.method, err)
		}
		start := time.Now()
		response, err := http.DefaultClient.Do(request)
		if err != nil {
			t.Fatalf("%s %s: %v", step.method, step.path, err)
		}
		if closeErr := response.Body.Close(); closeErr != nil {
			t.Errorf("close body: %v", closeErr)
		}
		if response.StatusCode != http.StatusOK {
			t.Fatalf("%s status = %d, want 200", step.method, response.StatusCode)
		}
		if elapsed := time.Since(start); elapsed < base {
			t.Errorf("%s elapsed %v, want >= %v", step.method, elapsed, base)
		}
	}

	// Cancelled GET and upload requests must abort promptly without storing the object or blocking server.Close.
	handler := New(WithBuckets("b"), WithLatency(5*time.Second, 0))
	server := httptest.NewServer(handler)
	for _, step := range []struct{ method, path, body string }{
		{http.MethodGet, "/b/missing", ""},
		{http.MethodPost, "/upload/storage/v1/b/b/o?uploadType=media&name=cancelled", "aborted"},
	} {
		requestCtx, cancel := context.WithTimeout(ctx, 30*time.Millisecond)
		var body io.Reader
		if step.body != "" {
			body = strings.NewReader(step.body)
		}
		request, err := http.NewRequestWithContext(requestCtx, step.method, server.URL+step.path, body)
		if err != nil {
			cancel()
			t.Fatalf("NewRequest(%s): %v", step.method, err)
		}
		start := time.Now()
		response, err := http.DefaultClient.Do(request)
		cancel()
		if err == nil {
			if closeErr := response.Body.Close(); closeErr != nil {
				t.Errorf("close body: %v", closeErr)
			}
			t.Fatalf("%s with short timeout succeeded, want DeadlineExceeded", step.method)
		}
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("%s error = %v, want context.DeadlineExceeded", step.method, err)
		}
		if elapsed := time.Since(start); elapsed >= time.Second {
			t.Errorf("%s cancellation elapsed %v, want < 1s", step.method, elapsed)
		}
	}
	closeStart := time.Now()
	server.Close()
	if elapsed := time.Since(closeStart); elapsed >= time.Second {
		t.Errorf("server.Close blocked for %v after cancelled requests, want < 1s", elapsed)
	}
	handler.mu.RLock()
	_, stored := handler.buckets["b"]["cancelled"]
	handler.mu.RUnlock()
	if stored {
		t.Errorf("cancelled upload stored object in bucket")
	}
}
