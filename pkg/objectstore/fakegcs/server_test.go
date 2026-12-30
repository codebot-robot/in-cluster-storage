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
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"cloud.google.com/go/storage"
	"google.golang.org/api/option"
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

func TestResumableUpload(t *testing.T) {
	ctx := t.Context()
	server := httptest.NewServer(New(WithBuckets("b")))
	t.Cleanup(server.Close)

	client, err := storage.NewClient(ctx, option.WithEndpoint(server.URL+"/storage/v1/"), option.WithHTTPClient(server.Client()), option.WithoutAuthentication())
	if err != nil {
		t.Fatalf("storage.NewClient: %v", err)
	}
	t.Cleanup(func() {
		if closeErr := client.Close(); closeErr != nil {
			t.Errorf("close client: %v", closeErr)
		}
	})

	for _, testCase := range []struct {
		name string
		size int
	}{
		{name: "exact-multiple", size: 512 * 1024},
		{name: "partial-final", size: 600 * 1024},
	} {
		payload := bytes.Repeat([]byte("0123456789abcdef"), testCase.size/16)
		writer := client.Bucket("b").Object(testCase.name).NewWriter(ctx)
		writer.ChunkSize = 256 * 1024
		if _, err := writer.Write(payload); err != nil {
			t.Fatalf("%s write: %v", testCase.name, err)
		}
		if err := writer.Close(); err != nil {
			t.Fatalf("%s close: %v", testCase.name, err)
		}

		reader, err := client.Bucket("b").Object(testCase.name).NewReader(ctx)
		if err != nil {
			t.Fatalf("%s NewReader: %v", testCase.name, err)
		}
		got, readErr := io.ReadAll(reader)
		if closeErr := reader.Close(); closeErr != nil {
			t.Errorf("%s close reader: %v", testCase.name, closeErr)
		}
		if readErr != nil || !bytes.Equal(got, payload) {
			t.Fatalf("%s readback mismatch (err=%v, len=%d, want=%d)", testCase.name, readErr, len(got), len(payload))
		}
	}
}

func TestResumableOutageRecovery(t *testing.T) {
	ctx := t.Context()
	server := httptest.NewServer(New(WithBuckets("b")))
	t.Cleanup(server.Close)

	doRequest := func(method, targetURL, contentRange, body string) (int, http.Header, string) {
		t.Helper()
		request, err := http.NewRequestWithContext(ctx, method, targetURL, strings.NewReader(body))
		if err != nil {
			t.Fatalf("NewRequest(%s %s): %v", method, targetURL, err)
		}
		if contentRange != "" {
			request.Header.Set("Content-Range", contentRange)
		}
		response, err := server.Client().Do(request)
		if err != nil {
			t.Fatalf("Do(%s %s): %v", method, targetURL, err)
		}
		payload, readErr := io.ReadAll(response.Body)
		if closeErr := response.Body.Close(); closeErr != nil {
			t.Errorf("close body: %v", closeErr)
		}
		if readErr != nil {
			t.Fatalf("ReadAll(%s %s): %v", method, targetURL, readErr)
		}
		return response.StatusCode, response.Header, string(payload)
	}

	outageURL := server.URL + "/_fakegcs/outage"
	if status, _, body := doRequest(http.MethodGet, outageURL, "", ""); status != http.StatusOK || body != "0s\n" {
		t.Fatalf("initial GET outage = %d %q, want 200 \"0s\\n\"", status, body)
	}
	if status, _, _ := doRequest(http.MethodPost, outageURL, "", ""); status != http.StatusBadRequest {
		t.Fatalf("POST outage without duration = %d, want 400", status)
	}

	status, headers, _ := doRequest(http.MethodPost, server.URL+"/upload/storage/v1/b/b/o?uploadType=resumable&name=pack", "", "")
	if status != http.StatusOK {
		t.Fatalf("resumable init status = %d, want 200", status)
	}
	uploadURL := headers.Get("Location")
	if uploadURL == "" {
		t.Fatalf("resumable init missing Location header")
	}

	if status, headers, _ := doRequest(http.MethodPut, uploadURL, "bytes */*", ""); status != http.StatusPermanentRedirect || headers.Get("Range") != "" {
		t.Fatalf("initial probe = %d Range=%q, want 308 without Range", status, headers.Get("Range"))
	}
	if status, headers, _ := doRequest(http.MethodPut, uploadURL, "bytes 0-3/*", "abcd"); status != http.StatusPermanentRedirect || headers.Get("Range") != "bytes=0-3" {
		t.Fatalf("chunk 1 = %d Range=%q, want 308 bytes=0-3", status, headers.Get("Range"))
	}

	// Enable outage and confirm both upload chunks and object reads fail with 503.
	if status, _, body := doRequest(http.MethodPost, outageURL+"?duration=1m", "", ""); status != http.StatusOK || body == "0s\n" {
		t.Fatalf("enable outage = %d %q, want 200 non-zero", status, body)
	}
	if status, _, _ := doRequest(http.MethodPut, uploadURL, "bytes 4-7/8", "efgh"); status != http.StatusServiceUnavailable {
		t.Fatalf("chunk 2 during outage = %d, want 503", status)
	}
	if status, _, _ := doRequest(http.MethodGet, server.URL+"/b/pack", "", ""); status != http.StatusServiceUnavailable {
		t.Fatalf("GET during outage = %d, want 503", status)
	}

	// Clear outage, probe with bytes */* and bytes */8, then resume and verify finalized state.
	if status, _, body := doRequest(http.MethodPost, outageURL+"?duration=0s", "", ""); status != http.StatusOK || body != "0s\n" {
		t.Fatalf("clear outage = %d %q, want 200 \"0s\\n\"", status, body)
	}
	for _, probe := range []string{"bytes */*", "bytes */8"} {
		if status, headers, _ := doRequest(http.MethodPut, uploadURL, probe, ""); status != http.StatusPermanentRedirect || headers.Get("Range") != "bytes=0-3" {
			t.Fatalf("probe %q = %d Range=%q, want 308 bytes=0-3", probe, status, headers.Get("Range"))
		}
	}
	if status, _, _ := doRequest(http.MethodPut, uploadURL, "bytes 4-7/8", "efgh"); status != http.StatusOK {
		t.Fatalf("resumed chunk 2 = %d, want 200", status)
	}
	if status, _, _ := doRequest(http.MethodPut, uploadURL, "bytes */*", ""); status != http.StatusOK {
		t.Fatalf("post-finalize probe = %d, want 200", status)
	}
	if status, _, body := doRequest(http.MethodGet, server.URL+"/b/pack", "", ""); status != http.StatusOK || body != "abcdefgh" {
		t.Fatalf("GET finalized pack = %d %q, want 200 \"abcdefgh\"", status, body)
	}
}
