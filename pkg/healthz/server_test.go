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

package healthz

import (
	"errors"
	"io"
	"net/http"
	"testing"
)

func getStatus(t *testing.T, url string) int {
	t.Helper()
	response, err := http.Get(url)
	if err != nil {
		t.Fatalf("GET %s failed: %v", url, err)
	}
	defer func() {
		if closeErr := response.Body.Close(); closeErr != nil {
			t.Errorf("closing response body for %s: %v", url, closeErr)
		}
	}()
	if _, err := io.Copy(io.Discard, response.Body); err != nil {
		t.Fatalf("reading response body for %s: %v", url, err)
	}
	return response.StatusCode
}

func TestServerHealthzAndReadyz(t *testing.T) {
	ctx := t.Context()

	disabled, err := Start(ctx, "")
	if err != nil || disabled != nil {
		t.Fatalf("Start with empty address = (%v, %v), want (nil, nil)", disabled, err)
	}
	disabled.SetReady(true)
	disabled.SetLiveCheck(func() error { return errors.New("ignored") })
	if err := disabled.Close(ctx); err != nil {
		t.Fatalf("Close on nil Server = %v, want nil", err)
	}

	server, err := Start(ctx, "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer func() {
		if closeErr := server.Close(ctx); closeErr != nil {
			t.Errorf("Close failed: %v", closeErr)
		}
	}()

	base := "http://" + server.Address()

	// Before listeners are up: /healthz is alive, /readyz is not ready.
	if status := getStatus(t, base+"/healthz"); status != http.StatusOK {
		t.Fatalf("/healthz before ready = %d, want %d", status, http.StatusOK)
	}
	if status := getStatus(t, base+"/readyz"); status != http.StatusServiceUnavailable {
		t.Fatalf("/readyz before ready = %d, want %d", status, http.StatusServiceUnavailable)
	}

	// After listeners are up: both /healthz and /readyz return 200.
	server.SetReady(true)
	if status := getStatus(t, base+"/readyz"); status != http.StatusOK {
		t.Fatalf("/readyz after ready = %d, want %d", status, http.StatusOK)
	}
	if status := getStatus(t, base+"/healthz"); status != http.StatusOK {
		t.Fatalf("/healthz after ready = %d, want %d", status, http.StatusOK)
	}

	// Failed liveness check fails both /healthz and /readyz.
	server.SetLiveCheck(func() error { return errors.New("loop exited") })
	if status := getStatus(t, base+"/healthz"); status != http.StatusInternalServerError {
		t.Fatalf("/healthz with failed liveCheck = %d, want %d", status, http.StatusInternalServerError)
	}
	if status := getStatus(t, base+"/readyz"); status != http.StatusServiceUnavailable {
		t.Fatalf("/readyz with failed liveCheck = %d, want %d", status, http.StatusServiceUnavailable)
	}

	// Clearing liveness check and marking not ready (shutdown): /healthz 200, /readyz 503.
	server.SetLiveCheck(nil)
	server.SetReady(false)
	if status := getStatus(t, base+"/healthz"); status != http.StatusOK {
		t.Fatalf("/healthz during shutdown = %d, want %d", status, http.StatusOK)
	}
	if status := getStatus(t, base+"/readyz"); status != http.StatusServiceUnavailable {
		t.Fatalf("/readyz during shutdown = %d, want %d", status, http.StatusServiceUnavailable)
	}
}
