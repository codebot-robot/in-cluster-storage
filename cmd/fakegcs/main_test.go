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

package main

import (
	"bytes"
	"context"
	"net/http"
	"testing"

	"github.com/gke-labs/in-cluster-storage/pkg/errutil"
	"github.com/gke-labs/in-cluster-storage/pkg/objectfs/blob"
	"github.com/gke-labs/in-cluster-storage/pkg/objectstore/gcsstorage"
)

func TestFakeGCSServer(t *testing.T) {
	ctx := t.Context()
	requireOK := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	for _, bad := range [][]string{{"--latency=-1ms"}, {"--latency-jitter=-1ms"}, {"--max-page-size=0"}} {
		if err := run(ctx, bad, nil); err == nil {
			t.Errorf("run(%v) succeeded, want error", bad)
		}
	}
	runCtx, cancel := context.WithCancel(ctx)
	t.Cleanup(cancel)
	endpoints, done := make(chan string, 1), make(chan error, 1)
	go func() {
		done <- run(runCtx, []string{"--listen=127.0.0.1:0", "--buckets=test-bucket, second", "--latency=5ms", "--latency-jitter=2ms", "--max-page-size=1"}, func(endpoint string) { endpoints <- endpoint })
		close(endpoints)
	}()
	endpoint := <-endpoints
	if endpoint == "" {
		t.Fatalf("server failed to start: %v", <-done)
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint+"/healthz", nil)
	requireOK(err)
	response, err := http.DefaultClient.Do(request)
	requireOK(err)
	errutil.CloseAndLog(response.Body, "healthz body")
	if response.StatusCode != http.StatusOK {
		t.Fatalf("GET /healthz status = %d, want 200", response.StatusCode)
	}
	t.Setenv("STORAGE_EMULATOR_HOST", endpoint)
	backend, err := gcsstorage.New(ctx, gcsstorage.Config{Bucket: "test-bucket"})
	requireOK(err)
	for _, key := range []string{"a", "b"} {
		_, err := backend.PutObject(ctx, "vol", key, blob.NewByteStreamFromBytes([]byte("data-"+key)))
		requireOK(err)
	}
	var buffer bytes.Buffer
	if _, err := backend.GetObject(ctx, "vol", "a", 0, 0, &buffer); err != nil || buffer.String() != "data-a" {
		t.Fatalf("GetObject(a) = (%q, %v)", buffer.String(), err)
	}
	listed := 0
	for _, listErr := range backend.ListObjects(ctx, "vol", "") {
		requireOK(listErr)
		listed++
	}
	if listed != 2 {
		t.Fatalf("ListObjects returned %d, want 2", listed)
	}
	cancel()
	requireOK(<-done)
}
