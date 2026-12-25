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

package gcsstorage

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"cloud.google.com/go/storage"
	"github.com/gke-labs/in-cluster-storage/pkg/errutil"
	"github.com/gke-labs/in-cluster-storage/pkg/objectfs/blob"
	"github.com/gke-labs/in-cluster-storage/pkg/objectstore/fakegcs"
	"github.com/gke-labs/in-cluster-storage/pkg/objectstore/internal/storeerrors"
	"google.golang.org/api/googleapi"
	"google.golang.org/api/option"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type stubTimeoutError struct{}

func (stubTimeoutError) Error() string { return "i/o timeout" }
func (stubTimeoutError) Timeout() bool { return true }

func TestClassifyError(t *testing.T) {
	cancelledCtx, cancel := context.WithCancel(t.Context())
	cancel()

	expiredCtx, expireCancel := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
	defer expireCancel()

	cases := []struct {
		name            string
		ctx             context.Context
		err             error
		wantUnavailable bool
	}{
		{
			name:            "googleapi 500 internal error",
			err:             &googleapi.Error{Code: http.StatusInternalServerError, Message: "backendError"},
			wantUnavailable: true,
		},
		{
			name:            "googleapi 502 bad gateway",
			err:             &googleapi.Error{Code: http.StatusBadGateway, Message: "bad gateway"},
			wantUnavailable: true,
		},
		{
			name:            "googleapi 503 service unavailable",
			err:             &googleapi.Error{Code: http.StatusServiceUnavailable, Message: "service unavailable"},
			wantUnavailable: true,
		},
		{
			name:            "googleapi 504 gateway timeout",
			err:             &googleapi.Error{Code: http.StatusGatewayTimeout, Message: "gateway timeout"},
			wantUnavailable: true,
		},
		{
			name:            "googleapi 429 too many requests",
			err:             &googleapi.Error{Code: http.StatusTooManyRequests, Message: "rate limit exceeded"},
			wantUnavailable: true,
		},
		{
			name:            "googleapi 408 request timeout",
			err:             &googleapi.Error{Code: http.StatusRequestTimeout, Message: "request timeout"},
			wantUnavailable: true,
		},
		{
			name: "googleapi 403 rateLimitExceeded throttling reason",
			err: &googleapi.Error{
				Code:   http.StatusForbidden,
				Errors: []googleapi.ErrorItem{{Reason: "rateLimitExceeded"}},
			},
			wantUnavailable: true,
		},
		{
			name:            "grpc unavailable",
			err:             status.Error(codes.Unavailable, "transport closing"),
			wantUnavailable: true,
		},
		{
			name:            "grpc resource exhausted throttling",
			err:             status.Error(codes.ResourceExhausted, "quota exceeded"),
			wantUnavailable: true,
		},
		{
			name:            "grpc internal",
			err:             status.Error(codes.Internal, "internal error"),
			wantUnavailable: true,
		},
		{
			name:            "grpc server deadline exceeded with live context",
			err:             status.Error(codes.DeadlineExceeded, "backend timed out"),
			wantUnavailable: true,
		},
		{
			name:            "connection refused",
			err:             &net.OpError{Op: "dial", Net: "tcp", Err: &os.SyscallError{Syscall: "connect", Err: syscall.ECONNREFUSED}},
			wantUnavailable: true,
		},
		{
			name:            "connection reset",
			err:             &net.OpError{Op: "read", Net: "tcp", Err: &os.SyscallError{Syscall: "read", Err: syscall.ECONNRESET}},
			wantUnavailable: true,
		},
		{
			name:            "dns failure",
			err:             &net.DNSError{Err: "no such host", Name: "storage.googleapis.com", IsNotFound: true},
			wantUnavailable: true,
		},
		{
			name:            "transport timeout",
			err:             &url.Error{Op: "Get", URL: "https://storage.googleapis.com/b/k", Err: stubTimeoutError{}},
			wantUnavailable: true,
		},
		{
			name:            "unexpected EOF mid-stream",
			err:             io.ErrUnexpectedEOF,
			wantUnavailable: true,
		},
		{
			name:            "storage object not exist",
			err:             storage.ErrObjectNotExist,
			wantUnavailable: false,
		},
		{
			name:            "googleapi 404 not found",
			err:             &googleapi.Error{Code: http.StatusNotFound, Message: "No such object"},
			wantUnavailable: false,
		},
		{
			name:            "googleapi 401 unauthenticated",
			err:             &googleapi.Error{Code: http.StatusUnauthorized, Message: "Invalid Credentials"},
			wantUnavailable: false,
		},
		{
			name: "googleapi 403 permission denied",
			err: &googleapi.Error{
				Code:   http.StatusForbidden,
				Errors: []googleapi.ErrorItem{{Reason: "forbidden"}},
			},
			wantUnavailable: false,
		},
		{
			name:            "googleapi 400 invalid request",
			err:             &googleapi.Error{Code: http.StatusBadRequest, Message: "Invalid argument"},
			wantUnavailable: false,
		},
		{
			name:            "grpc permission denied",
			err:             status.Error(codes.PermissionDenied, "permission denied"),
			wantUnavailable: false,
		},
		{
			name:            "grpc not found",
			err:             status.Error(codes.NotFound, "object not found"),
			wantUnavailable: false,
		},
		{
			name:            "grpc invalid argument",
			err:             status.Error(codes.InvalidArgument, "invalid bucket"),
			wantUnavailable: false,
		},
		{
			name:            "cancelled caller context",
			ctx:             cancelledCtx,
			err:             context.Canceled,
			wantUnavailable: false,
		},
		{
			name:            "expired caller context with grpc deadline exceeded",
			ctx:             expiredCtx,
			err:             status.Error(codes.DeadlineExceeded, "context deadline exceeded"),
			wantUnavailable: false,
		},
		{
			name:            "context deadline exceeded error with live context",
			err:             context.DeadlineExceeded,
			wantUnavailable: false,
		},
	}

	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			ctx := testCase.ctx
			if ctx == nil {
				ctx = t.Context()
			}
			classified := classifyError(ctx, testCase.err)
			if got := errors.Is(classified, storeerrors.ErrUnavailable); got != testCase.wantUnavailable {
				t.Fatalf("errors.Is(classified, ErrUnavailable) = %v, want %v (err=%v)", got, testCase.wantUnavailable, classified)
			}
			if !errors.Is(classified, testCase.err) {
				t.Fatalf("original error lost from chain: classified=%v original=%v", classified, testCase.err)
			}
		})
	}
}

func TestNewHTTP1TransportDoesNotNegotiateHTTP2(t *testing.T) {
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		writer.WriteHeader(http.StatusOK)
	}))
	server.EnableHTTP2 = true
	server.StartTLS()
	defer server.Close()

	transport := newHTTP1Transport()
	defer transport.CloseIdleConnections()
	certificatePool := x509.NewCertPool()
	certificatePool.AddCert(server.Certificate())
	if transport.TLSClientConfig == nil {
		transport.TLSClientConfig = &tls.Config{}
	}
	transport.TLSClientConfig.RootCAs = certificatePool

	client := &http.Client{Transport: transport}
	response, err := client.Get(server.URL)
	if err != nil {
		t.Fatalf("HTTP/1.1 request to HTTP/2-capable TLS server failed: %v", err)
	}
	defer errutil.CloseAndLog(response.Body, "test response body")

	if response.StatusCode != http.StatusOK {
		t.Fatalf("response.StatusCode = %d, want %d", response.StatusCode, http.StatusOK)
	}
	if response.ProtoMajor != 1 {
		t.Fatalf("response.ProtoMajor = %d, want 1", response.ProtoMajor)
	}
}

func TestGetObjectRangedPastEOFReturnsEmpty(t *testing.T) {
	var mu sync.Mutex
	var seenRange string
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		mu.Lock()
		seenRange = request.Header.Get("Range")
		mu.Unlock()
		writer.WriteHeader(http.StatusRequestedRangeNotSatisfiable)
	}))
	defer server.Close()

	client, err := storage.NewClient(t.Context(), option.WithEndpoint(server.URL), option.WithHTTPClient(server.Client()))
	if err != nil {
		t.Fatalf("create storage client: %v", err)
	}
	defer errutil.CloseAndLog(client, "test storage client")

	backend := &Backend{
		client: client,
		bucket: "test-bucket",
	}

	var buffer bytes.Buffer
	version, err := backend.GetObject(t.Context(), "", "conformance/range.txt", 100, 10, &buffer)
	if err != nil {
		t.Fatalf("GetObject past EOF returned error: %v", err)
	}
	mu.Lock()
	gotRange := seenRange
	mu.Unlock()
	if gotRange != "bytes=100-109" {
		t.Fatalf("Range header = %q, want %q", gotRange, "bytes=100-109")
	}
	if buffer.Len() != 0 {
		t.Fatalf("GetObject past EOF wrote %d bytes, want 0", buffer.Len())
	}
	if version.SHA256 != "" || version.ChangeTag != "" {
		t.Fatalf("GetObject past EOF version = %+v, want zero ObjectVersion", version)
	}
}

func TestRetryTransientErrors(t *testing.T) {
	const bucket = "test-bucket"
	delegate := fakegcs.New(fakegcs.WithBuckets(bucket))

	var deleteFailuresLeft atomic.Int32
	var deleteAttempts atomic.Int32
	var deleteDelay atomic.Int64
	var uploadFailuresLeft atomic.Int32
	var uploadAttempts atomic.Int32

	writeBackendError := func(writer http.ResponseWriter, request *http.Request) {
		writer.Header().Set("Content-Type", "application/json")
		writer.WriteHeader(http.StatusServiceUnavailable)
		if _, err := io.WriteString(writer, `{"error":{"code":503,"message":"We encountered an internal error. Please try again."}}`); err != nil && request.Context().Err() == nil {
			t.Errorf("write error response: %v", err)
		}
	}

	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		switch request.Method {
		case http.MethodDelete:
			deleteAttempts.Add(1)
			if delay := time.Duration(deleteDelay.Load()); delay > 0 {
				select {
				case <-time.After(delay):
				case <-request.Context().Done():
					return
				}
			}
			if deleteFailuresLeft.Add(-1) >= 0 {
				writeBackendError(writer, request)
				return
			}
		case http.MethodPost:
			uploadAttempts.Add(1)
			if uploadFailuresLeft.Add(-1) >= 0 {
				writeBackendError(writer, request)
				return
			}
		}
		delegate.ServeHTTP(writer, request)
	}))
	defer server.Close()

	t.Setenv("STORAGE_EMULATOR_HOST", server.URL)
	backend, err := New(t.Context(), Config{Bucket: bucket})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer errutil.CloseAndLog(backend.client, "test storage client")

	t.Run("DeleteObjectRetriesTransient503", func(t *testing.T) {
		if _, err := backend.PutObject(t.Context(), "vol", "delete-me", blob.NewByteStreamFromBytes([]byte("data"))); err != nil {
			t.Fatalf("PutObject setup: %v", err)
		}
		deleteAttempts.Store(0)
		deleteDelay.Store(0)
		deleteFailuresLeft.Store(1)

		if err := backend.DeleteObject(t.Context(), "vol", "delete-me"); err != nil {
			t.Fatalf("DeleteObject after transient 503 failed: %v", err)
		}
		if got := deleteAttempts.Load(); got != 2 {
			t.Fatalf("delete attempts = %d, want 2", got)
		}
		var buffer bytes.Buffer
		if _, err := backend.GetObject(t.Context(), "vol", "delete-me", 0, 0, &buffer); !errors.Is(err, storeerrors.ErrNotFound) {
			t.Fatalf("GetObject after DeleteObject = %v, want ErrNotFound", err)
		}
	})

	t.Run("PutObjectRetriesTransient503", func(t *testing.T) {
		uploadAttempts.Store(0)
		uploadFailuresLeft.Store(1)

		if _, err := backend.PutObject(t.Context(), "vol", "put-me", blob.NewByteStreamFromBytes([]byte("payload"))); err != nil {
			t.Fatalf("PutObject after transient 503 failed: %v", err)
		}
		if got := uploadAttempts.Load(); got != 2 {
			t.Fatalf("upload attempts = %d, want 2", got)
		}
		var buffer bytes.Buffer
		if _, err := backend.GetObject(t.Context(), "vol", "put-me", 0, 0, &buffer); err != nil {
			t.Fatalf("GetObject after PutObject retry failed: %v", err)
		}
		if buffer.String() != "payload" {
			t.Fatalf("GetObject body = %q, want %q", buffer.String(), "payload")
		}
	})

	t.Run("PermanentOutageReturnsUnavailable", func(t *testing.T) {
		deleteAttempts.Store(0)
		deleteDelay.Store(0)
		deleteFailuresLeft.Store(maxRetryAttempts + 5)

		err := backend.DeleteObject(t.Context(), "vol", "outage")
		if !errors.Is(err, storeerrors.ErrUnavailable) {
			t.Fatalf("DeleteObject during outage = %v, want ErrUnavailable", err)
		}
		if got := deleteAttempts.Load(); got != maxRetryAttempts {
			t.Fatalf("delete attempts = %d, want %d", got, maxRetryAttempts)
		}
	})

	t.Run("CancelledContextStopsRetryingPromptly", func(t *testing.T) {
		deleteAttempts.Store(0)
		deleteDelay.Store(int64(30 * time.Millisecond))
		deleteFailuresLeft.Store(maxRetryAttempts + 5)
		defer deleteDelay.Store(0)

		ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
		defer cancel()

		start := time.Now()
		err := backend.DeleteObject(ctx, "vol", "cancelled")
		elapsed := time.Since(start)

		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("DeleteObject with expired context = %v, want context.DeadlineExceeded", err)
		}
		if errors.Is(err, storeerrors.ErrUnavailable) {
			t.Fatalf("DeleteObject with expired context must not return ErrUnavailable: %v", err)
		}
		if elapsed >= time.Second {
			t.Fatalf("DeleteObject with expired context took %v, want < 1s", elapsed)
		}
		if got := deleteAttempts.Load(); got >= maxRetryAttempts {
			t.Fatalf("delete attempts = %d, want < %d", got, maxRetryAttempts)
		}
	})
}
