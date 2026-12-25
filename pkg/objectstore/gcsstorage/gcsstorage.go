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
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"iter"
	"net/http"
	"os"
	"strings"
	"time"

	"cloud.google.com/go/auth/credentials"
	"cloud.google.com/go/auth/httptransport"
	"cloud.google.com/go/storage"
	"github.com/gke-labs/in-cluster-storage/pkg/errutil"
	"github.com/gke-labs/in-cluster-storage/pkg/objectfs/blob"
	"github.com/gke-labs/in-cluster-storage/pkg/objectstore/internal/storeerrors"
	"github.com/googleapis/gax-go/v2"
	"google.golang.org/api/googleapi"
	"google.golang.org/api/iterator"
	"google.golang.org/api/option"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	// HTTP/1.1 connection pool limits per host for Cloud Storage requests.
	// Blob index refresh and stream server start-up each issue up to 16
	// concurrent requests; 100 leaves headroom for concurrent foreground
	// operations while bounding total open sockets per host.
	maxIdleConnectionsPerHost = 100
	maxConnectionsPerHost     = 100

	// Bounded retry policy for transient GCS errors (503, 429, 500, transport
	// resets). RetryAlways covers unconditional DeleteObject and PutObject
	// calls, while maxRetryAttempts ensures persistent outages surface
	// storeerrors.ErrUnavailable promptly instead of retrying indefinitely.
	maxRetryAttempts  = 5
	retryInitialDelay = 200 * time.Millisecond
	retryMaxDelay     = 5 * time.Second
	retryMultiplier   = 2.0
)

var (
	// ErrNotSupported is returned when an operation is not supported by the backend.
	ErrNotSupported = errors.New("operation not supported by backend")
)

// Config holds configuration options for initializing a GCS backend.
type Config struct {
	Bucket string
	Prefix string
}

// Backend is a Google Cloud Storage implementation of ObjectStorageBackend.
type Backend struct {
	client *storage.Client
	bucket string
	prefix string
}

func newHTTP1Transport() *http.Transport {
	var transport *http.Transport
	if defaultTransport, ok := http.DefaultTransport.(*http.Transport); ok {
		transport = defaultTransport.Clone()
	} else {
		transport = &http.Transport{
			Proxy: http.ProxyFromEnvironment,
		}
	}
	var protocols http.Protocols
	protocols.SetHTTP1(true)
	transport.Protocols = &protocols
	transport.ForceAttemptHTTP2 = false
	if transport.TLSClientConfig != nil {
		transport.TLSClientConfig.NextProtos = nil
	}
	transport.TLSNextProto = make(map[string]func(string, *tls.Conn) http.RoundTripper)
	transport.MaxIdleConns = maxIdleConnectionsPerHost
	transport.MaxIdleConnsPerHost = maxIdleConnectionsPerHost
	transport.MaxConnsPerHost = maxConnectionsPerHost
	return transport
}

// New creates a new GCS backend with the provided configuration.
func New(ctx context.Context, cfg Config) (*Backend, error) {
	if cfg.Bucket == "" {
		return nil, errors.New("gcs bucket must be specified")
	}
	transportOptions := &httptransport.Options{
		BaseRoundTripper: newHTTP1Transport(),
	}
	if os.Getenv("STORAGE_EMULATOR_HOST") != "" {
		transportOptions.DisableAuthentication = true
	} else {
		transportOptions.DetectOpts = &credentials.DetectOptions{
			Scopes: []string{storage.ScopeFullControl},
		}
	}
	httpClient, err := httptransport.NewClient(transportOptions)
	if err != nil {
		return nil, fmt.Errorf("failed to create GCS HTTP client: %w", err)
	}
	client, err := storage.NewClient(ctx, option.WithHTTPClient(httpClient))
	if err != nil {
		return nil, fmt.Errorf("failed to create GCS client: %w", err)
	}
	client.SetRetry(
		storage.WithPolicy(storage.RetryAlways),
		storage.WithMaxAttempts(maxRetryAttempts),
		storage.WithBackoff(gax.Backoff{
			Initial:    retryInitialDelay,
			Max:        retryMaxDelay,
			Multiplier: retryMultiplier,
		}),
	)
	return &Backend{
		client: client,
		bucket: cfg.Bucket,
		prefix: strings.Trim(cfg.Prefix, "/"),
	}, nil
}

func storageKey(volumeID, key string) string {
	if volumeID == "" || strings.HasPrefix(key, "volumes/") || strings.HasPrefix(key, "blobs/") {
		return key
	}
	return fmt.Sprintf("%s/%s", volumeID, key)
}

func (b *Backend) fullKey(volumeID, key string) string {
	k := storageKey(volumeID, key)
	if b.prefix == "" {
		return k
	}
	return fmt.Sprintf("%s/%s", b.prefix, k)
}

func (b *Backend) relativeKey(fullKey string) string {
	if b.prefix == "" {
		return fullKey
	}
	return strings.TrimPrefix(strings.TrimPrefix(fullKey, b.prefix), "/")
}

func (b *Backend) PutObject(ctx context.Context, volumeID, key string, stream blob.ByteStream) (blob.ObjectVersion, error) {
	if err := stream.Rewind(); err != nil {
		return blob.ObjectVersion{}, fmt.Errorf("failed to rewind stream: %w", err)
	}

	gcsKey := b.fullKey(volumeID, key)
	obj := b.client.Bucket(b.bucket).Object(gcsKey)
	w := obj.NewWriter(ctx)

	hasher := sha256.New()
	if _, err := io.Copy(io.MultiWriter(w, hasher), stream); err != nil {
		errutil.CloseAndLog(w, "gcs writer")
		return blob.ObjectVersion{}, fmt.Errorf("failed to write gcs object %s: %w", gcsKey, classifyError(ctx, err))
	}
	if err := w.Close(); err != nil {
		return blob.ObjectVersion{}, fmt.Errorf("failed to close gcs writer %s: %w", gcsKey, classifyError(ctx, err))
	}

	var changeTag string
	if attributes := w.Attrs(); attributes != nil && attributes.Generation != 0 {
		changeTag = fmt.Sprintf("%d", attributes.Generation)
	}
	return blob.ObjectVersion{
		SHA256:    hex.EncodeToString(hasher.Sum(nil)),
		ChangeTag: changeTag,
	}, nil
}

func (b *Backend) GetObject(ctx context.Context, volumeID, key string, offset, length int64, w io.Writer) (blob.ObjectVersion, error) {
	gcsKey := b.fullKey(volumeID, key)
	obj := b.client.Bucket(b.bucket).Object(gcsKey)

	ranged := offset > 0 || length > 0
	var r *storage.Reader
	var err error
	if ranged {
		readLen := length
		if readLen <= 0 {
			readLen = -1
		}
		r, err = obj.NewRangeReader(ctx, offset, readLen)
	} else {
		r, err = obj.NewReader(ctx)
	}

	if err != nil {
		if errors.Is(err, storage.ErrObjectNotExist) {
			return blob.ObjectVersion{}, fmt.Errorf("object %s not found in volume %s: %w: %w", key, volumeID, storeerrors.ErrNotFound, err)
		}
		if ranged {
			var apiError *googleapi.Error
			if errors.As(err, &apiError) && apiError.Code == http.StatusRequestedRangeNotSatisfiable {
				return blob.ObjectVersion{}, nil
			}
		}
		return blob.ObjectVersion{}, fmt.Errorf("failed to get gcs object %s: %w", gcsKey, classifyError(ctx, err))
	}
	defer errutil.CloseAndLog(r, "gcs reader")

	var version blob.ObjectVersion
	if r.Attrs.Generation != 0 {
		version.ChangeTag = fmt.Sprintf("%d", r.Attrs.Generation)
	}
	if ranged {
		if _, err := io.Copy(w, r); err != nil {
			return blob.ObjectVersion{}, fmt.Errorf("failed to stream gcs object %s: %w", gcsKey, classifyError(ctx, err))
		}
		return version, nil
	}
	hasher := sha256.New()
	if _, err := io.Copy(io.MultiWriter(w, hasher), r); err != nil {
		return blob.ObjectVersion{}, fmt.Errorf("failed to stream gcs object %s: %w", gcsKey, classifyError(ctx, err))
	}
	version.SHA256 = hex.EncodeToString(hasher.Sum(nil))
	return version, nil
}

func (b *Backend) DeleteObject(ctx context.Context, volumeID, key string) error {
	gcsKey := b.fullKey(volumeID, key)
	err := b.client.Bucket(b.bucket).Object(gcsKey).Delete(ctx)
	if err != nil && !errors.Is(err, storage.ErrObjectNotExist) {
		return fmt.Errorf("failed to delete gcs object %s: %w", gcsKey, classifyError(ctx, err))
	}
	return nil
}

func (b *Backend) GetRedirectURL(ctx context.Context, volumeID, key string) (string, error) {
	gcsKey := b.fullKey(volumeID, key)
	opts := &storage.SignedURLOptions{
		Scheme:  storage.SigningSchemeV4,
		Method:  "GET",
		Expires: time.Now().Add(15 * time.Minute),
	}
	url, err := b.client.Bucket(b.bucket).SignedURL(gcsKey, opts)
	if err != nil {
		return "", ErrNotSupported
	}
	return url, nil
}

func (backend *Backend) ListObjects(ctx context.Context, volumeID, prefix string) iter.Seq2[blob.ObjectEntry, error] {
	return func(yield func(blob.ObjectEntry, error) bool) {
		fullPrefix := backend.fullKey(volumeID, prefix)
		query := &storage.Query{
			Prefix: fullPrefix,
		}
		objectIterator := backend.client.Bucket(backend.bucket).Objects(ctx, query)
		for {
			attributes, err := objectIterator.Next()
			if errors.Is(err, iterator.Done) {
				return
			}
			if err != nil {
				yield(blob.ObjectEntry{}, fmt.Errorf("failed to list gcs objects with prefix %s: %w", fullPrefix, classifyError(ctx, err)))
				return
			}
			var changeTag string
			if attributes.Generation != 0 {
				changeTag = fmt.Sprintf("%d", attributes.Generation)
			}
			entry := blob.ObjectEntry{
				Key:          backend.relativeKey(attributes.Name),
				Size:         attributes.Size,
				LastModified: attributes.Updated,
				ChangeTag:    changeTag,
			}
			if !yield(entry, nil) {
				return
			}
		}
	}
}

func classifyError(ctx context.Context, err error) error {
	if err == nil {
		return nil
	}
	if isUnavailable(ctx, err) {
		return fmt.Errorf("%w: %w", storeerrors.ErrUnavailable, err)
	}
	return err
}

func isUnavailable(ctx context.Context, err error) bool {
	if err == nil || storeerrors.IsCallerContextError(ctx, err) {
		return false
	}

	var apiError *googleapi.Error
	if errors.As(err, &apiError) {
		if storeerrors.IsHTTPStatusUnavailable(apiError.Code) {
			return true
		}
		for _, item := range apiError.Errors {
			if item.Reason == "rateLimitExceeded" || item.Reason == "userRateLimitExceeded" {
				return true
			}
		}
		return false
	}

	if grpcStatus, ok := status.FromError(err); ok {
		switch grpcStatus.Code() {
		case codes.Unavailable, codes.ResourceExhausted, codes.Internal, codes.DeadlineExceeded:
			return true
		default:
			return false
		}
	}

	if storeerrors.IsTransportUnavailable(err) {
		return true
	}

	return storage.ShouldRetry(err)
}
