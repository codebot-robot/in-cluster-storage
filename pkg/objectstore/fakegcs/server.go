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

// Package fakegcs implements a minimal in-memory subset of the Google Cloud
// Storage HTTP API used by cloud.google.com/go/storage for object storage tests.
package fakegcs

import (
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"hash/crc32"
	"io"
	"log"
	"math/rand/v2"
	"mime"
	"mime/multipart"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

var crc32cTable = crc32.MakeTable(crc32.Castagnoli)

// Server is an http.Handler implementing an in-memory fake GCS API.
type Server struct {
	mu             sync.RWMutex
	buckets        map[string]map[string]*storedObject
	nextGeneration int64
	maxPageSize    int
	latency        time.Duration
	latencyJitter  time.Duration
}

type storedObject struct {
	data        []byte
	contentType string
	crc32c      string
	generation  int64
	updated     time.Time
}

type objectResource struct {
	Kind           string `json:"kind"`
	Bucket         string `json:"bucket"`
	Name           string `json:"name"`
	Size           uint64 `json:"size,string"`
	Generation     int64  `json:"generation,string"`
	Metageneration int64  `json:"metageneration,string"`
	ContentType    string `json:"contentType,omitempty"`
	CRC32C         string `json:"crc32c"`
	Updated        string `json:"updated"`
}

// Option configures a Server.
type Option func(*Server)

// WithBuckets pre-creates the named buckets.
func WithBuckets(names ...string) Option {
	return func(s *Server) {
		for _, name := range names {
			if name != "" {
				s.buckets[name] = make(map[string]*storedObject)
			}
		}
	}
}

// WithMaxPageSize caps the number of objects returned per list response.
func WithMaxPageSize(limit int) Option {
	return func(s *Server) {
		if limit > 0 {
			s.maxPageSize = limit
		}
	}
}

// WithLatency configures a simulated delay of base plus uniform random jitter
// in [0, jitter) on each GCS request. Non-positive values are treated as zero.
func WithLatency(base, jitter time.Duration) Option {
	return func(s *Server) {
		s.latency = max(0, base)
		s.latencyJitter = max(0, jitter)
	}
}

// New returns an in-memory fake GCS server configured with the provided options.
func New(options ...Option) *Server {
	server := &Server{
		buckets:     make(map[string]map[string]*storedObject),
		maxPageSize: 1000,
	}
	for _, option := range options {
		option(server)
	}
	return server
}

// waitLatency sleeps for the configured base latency plus optional jitter,
// returning false if ctx is cancelled before the delay completes.
func (s *Server) waitLatency(ctx context.Context) bool {
	delay := s.latency
	if s.latencyJitter > 0 {
		delay += rand.N(s.latencyJitter)
	}
	if delay <= 0 {
		return true
	}
	if ctx.Err() != nil {
		return false
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-ctx.Done():
		return false
	}
}

// ServeHTTP dispatches GCS upload, JSON API, and XML media requests.
func (s *Server) ServeHTTP(writer http.ResponseWriter, request *http.Request) {
	escapedPath := request.URL.EscapedPath()

	if rest, found := strings.CutPrefix(escapedPath, "/upload/storage/v1/b/"); found {
		bucket, suffix, ok := splitBucketPath(rest, "/o")
		if !ok || (suffix != "" && suffix != "/") || request.Method != http.MethodPost {
			if !s.waitLatency(request.Context()) {
				return
			}
			writeJSONError(writer, http.StatusNotFound, "not found")
			return
		}
		s.handleUpload(writer, request, bucket)
		return
	}

	if !s.waitLatency(request.Context()) {
		return
	}

	if rest, found := strings.CutPrefix(escapedPath, "/storage/v1/b/"); found {
		bucket, suffix, ok := splitBucketPath(rest, "/o")
		if !ok {
			writeJSONError(writer, http.StatusNotFound, "not found")
			return
		}
		if suffix == "" || suffix == "/" {
			if request.Method == http.MethodGet {
				s.handleList(writer, request, bucket)
				return
			}
			writeJSONError(writer, http.StatusMethodNotAllowed, "method not allowed")
			return
		}
		object, err := url.PathUnescape(strings.TrimPrefix(suffix, "/"))
		if !strings.HasPrefix(suffix, "/") || err != nil {
			writeJSONError(writer, http.StatusBadRequest, "invalid object path")
			return
		}
		switch request.Method {
		case http.MethodDelete:
			s.handleDelete(writer, bucket, object)
		case http.MethodGet, http.MethodHead:
			s.handleDownload(writer, request, bucket, object)
		default:
			writeJSONError(writer, http.StatusMethodNotAllowed, "method not allowed")
		}
		return
	}

	if request.Method == http.MethodGet || request.Method == http.MethodHead {
		bucket, object, ok := splitBucketPath(strings.TrimPrefix(escapedPath, "/"), "/")
		if ok && bucket != "" && object != "" {
			unescaped, err := url.PathUnescape(object)
			if err != nil {
				writeJSONError(writer, http.StatusBadRequest, "invalid object path")
				return
			}
			s.handleDownload(writer, request, bucket, unescaped)
			return
		}
	}

	writeJSONError(writer, http.StatusNotFound, "not found")
}

func splitBucketPath(escaped, separator string) (string, string, bool) {
	bucketEscaped, rest, ok := strings.Cut(escaped, separator)
	if !ok {
		return "", "", false
	}
	bucket, err := url.PathUnescape(bucketEscaped)
	if err != nil {
		return "", "", false
	}
	return bucket, rest, true
}

func (s *Server) handleUpload(writer http.ResponseWriter, request *http.Request, bucket string) {
	name := request.URL.Query().Get("name")
	contentType := request.Header.Get("Content-Type")
	var expectedCRC32C string
	var data []byte
	var err error

	switch request.URL.Query().Get("uploadType") {
	case "multipart":
		name, contentType, expectedCRC32C, data, err = readMultipartUpload(request, name)
	case "", "media":
		data, err = io.ReadAll(request.Body)
	default:
		writeJSONError(writer, http.StatusNotImplemented, "unsupported uploadType")
		return
	}
	if err != nil || name == "" {
		writeJSONError(writer, http.StatusBadRequest, "invalid upload request")
		return
	}
	computedCRC32C := encodeCRC32C(data)
	if expectedCRC32C != "" && expectedCRC32C != computedCRC32C {
		writeJSONError(writer, http.StatusBadRequest, "crc32c mismatch")
		return
	}
	if contentType == "" {
		contentType = "application/octet-stream"
	}

	// Wait after reading the body so net/http enables background client-disconnect detection.
	if !s.waitLatency(request.Context()) {
		return
	}

	s.mu.Lock()
	objects, exists := s.buckets[bucket]
	if !exists {
		s.mu.Unlock()
		writeJSONError(writer, http.StatusNotFound, "bucket not found")
		return
	}
	s.nextGeneration++
	stored := &storedObject{
		data:        data,
		contentType: contentType,
		crc32c:      computedCRC32C,
		generation:  s.nextGeneration,
		updated:     time.Now().UTC(),
	}
	objects[name] = stored
	resource := buildObjectResource(bucket, name, stored)
	s.mu.Unlock()

	writeJSON(writer, http.StatusOK, resource)
}

func readMultipartUpload(request *http.Request, fallbackName string) (string, string, string, []byte, error) {
	mediaType, parameters, err := mime.ParseMediaType(request.Header.Get("Content-Type"))
	if err != nil || !strings.HasPrefix(mediaType, "multipart/") || parameters["boundary"] == "" {
		return "", "", "", nil, fmt.Errorf("invalid multipart content type")
	}
	reader := multipart.NewReader(request.Body, parameters["boundary"])

	metadataBytes, _, err := readNextPart(reader)
	if err != nil {
		return "", "", "", nil, err
	}
	var metadata struct {
		Name        string `json:"name"`
		ContentType string `json:"contentType"`
		CRC32C      string `json:"crc32c"`
	}
	if err := json.Unmarshal(metadataBytes, &metadata); err != nil {
		return "", "", "", nil, err
	}

	data, partContentType, err := readNextPart(reader)
	if err != nil {
		return "", "", "", nil, err
	}
	if metadata.Name == "" {
		metadata.Name = fallbackName
	}
	if metadata.ContentType == "" {
		metadata.ContentType = partContentType
	}
	return metadata.Name, metadata.ContentType, metadata.CRC32C, data, nil
}

func readNextPart(reader *multipart.Reader) ([]byte, string, error) {
	part, err := reader.NextPart()
	if err != nil {
		return nil, "", err
	}
	data, readErr := io.ReadAll(part)
	if closeErr := part.Close(); closeErr != nil {
		log.Printf("fakegcs: close multipart part: %v", closeErr)
	}
	return data, part.Header.Get("Content-Type"), readErr
}

func (s *Server) handleDownload(writer http.ResponseWriter, request *http.Request, bucket, object string) {
	s.mu.RLock()
	found := s.buckets[bucket][object]
	if found == nil {
		s.mu.RUnlock()
		writeJSONError(writer, http.StatusNotFound, "object not found")
		return
	}
	stored := *found
	s.mu.RUnlock()

	status, start, end := http.StatusOK, int64(0), int64(len(stored.data))
	if rangeHeader := request.Header.Get("Range"); rangeHeader != "" {
		var ok bool
		start, end, ok = parseRange(rangeHeader, int64(len(stored.data)))
		if !ok {
			writer.Header().Set("Content-Range", fmt.Sprintf("bytes */%d", len(stored.data)))
			writer.Header().Set("Content-Type", "application/xml")
			writer.WriteHeader(http.StatusRequestedRangeNotSatisfiable)
			if request.Method != http.MethodHead {
				if _, err := writer.Write([]byte("<?xml version='1.0' encoding='UTF-8'?><Error><Code>InvalidRange</Code><Message>The requested range cannot be satisfied.</Message></Error>")); err != nil {
					log.Printf("fakegcs: write range error: %v", err)
				}
			}
			return
		}
		status = http.StatusPartialContent
	}

	header := writer.Header()
	header.Set("Content-Type", stored.contentType)
	header.Set("Content-Length", strconv.FormatInt(end-start, 10))
	header.Set("Last-Modified", stored.updated.Format(http.TimeFormat))
	header.Set("X-Goog-Generation", strconv.FormatInt(stored.generation, 10))
	header.Set("X-Goog-Metageneration", "1")
	header.Set("X-Goog-Hash", "crc32c="+stored.crc32c)
	if status == http.StatusPartialContent {
		header.Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end-1, len(stored.data)))
	}
	writer.WriteHeader(status)
	if request.Method != http.MethodHead {
		if _, err := writer.Write(stored.data[start:end]); err != nil {
			log.Printf("fakegcs: write download body: %v", err)
		}
	}
}

func (s *Server) handleDelete(writer http.ResponseWriter, bucket, object string) {
	s.mu.Lock()
	objects := s.buckets[bucket]
	if _, exists := objects[object]; !exists {
		s.mu.Unlock()
		writeJSONError(writer, http.StatusNotFound, "object not found")
		return
	}
	delete(objects, object)
	s.mu.Unlock()
	writer.WriteHeader(http.StatusNoContent)
}

func (s *Server) handleList(writer http.ResponseWriter, request *http.Request, bucket string) {
	query := request.URL.Query()
	prefix, pageToken, limit := query.Get("prefix"), query.Get("pageToken"), s.maxPageSize
	if maxResults := query.Get("maxResults"); maxResults != "" {
		parsed, err := strconv.Atoi(maxResults)
		if err != nil || parsed <= 0 {
			writeJSONError(writer, http.StatusBadRequest, "invalid maxResults")
			return
		}
		if parsed < limit {
			limit = parsed
		}
	}

	s.mu.RLock()
	objects, exists := s.buckets[bucket]
	if !exists {
		s.mu.RUnlock()
		writeJSONError(writer, http.StatusNotFound, "bucket not found")
		return
	}
	names := make([]string, 0, len(objects))
	for name := range objects {
		if strings.HasPrefix(name, prefix) && name > pageToken {
			names = append(names, name)
		}
	}
	sort.Strings(names)

	var nextPageToken string
	if len(names) > limit {
		nextPageToken = names[limit-1]
		names = names[:limit]
	}
	items := make([]objectResource, 0, len(names))
	for _, name := range names {
		items = append(items, buildObjectResource(bucket, name, objects[name]))
	}
	s.mu.RUnlock()

	writeJSON(writer, http.StatusOK, struct {
		Kind          string           `json:"kind"`
		Items         []objectResource `json:"items,omitempty"`
		NextPageToken string           `json:"nextPageToken,omitempty"`
	}{
		Kind:          "storage#objects",
		Items:         items,
		NextPageToken: nextPageToken,
	})
}

func buildObjectResource(bucket, name string, stored *storedObject) objectResource {
	return objectResource{
		Kind:           "storage#object",
		Bucket:         bucket,
		Name:           name,
		Size:           uint64(len(stored.data)),
		Generation:     stored.generation,
		Metageneration: 1,
		ContentType:    stored.contentType,
		CRC32C:         stored.crc32c,
		Updated:        stored.updated.Format(time.RFC3339Nano),
	}
}

func encodeCRC32C(data []byte) string {
	var checksum [4]byte
	binary.BigEndian.PutUint32(checksum[:], crc32.Checksum(data, crc32cTable))
	return base64.StdEncoding.EncodeToString(checksum[:])
}

func parseRange(header string, size int64) (int64, int64, bool) {
	spec, ok := strings.CutPrefix(strings.TrimSpace(header), "bytes=")
	if !ok || strings.Contains(spec, ",") {
		return 0, 0, false
	}
	startText, endText, ok := strings.Cut(spec, "-")
	if !ok {
		return 0, 0, false
	}
	if startText == "" {
		suffix, err := strconv.ParseInt(endText, 10, 64)
		if err != nil || suffix <= 0 || size == 0 {
			return 0, 0, false
		}
		return max(0, size-suffix), size, true
	}
	start, err := strconv.ParseInt(startText, 10, 64)
	if err != nil || start < 0 || start >= size {
		return 0, 0, false
	}
	end := size
	if endText != "" {
		inclusiveEnd, err := strconv.ParseInt(endText, 10, 64)
		if err != nil || inclusiveEnd < start {
			return 0, 0, false
		}
		end = min(size, inclusiveEnd+1)
	}
	return start, end, true
}

func writeJSON(writer http.ResponseWriter, status int, value any) {
	payload, err := json.Marshal(value)
	if err != nil {
		http.Error(writer, err.Error(), http.StatusInternalServerError)
		return
	}
	writer.Header().Set("Content-Type", "application/json")
	writer.Header().Set("Content-Length", strconv.Itoa(len(payload)))
	writer.WriteHeader(status)
	if _, err := writer.Write(payload); err != nil {
		log.Printf("fakegcs: write json response: %v", err)
	}
}

func writeJSONError(writer http.ResponseWriter, status int, message string) {
	writeJSON(writer, status, map[string]any{
		"error": map[string]any{"code": status, "message": message},
	})
}
