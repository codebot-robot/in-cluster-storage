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
	"cmp"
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
	uploads        map[string]*resumableUpload
	nextGeneration int64
	nextUploadID   int64
	outageUntil    time.Time
	maxPageSize    int
	latency        time.Duration
	latencyJitter  time.Duration
}

type resumableUpload struct {
	bucket         string
	name           string
	contentType    string
	expectedCRC32C string
	data           []byte
	finalized      *objectResource
}

type objectMetadata struct {
	Name        string `json:"name"`
	ContentType string `json:"contentType"`
	CRC32C      string `json:"crc32c"`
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
		uploads:     make(map[string]*resumableUpload),
		maxPageSize: 1000,
	}
	for _, option := range options {
		option(server)
	}
	return server
}

func (s *Server) outageRemaining() time.Duration {
	s.mu.RLock()
	until := s.outageUntil
	s.mu.RUnlock()
	return max(0, time.Until(until))
}

func (s *Server) handleOutage(writer http.ResponseWriter, request *http.Request) {
	if request.Method != http.MethodGet && request.Method != http.MethodPost {
		writer.Header().Set("Allow", "GET, POST")
		http.Error(writer, "Method Not Allowed", http.StatusMethodNotAllowed)
		return
	}
	if request.Method == http.MethodPost {
		duration, err := time.ParseDuration(request.URL.Query().Get("duration"))
		if err != nil || duration < 0 {
			http.Error(writer, "invalid or missing duration query parameter", http.StatusBadRequest)
			return
		}
		s.mu.Lock()
		s.outageUntil = time.Time{}
		if duration > 0 {
			s.outageUntil = time.Now().Add(duration)
		}
		s.mu.Unlock()
	}
	writer.Header().Set("Content-Type", "text/plain; charset=utf-8")
	if _, err := io.WriteString(writer, s.outageRemaining().String()+"\n"); err != nil {
		log.Printf("fakegcs: write outage response: %v", err)
	}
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

	if escapedPath == "/_fakegcs" || strings.HasPrefix(escapedPath, "/_fakegcs/") {
		if escapedPath == "/_fakegcs/outage" || escapedPath == "/_fakegcs/outage/" {
			s.handleOutage(writer, request)
		} else {
			writeJSONError(writer, http.StatusNotFound, "not found")
		}
		return
	}
	if s.outageRemaining() > 0 {
		if !s.waitLatency(request.Context()) {
			return
		}
		if request.Method == http.MethodHead {
			writer.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		writeJSONError(writer, http.StatusServiceUnavailable, "service unavailable")
		return
	}

	if rest, found := strings.CutPrefix(escapedPath, "/upload/storage/v1/b/"); found {
		bucket, suffix, ok := splitBucketPath(rest, "/o")
		uploadID := request.URL.Query().Get("upload_id")
		validMethod := request.Method == http.MethodPost || (request.Method == http.MethodPut && uploadID != "")
		if !ok || (suffix != "" && suffix != "/") || !validMethod {
			if !s.waitLatency(request.Context()) {
				return
			}
			writeJSONError(writer, http.StatusNotFound, "not found")
			return
		}
		if uploadID != "" {
			s.handleResumableChunk(writer, request, bucket, uploadID)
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
	uploadType := request.URL.Query().Get("uploadType")
	if uploadType == "resumable" {
		s.handleResumableInit(writer, request, bucket)
		return
	}
	name := request.URL.Query().Get("name")
	contentType := request.Header.Get("Content-Type")
	var expectedCRC32C string
	var data []byte
	var err error

	switch uploadType {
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

	// Wait after reading the body so net/http enables background client-disconnect detection.
	if !s.waitLatency(request.Context()) {
		return
	}

	s.mu.Lock()
	resource, status, message := s.storeObjectLocked(bucket, name, contentType, expectedCRC32C, data)
	s.mu.Unlock()
	if status != http.StatusOK {
		writeJSONError(writer, status, message)
		return
	}
	writeJSON(writer, http.StatusOK, resource)
}

func (s *Server) storeObjectLocked(bucket, name, contentType, expectedCRC32C string, data []byte) (objectResource, int, string) {
	objects, exists := s.buckets[bucket]
	if !exists {
		return objectResource{}, http.StatusNotFound, "bucket not found"
	}
	computedCRC32C := encodeCRC32C(data)
	if expectedCRC32C != "" && expectedCRC32C != computedCRC32C {
		return objectResource{}, http.StatusBadRequest, "crc32c mismatch"
	}
	s.nextGeneration++
	stored := &storedObject{
		data:        data,
		contentType: cmp.Or(contentType, "application/octet-stream"),
		crc32c:      computedCRC32C,
		generation:  s.nextGeneration,
		updated:     time.Now().UTC(),
	}
	objects[name] = stored
	return buildObjectResource(bucket, name, stored), http.StatusOK, ""
}

func (s *Server) handleResumableInit(writer http.ResponseWriter, request *http.Request, bucket string) {
	body, err := io.ReadAll(request.Body)
	var metadata objectMetadata
	if err != nil || (len(body) > 0 && json.Unmarshal(body, &metadata) != nil) {
		writeJSONError(writer, http.StatusBadRequest, "invalid upload request")
		return
	}
	name := cmp.Or(metadata.Name, request.URL.Query().Get("name"))
	if name == "" {
		writeJSONError(writer, http.StatusBadRequest, "missing object name")
		return
	}
	if !s.waitLatency(request.Context()) {
		return
	}

	s.mu.Lock()
	if _, exists := s.buckets[bucket]; !exists {
		s.mu.Unlock()
		writeJSONError(writer, http.StatusNotFound, "bucket not found")
		return
	}
	s.nextUploadID++
	uploadID := strconv.FormatInt(s.nextUploadID, 10)
	s.uploads[uploadID] = &resumableUpload{
		bucket:         bucket,
		name:           name,
		contentType:    cmp.Or(metadata.ContentType, request.Header.Get("X-Upload-Content-Type")),
		expectedCRC32C: metadata.CRC32C,
	}
	s.mu.Unlock()

	scheme := "http"
	if request.TLS != nil {
		scheme = "https"
	}
	writer.Header().Set("Location", fmt.Sprintf("%s://%s/upload/storage/v1/b/%s/o?uploadType=resumable&upload_id=%s",
		scheme, request.Host, url.PathEscape(bucket), url.QueryEscape(uploadID)))
	writer.WriteHeader(http.StatusOK)
}

func (s *Server) handleResumableChunk(writer http.ResponseWriter, request *http.Request, bucket, uploadID string) {
	chunk, err := io.ReadAll(request.Body)
	probe, start, end, total, ok := parseContentRange(request.Header.Get("Content-Range"), int64(len(chunk)))
	if err != nil || !ok {
		writeJSONError(writer, http.StatusBadRequest, "invalid resumable upload chunk")
		return
	}
	if !s.waitLatency(request.Context()) {
		return
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	session := s.uploads[uploadID]
	if session == nil || session.bucket != bucket {
		writeJSONError(writer, http.StatusNotFound, "upload session not found")
		return
	}
	if session.finalized != nil {
		writeJSON(writer, http.StatusOK, *session.finalized)
		return
	}

	received := int64(len(session.data))
	if probe {
		if total >= 0 && total < received {
			writeJSONError(writer, http.StatusBadRequest, "invalid total size")
			return
		}
	} else {
		if start > received || (total >= 0 && received > total) {
			writeJSONError(writer, http.StatusBadRequest, "invalid chunk offset")
			return
		}
		if end+1 > received {
			session.data = append(session.data, chunk[received-start:]...)
			received = int64(len(session.data))
		}
	}
	if total < 0 || received != total {
		writeResumeIncomplete(writer, request, received)
		return
	}

	expectedCRC32C := cmp.Or(parseCRC32CHash(request.Header), session.expectedCRC32C)
	if session.expectedCRC32C != "" && expectedCRC32C != session.expectedCRC32C {
		writeJSONError(writer, http.StatusBadRequest, "crc32c mismatch")
		return
	}
	resource, status, message := s.storeObjectLocked(session.bucket, session.name, session.contentType, expectedCRC32C, session.data)
	if status != http.StatusOK {
		writeJSONError(writer, status, message)
		return
	}
	session.finalized = &resource
	session.data = nil
	writeJSON(writer, http.StatusOK, resource)
}

func writeResumeIncomplete(writer http.ResponseWriter, request *http.Request, received int64) {
	if received > 0 {
		writer.Header().Set("Range", fmt.Sprintf("bytes=0-%d", received-1))
	}
	if strings.EqualFold(request.Header.Get("X-GUploader-No-308"), "yes") {
		writer.Header().Set("X-Http-Status-Code-Override", "308")
		writer.WriteHeader(http.StatusOK)
		return
	}
	writer.WriteHeader(http.StatusPermanentRedirect)
}

func parseContentRange(header string, chunkLength int64) (probe bool, start, end, total int64, ok bool) {
	if header == "" {
		return chunkLength == 0, 0, max(0, chunkLength-1), chunkLength, true
	}
	spec, hasBytes := strings.CutPrefix(strings.TrimSpace(header), "bytes ")
	rangePart, totalPart, hasSlash := strings.Cut(spec, "/")
	if !hasBytes || !hasSlash {
		return false, 0, 0, 0, false
	}
	total = -1
	if totalPart != "*" {
		var err error
		if total, err = strconv.ParseInt(totalPart, 10, 64); err != nil || total < 0 {
			return false, 0, 0, 0, false
		}
	}
	if rangePart == "*" {
		return true, 0, 0, total, chunkLength == 0
	}
	startText, endText, hasDash := strings.Cut(rangePart, "-")
	start, startErr := strconv.ParseInt(startText, 10, 64)
	end, endErr := strconv.ParseInt(endText, 10, 64)
	if !hasDash || startErr != nil || endErr != nil || start < 0 || end < start || (total >= 0 && end >= total) || chunkLength != end-start+1 {
		return false, 0, 0, 0, false
	}
	return false, start, end, total, true
}

func parseCRC32CHash(header http.Header) string {
	for _, raw := range header.Values("X-Goog-Hash") {
		for part := range strings.SplitSeq(raw, ",") {
			if value, ok := strings.CutPrefix(strings.TrimSpace(part), "crc32c="); ok {
				return value
			}
		}
	}
	return ""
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
	var metadata objectMetadata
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
