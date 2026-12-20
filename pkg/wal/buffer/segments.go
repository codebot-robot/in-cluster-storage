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

package buffer

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"sort"
	"strings"

	"github.com/gke-labs/in-cluster-storage/pkg/objectstore"
	"github.com/gke-labs/in-cluster-storage/pkg/scoped"
	"github.com/gke-labs/in-cluster-storage/pkg/wal"
	"go.opentelemetry.io/otel/attribute"
)

const (
	// SegmentsPrefix is the object storage key prefix where segment files are stored.
	SegmentsPrefix = "streams/wal/segments/"

	attributeStartupListObjectsListed = "wal.startup.list_segments.objects_listed"
	attributeStartupListSegments      = "wal.startup.list_segments.segments"
)

// ListSegmentsFromBackend lists all segment objects in permanent storage under streams/wal/segments/,
// sorted in ascending order by start position. It returns the list of segment object keys
// and the highest last_position across all discovered segments (0 if no segments exist).
func ListSegmentsFromBackend(ctx context.Context, backend objectstore.Backend) (keys []string, lastPos uint64, err error) {
	ctx, span := scoped.StartSpan(ctx, spanStartupListSegments)
	var objectsListed int64
	defer func() {
		span.SetAttributes(
			attribute.Int64(attributeStartupListObjectsListed, objectsListed),
			attribute.Int64(attributeStartupListSegments, int64(len(keys))),
		)
		scoped.EndSpan(span, &err)
	}()

	type segEntry struct {
		key      string
		firstPos uint64
		lastPos  uint64
	}

	var validEntries []segEntry
	var maxLastPos uint64

	for entry, listErr := range backend.ListObjects(ctx, "", SegmentsPrefix) {
		if listErr != nil {
			return nil, 0, fmt.Errorf("failed to list segments under %s: %w", SegmentsPrefix, listErr)
		}
		objectsListed++
		if !strings.HasPrefix(entry.Key, SegmentsPrefix) || !strings.HasSuffix(entry.Key, ".wal") {
			continue
		}
		firstPos, lastPos, parseErr := wal.ParseSegmentPath(entry.Key)
		if parseErr != nil {
			continue
		}
		validEntries = append(validEntries, segEntry{
			key:      entry.Key,
			firstPos: firstPos,
			lastPos:  lastPos,
		})
		if lastPos > maxLastPos {
			maxLastPos = lastPos
		}
	}

	sort.Slice(validEntries, func(i, j int) bool {
		if validEntries[i].firstPos != validEntries[j].firstPos {
			return validEntries[i].firstPos < validEntries[j].firstPos
		}
		return validEntries[i].lastPos < validEntries[j].lastPos
	})

	sortedKeys := make([]string, len(validEntries))
	for i, entry := range validEntries {
		sortedKeys[i] = entry.key
	}

	return sortedKeys, maxLastPos, nil
}

// ReadSegmentFromBackend reads and decodes all LogRecords from a segment path in object storage.
// It fails if the segment header cannot be read (including io.EOF on a zero-byte object, which
// also fails server start-up for zero-byte aggregated segments). For sealed per-stream objects
// (paths outside SegmentsPrefix), it also fails unless the object contains at least one record
// whose first and last StreamSeq values match the inclusive [from, to] range encoded in its name.
func ReadSegmentFromBackend(ctx context.Context, backend objectstore.Backend, segPath string, opts ...wal.ScanOption) ([]*wal.LogRecord, error) {
	records, _, err := readSegmentFromBackend(ctx, backend, segPath, opts...)
	return records, err
}

func readSegmentFromBackend(ctx context.Context, backend objectstore.Backend, segPath string, opts ...wal.ScanOption) ([]*wal.LogRecord, int64, error) {
	var buf bytes.Buffer
	if _, err := backend.GetObject(ctx, "", segPath, 0, 0, &buf); err != nil {
		return nil, 0, fmt.Errorf("failed to fetch segment %s: %w", segPath, err)
	}
	bytesRead := int64(buf.Len())

	var opt wal.ScanOptions
	for _, o := range opts {
		o(&opt)
	}

	records, err := decodeSegmentBytes(buf.Bytes(), segPath, opt.AcceptUnversioned)
	if err != nil {
		return nil, bytesRead, err
	}
	if !strings.HasPrefix(segPath, SegmentsPrefix) {
		if err := validateSealedStreamRecords(segPath, records); err != nil {
			return nil, bytesRead, err
		}
	}
	return records, bytesRead, nil
}

func decodeSegmentBytes(data []byte, segPath string, acceptUnversioned bool) ([]*wal.LogRecord, error) {
	var records []*wal.LogRecord
	r := bytes.NewReader(data)
	if _, _, err := wal.ReadSegmentHeader(r, acceptUnversioned); err != nil {
		return nil, fmt.Errorf("failed to read segment header in %s: %w", segPath, err)
	}

	for {
		rec, err := wal.DecodeLogRecord(r)
		if err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			return nil, fmt.Errorf("failed to decode record in segment %s: %w", segPath, err)
		}
		records = append(records, rec)
	}
	return records, nil
}

// validateSealedStreamRecords checks that a sealed per-stream object yielded at
// least one record and that its first and last StreamSeq match the [from, to]
// range encoded in its name.
func validateSealedStreamRecords(segmentPath string, records []*wal.LogRecord) error {
	firstSequence, lastSequence, sealed, err := wal.ParseStreamPath(segmentPath)
	if err != nil {
		return fmt.Errorf("failed to parse stream segment path %s: %w", segmentPath, err)
	}
	if !sealed {
		return fmt.Errorf("segment %s is not a sealed stream object", segmentPath)
	}
	if lastSequence < firstSequence {
		return fmt.Errorf("invalid range %d..%d in segment %s", firstSequence, lastSequence, segmentPath)
	}
	if len(records) == 0 {
		return fmt.Errorf("sealed stream segment %s yielded no records for range %d..%d", segmentPath, firstSequence, lastSequence)
	}
	actualFirst := records[0].StreamSeq
	actualLast := records[len(records)-1].StreamSeq
	if actualFirst != firstSequence || actualLast != lastSequence {
		return fmt.Errorf("sealed stream segment %s yielded sequence range %d..%d, expected %d..%d",
			segmentPath, actualFirst, actualLast, firstSequence, lastSequence)
	}
	return nil
}
