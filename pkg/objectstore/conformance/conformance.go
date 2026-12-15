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

package conformance

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"iter"
	"slices"
	"sort"
	"testing"

	"github.com/gke-labs/in-cluster-storage/pkg/objectfs/blob"
	"github.com/gke-labs/in-cluster-storage/pkg/objectstore"
)

// Options configures backend-specific expectations in RunBackendTests.
type Options struct {
	// ExpectChangeTag requires PutObject, GetObject, and ListObjects to report a
	// non-empty ChangeTag matching across operations and changing on same-size
	// overwrites. When false, all three must leave ChangeTag empty ("unknown").
	ExpectChangeTag bool

	// InjectListError, when non-nil, causes ListObjects to fail until the
	// returned restore function is called. ExpectedListError, when non-nil,
	// is matched against the yielded error with errors.Is.
	InjectListError   func(t *testing.T) func()
	ExpectedListError error
}

func collectListObjects(t *testing.T, sequence iter.Seq2[objectstore.ObjectEntry, error]) []objectstore.ObjectEntry {
	t.Helper()
	var entries []objectstore.ObjectEntry
	for entry, err := range sequence {
		if err != nil {
			t.Fatalf("ListObjects failed: %v", err)
		}
		entries = append(entries, entry)
	}
	return entries
}

// RunBackendTests executes the full conformance suite against a Backend implementation.
func RunBackendTests(t *testing.T, b objectstore.Backend, options Options) {
	ctx := t.Context()

	t.Run("PutAndGet", func(t *testing.T) {
		key := "conformance/put-get.txt"
		content := []byte("Hello, ObjectStore Conformance Testing!")
		stream := blob.NewByteStreamFromBytes(content)

		putVersion, err := b.PutObject(ctx, "", key, stream)
		if err != nil {
			t.Fatalf("PutObject failed: %v", err)
		}
		wantSHA256 := fmt.Sprintf("%x", sha256.Sum256(content))
		if putVersion.SHA256 != wantSHA256 || options.ExpectChangeTag != (putVersion.ChangeTag != "") {
			t.Errorf("PutObject version = %+v, want SHA256=%q non-empty ChangeTag=%v", putVersion, wantSHA256, options.ExpectChangeTag)
		}

		var buf bytes.Buffer
		getVersion, err := b.GetObject(ctx, "", key, 0, 0, &buf)
		if err != nil {
			t.Fatalf("GetObject failed: %v", err)
		}
		if !bytes.Equal(buf.Bytes(), content) {
			t.Fatalf("GetObject content mismatch: got %q, want %q", buf.String(), string(content))
		}
		if getVersion.SHA256 != wantSHA256 || getVersion.ChangeTag != putVersion.ChangeTag {
			t.Errorf("GetObject version = %+v, want SHA256=%q ChangeTag=%q", getVersion, wantSHA256, putVersion.ChangeTag)
		}
	})

	t.Run("RangedGet", func(t *testing.T) {
		key := "conformance/range.txt"
		content := []byte("0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ")
		stream := blob.NewByteStreamFromBytes(content)

		if _, err := b.PutObject(ctx, "", key, stream); err != nil {
			t.Fatalf("PutObject failed: %v", err)
		}

		// 1. Prefix range
		var buf1 bytes.Buffer
		if version, err := b.GetObject(ctx, "", key, 0, 10, &buf1); err != nil {
			t.Fatalf("GetObject [0:10] failed: %v", err)
		} else if version.SHA256 != "" {
			t.Errorf("GetObject [0:10] SHA256 = %q, want empty", version.SHA256)
		}
		if buf1.String() != "0123456789" {
			t.Fatalf("GetObject [0:10] got %q, want %q", buf1.String(), "0123456789")
		}

		// 2. Middle range
		var buf2 bytes.Buffer
		if version, err := b.GetObject(ctx, "", key, 10, 5, &buf2); err != nil {
			t.Fatalf("GetObject [10:15] failed: %v", err)
		} else if version.SHA256 != "" {
			t.Errorf("GetObject [10:15] SHA256 = %q, want empty", version.SHA256)
		}
		if buf2.String() != "ABCDE" {
			t.Fatalf("GetObject [10:15] got %q, want %q", buf2.String(), "ABCDE")
		}

		// 3. Tail range (offset to EOF)
		var buf3 bytes.Buffer
		if version, err := b.GetObject(ctx, "", key, 26, 0, &buf3); err != nil {
			t.Fatalf("GetObject [26:] failed: %v", err)
		} else if version.SHA256 != "" {
			t.Errorf("GetObject [26:] SHA256 = %q, want empty", version.SHA256)
		}
		if buf3.String() != "QRSTUVWXYZ" {
			t.Fatalf("GetObject [26:] got %q, want %q", buf3.String(), "QRSTUVWXYZ")
		}

		// 4. Past EOF range
		var buf4 bytes.Buffer
		if version, err := b.GetObject(ctx, "", key, int64(len(content)+50), 10, &buf4); err != nil {
			t.Fatalf("GetObject past EOF failed: %v", err)
		} else if version.SHA256 != "" {
			t.Errorf("GetObject past EOF SHA256 = %q, want empty", version.SHA256)
		}
		if buf4.Len() != 0 {
			t.Fatalf("GetObject past EOF got %d bytes, want 0", buf4.Len())
		}
	})

	t.Run("Overwrite", func(t *testing.T) {
		key := "conformance/overwrite.txt"
		data1 := []byte("initial content")
		data2 := []byte("overwritten new content")

		if _, err := b.PutObject(ctx, "", key, blob.NewByteStreamFromBytes(data1)); err != nil {
			t.Fatalf("PutObject initial failed: %v", err)
		}

		var buf1 bytes.Buffer
		if _, err := b.GetObject(ctx, "", key, 0, 0, &buf1); err != nil {
			t.Fatalf("GetObject initial failed: %v", err)
		}
		if !bytes.Equal(buf1.Bytes(), data1) {
			t.Fatalf("Initial content mismatch: got %q, want %q", buf1.String(), string(data1))
		}

		if _, err := b.PutObject(ctx, "", key, blob.NewByteStreamFromBytes(data2)); err != nil {
			t.Fatalf("PutObject overwrite failed: %v", err)
		}

		var buf2 bytes.Buffer
		if _, err := b.GetObject(ctx, "", key, 0, 0, &buf2); err != nil {
			t.Fatalf("GetObject overwrite failed: %v", err)
		}
		if !bytes.Equal(buf2.Bytes(), data2) {
			t.Fatalf("Overwritten content mismatch: got %q, want %q", buf2.String(), string(data2))
		}
	})

	t.Run("Delete", func(t *testing.T) {
		key := "conformance/to-delete.txt"
		data := []byte("delete me")

		if _, err := b.PutObject(ctx, "", key, blob.NewByteStreamFromBytes(data)); err != nil {
			t.Fatalf("PutObject failed: %v", err)
		}

		if err := b.DeleteObject(ctx, "", key); err != nil {
			t.Fatalf("DeleteObject failed: %v", err)
		}

		var buf bytes.Buffer
		if _, err := b.GetObject(ctx, "", key, 0, 0, &buf); err == nil {
			t.Fatalf("Expected GetObject after DeleteObject to fail, got success with %d bytes", buf.Len())
		} else {
			t.Logf("GetObject after DeleteObject returned expected error: %v", err)
		}

		// Idempotent delete on non-existent object
		if err := b.DeleteObject(ctx, "", "conformance/non-existent-key.txt"); err != nil {
			t.Fatalf("Idempotent DeleteObject failed: %v", err)
		}
	})

	t.Run("NotFound", func(t *testing.T) {
		var buf bytes.Buffer
		if _, err := b.GetObject(ctx, "", "conformance/definitely-not-found.dat", 0, 0, &buf); err == nil {
			t.Fatalf("Expected GetObject on non-existent object to return error, got nil")
		} else {
			t.Logf("GetObject on non-existent object returned expected error: %v", err)
		}
	})

	t.Run("ListObjectsWithPrefix", func(t *testing.T) {
		prefix := "conformance/list/"
		firstKey := prefix + "a/1.txt"
		secondKey := prefix + "a/2.txt"
		thirdKey := prefix + "b/3.txt"

		for _, itemKey := range []string{firstKey, secondKey, thirdKey} {
			if _, err := b.PutObject(ctx, "", itemKey, blob.NewByteStreamFromBytes([]byte(itemKey))); err != nil {
				t.Fatalf("PutObject %s failed: %v", itemKey, err)
			}
		}

		// List all under prefix
		var allKeys []string
		for _, entry := range collectListObjects(t, b.ListObjects(ctx, "", prefix)) {
			allKeys = append(allKeys, entry.Key)
		}
		sort.Strings(allKeys)
		if len(allKeys) < 3 {
			t.Fatalf("ListObjects expected at least 3 items, got %v", allKeys)
		}

		// List sub-prefix
		var subKeys []string
		for _, entry := range collectListObjects(t, b.ListObjects(ctx, "", prefix+"a/")) {
			subKeys = append(subKeys, entry.Key)
		}
		sort.Strings(subKeys)
		if len(subKeys) != 2 || subKeys[0] != firstKey || subKeys[1] != secondKey {
			t.Fatalf("ListObjects subprefix mismatch: got %v, want [%s, %s]", subKeys, firstKey, secondKey)
		}
	})

	t.Run("ListObjectsStreaming", func(t *testing.T) {
		prefix := "conformance/order/"
		wantOrder := []string{
			prefix + "vol-2/a.txt",
			prefix + "vol.1/a.txt",
			prefix + "vol/a.txt",
			prefix + "vol0/a.txt",
		}
		for _, itemKey := range []string{wantOrder[3], wantOrder[2], wantOrder[0], wantOrder[1]} {
			if _, err := b.PutObject(ctx, "", itemKey, blob.NewByteStreamFromBytes([]byte(itemKey))); err != nil {
				t.Fatalf("PutObject %s failed: %v", itemKey, err)
			}
		}

		var gotOrder []string
		for _, entry := range collectListObjects(t, b.ListObjects(ctx, "", prefix)) {
			if entry.Size != int64(len(entry.Key)) {
				t.Fatalf("entry %s size = %d, want %d", entry.Key, entry.Size, len(entry.Key))
			}
			gotOrder = append(gotOrder, entry.Key)
		}
		if !slices.Equal(gotOrder, wantOrder) {
			t.Fatalf("ListObjects got %v, want %v", gotOrder, wantOrder)
		}

		var stopped []string
		for entry, err := range b.ListObjects(ctx, "", prefix) {
			if err != nil {
				t.Fatalf("ListObjects %s failed: %v", prefix, err)
			}
			stopped = append(stopped, entry.Key)
			if len(stopped) == 2 {
				break
			}
		}
		if !slices.Equal(stopped, wantOrder[:2]) {
			t.Fatalf("early stop got %v, want %v", stopped, wantOrder[:2])
		}

		if options.InjectListError != nil {
			defer options.InjectListError(t)()
			var yields int
			var listErr error
			for _, err := range b.ListObjects(ctx, "", prefix) {
				yields++
				listErr = err
			}
			if yields != 1 || listErr == nil || (options.ExpectedListError != nil && !errors.Is(listErr, options.ExpectedListError)) {
				t.Fatalf("store error during ListObjects: yields=%d err=%v (want %v)", yields, listErr, options.ExpectedListError)
			}
		}
	})

	t.Run("ListObjectsMetadata", func(t *testing.T) {
		prefix := "conformance/metadata/"
		firstKey := prefix + "first.txt"
		secondKey := prefix + "second.txt"
		firstContent := []byte("first object content")
		secondContent := []byte("second object longer content")

		firstVersion, err := b.PutObject(ctx, "", firstKey, blob.NewByteStreamFromBytes(firstContent))
		if err != nil {
			t.Fatalf("PutObject %s failed: %v", firstKey, err)
		}

		secondVersion, err := b.PutObject(ctx, "", secondKey, blob.NewByteStreamFromBytes(secondContent))
		if err != nil {
			t.Fatalf("PutObject %s failed: %v", secondKey, err)
		}

		entries := collectListObjects(t, b.ListObjects(ctx, "", prefix))
		if len(entries) != 2 {
			t.Fatalf("expected 2 entries, got %d", len(entries))
		}

		sort.Slice(entries, func(firstIndex, secondIndex int) bool {
			return entries[firstIndex].Key < entries[secondIndex].Key
		})

		firstEntry := entries[0]
		secondEntry := entries[1]

		if firstEntry.Key != firstKey {
			t.Errorf("expected first key %s, got %s", firstKey, firstEntry.Key)
		}
		if firstEntry.Size != int64(len(firstContent)) {
			t.Errorf("expected first size %d, got %d", len(firstContent), firstEntry.Size)
		}
		if firstEntry.LastModified.IsZero() {
			t.Errorf("expected non-zero LastModified for first entry")
		}
		if options.ExpectChangeTag {
			if firstEntry.ChangeTag == "" || firstEntry.ChangeTag != firstVersion.ChangeTag {
				t.Errorf("first entry ChangeTag = %q, want non-empty %q", firstEntry.ChangeTag, firstVersion.ChangeTag)
			}
		} else if firstEntry.ChangeTag != "" {
			t.Errorf("first entry ChangeTag = %q, want empty", firstEntry.ChangeTag)
		}

		var readBuf bytes.Buffer
		firstReadVersion, err := b.GetObject(ctx, "", firstKey, 0, 0, &readBuf)
		if err != nil {
			t.Fatalf("GetObject %s failed: %v", firstKey, err)
		}
		if options.ExpectChangeTag {
			if firstReadVersion.ChangeTag == "" || firstReadVersion.ChangeTag != firstVersion.ChangeTag || firstReadVersion.ChangeTag != firstEntry.ChangeTag {
				t.Errorf("GetObject(%s) ChangeTag = %q, want %q (list=%q)", firstKey, firstReadVersion.ChangeTag, firstVersion.ChangeTag, firstEntry.ChangeTag)
			}
		} else if firstReadVersion.ChangeTag != "" {
			t.Errorf("GetObject(%s) ChangeTag = %q, want empty", firstKey, firstReadVersion.ChangeTag)
		}

		if secondEntry.Key != secondKey {
			t.Errorf("expected second key %s, got %s", secondKey, secondEntry.Key)
		}
		if secondEntry.Size != int64(len(secondContent)) {
			t.Errorf("expected second size %d, got %d", len(secondContent), secondEntry.Size)
		}
		if secondEntry.LastModified.IsZero() {
			t.Errorf("expected non-zero LastModified for second entry")
		}
		if options.ExpectChangeTag {
			if secondEntry.ChangeTag == "" || secondEntry.ChangeTag != secondVersion.ChangeTag {
				t.Errorf("second entry ChangeTag = %q, want non-empty %q", secondEntry.ChangeTag, secondVersion.ChangeTag)
			}
		} else if secondEntry.ChangeTag != "" {
			t.Errorf("second entry ChangeTag = %q, want empty", secondEntry.ChangeTag)
		}

		if firstEntry.LastModified.After(secondEntry.LastModified) {
			t.Errorf("expected LastModified ordered: first (%v) after second (%v)", firstEntry.LastModified, secondEntry.LastModified)
		}

		// Rewriting with same-length different content must change SHA256 and, when supported, ChangeTag.
		updatedContent := []byte("FIRST object content")
		updatedVersion, err := b.PutObject(ctx, "", firstKey, blob.NewByteStreamFromBytes(updatedContent))
		if err != nil {
			t.Fatalf("overwrite PutObject %s failed: %v", firstKey, err)
		}
		readBuf.Reset()
		updatedReadVersion, err := b.GetObject(ctx, "", firstKey, 0, 0, &readBuf)
		if err != nil {
			t.Fatalf("GetObject(%s) after overwrite failed: %v", firstKey, err)
		}
		if want := fmt.Sprintf("%x", sha256.Sum256(updatedContent)); updatedVersion.SHA256 != want || updatedReadVersion.SHA256 != want || updatedVersion.SHA256 == firstVersion.SHA256 {
			t.Errorf("overwritten %s SHA256 put=%q get=%q, want %q (distinct from %q)", firstKey, updatedVersion.SHA256, updatedReadVersion.SHA256, want, firstVersion.SHA256)
		}
		if options.ExpectChangeTag {
			entriesAfter := collectListObjects(t, b.ListObjects(ctx, "", firstKey))
			if len(entriesAfter) != 1 {
				t.Fatalf("ListObjects(%s) after overwrite: entries=%v", firstKey, entriesAfter)
			}
			if tag := entriesAfter[0].ChangeTag; tag == "" || tag != updatedVersion.ChangeTag || tag != updatedReadVersion.ChangeTag || tag == firstVersion.ChangeTag {
				t.Errorf("overwritten %s ChangeTag list=%q put=%q get=%q, want non-empty and distinct from %q", firstKey, tag, updatedVersion.ChangeTag, updatedReadVersion.ChangeTag, firstVersion.ChangeTag)
			}
		}
	})

	t.Run("VolumeIDScoping", func(t *testing.T) {
		vol1 := "vol-conf-1"
		vol2 := "vol-conf-2"
		key := "file.txt"
		data1 := []byte("vol1 content")
		data2 := []byte("vol2 content")

		if _, err := b.PutObject(ctx, vol1, key, blob.NewByteStreamFromBytes(data1)); err != nil {
			t.Fatalf("PutObject vol1 failed: %v", err)
		}
		if _, err := b.PutObject(ctx, vol2, key, blob.NewByteStreamFromBytes(data2)); err != nil {
			t.Fatalf("PutObject vol2 failed: %v", err)
		}

		var buf1 bytes.Buffer
		if _, err := b.GetObject(ctx, vol1, key, 0, 0, &buf1); err != nil {
			t.Fatalf("GetObject vol1 failed: %v", err)
		}
		if !bytes.Equal(buf1.Bytes(), data1) {
			t.Fatalf("vol1 content mismatch: got %q, want %q", buf1.String(), string(data1))
		}

		var buf2 bytes.Buffer
		if _, err := b.GetObject(ctx, vol2, key, 0, 0, &buf2); err != nil {
			t.Fatalf("GetObject vol2 failed: %v", err)
		}
		if !bytes.Equal(buf2.Bytes(), data2) {
			t.Fatalf("vol2 content mismatch: got %q, want %q", buf2.String(), string(data2))
		}
	})
}
