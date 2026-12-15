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

package inmemorystorage

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"iter"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gke-labs/in-cluster-storage/pkg/objectfs/blob"
	"github.com/gke-labs/in-cluster-storage/pkg/objectstore/internal/storeerrors"
)

type memoryObject struct {
	data      []byte
	modTime   time.Time
	changeTag string
}

// Backend is an in-memory implementation of ObjectStorageBackend.
type Backend struct {
	mu            sync.RWMutex
	nextChangeTag uint64
	objects       map[string]memoryObject // key: volumeID + "/" + key
}

// New creates a new in-memory object storage backend.
func New() *Backend {
	return &Backend{
		objects: make(map[string]memoryObject),
	}
}

// NewMemoryBackend creates a new in-memory object storage backend (alias for backwards compatibility).
func NewMemoryBackend() *Backend {
	return New()
}

func (backend *Backend) storageKey(volumeID, key string) string {
	if volumeID == "" || strings.HasPrefix(key, "volumes/") || strings.HasPrefix(key, "blobs/") {
		return key
	}
	return fmt.Sprintf("%s/%s", volumeID, key)
}

func (backend *Backend) PutObject(ctx context.Context, volumeID, key string, stream blob.ByteStream) (blob.ObjectVersion, error) {
	backend.mu.Lock()
	defer backend.mu.Unlock()

	storageKey := backend.storageKey(volumeID, key)
	if err := stream.Rewind(); err != nil {
		return blob.ObjectVersion{}, err
	}
	data, err := io.ReadAll(stream)
	if err != nil {
		return blob.ObjectVersion{}, err
	}
	sum := sha256.Sum256(data)
	backend.nextChangeTag++
	changeTag := strconv.FormatUint(backend.nextChangeTag, 10)
	backend.objects[storageKey] = memoryObject{
		data:      data,
		modTime:   time.Now().UTC(),
		changeTag: changeTag,
	}

	return blob.ObjectVersion{
		SHA256:    hex.EncodeToString(sum[:]),
		ChangeTag: changeTag,
	}, nil
}

func (backend *Backend) GetObject(ctx context.Context, volumeID, key string, offset, length int64, w io.Writer) (blob.ObjectVersion, error) {
	backend.mu.RLock()
	defer backend.mu.RUnlock()

	storageKey := backend.storageKey(volumeID, key)
	obj, ok := backend.objects[storageKey]
	if !ok {
		return blob.ObjectVersion{}, fmt.Errorf("object %s not found in volume %s: %w", key, volumeID, storeerrors.ErrNotFound)
	}

	ranged := offset > 0 || length > 0
	total := int64(len(obj.data))
	if offset >= total {
		version := blob.ObjectVersion{ChangeTag: obj.changeTag}
		if !ranged {
			emptySum := sha256.Sum256(nil)
			version.SHA256 = hex.EncodeToString(emptySum[:])
		}
		return version, nil
	}
	end := offset + length
	if length <= 0 || end > total {
		end = total
	}

	slice := obj.data[offset:end]
	if _, err := w.Write(slice); err != nil {
		return blob.ObjectVersion{}, err
	}
	version := blob.ObjectVersion{ChangeTag: obj.changeTag}
	if !ranged {
		sum := sha256.Sum256(slice)
		version.SHA256 = hex.EncodeToString(sum[:])
	}
	return version, nil
}

func (backend *Backend) DeleteObject(ctx context.Context, volumeID, key string) error {
	backend.mu.Lock()
	defer backend.mu.Unlock()

	storageKey := backend.storageKey(volumeID, key)
	delete(backend.objects, storageKey)
	return nil
}

func (backend *Backend) GetRedirectURL(ctx context.Context, volumeID, key string) (string, error) {
	// For memory backend or when direct redirect is not used, returns empty string.
	return "", nil
}

func (backend *Backend) ListObjects(ctx context.Context, volumeID, prefix string) iter.Seq2[blob.ObjectEntry, error] {
	return func(yield func(blob.ObjectEntry, error) bool) {
		if err := ctx.Err(); err != nil {
			yield(blob.ObjectEntry{}, err)
			return
		}
		backend.mu.RLock()
		fullPrefix := backend.storageKey(volumeID, prefix)
		var matches []blob.ObjectEntry
		for storageKey, object := range backend.objects {
			if strings.HasPrefix(storageKey, fullPrefix) {
				matches = append(matches, blob.ObjectEntry{
					Key:          storageKey,
					Size:         int64(len(object.data)),
					LastModified: object.modTime,
					ChangeTag:    object.changeTag,
				})
			}
		}
		backend.mu.RUnlock()

		sort.Slice(matches, func(firstIndex, secondIndex int) bool {
			return matches[firstIndex].Key < matches[secondIndex].Key
		})
		for _, entry := range matches {
			if err := ctx.Err(); err != nil {
				yield(blob.ObjectEntry{}, err)
				return
			}
			if !yield(entry, nil) {
				return
			}
		}
	}
}
