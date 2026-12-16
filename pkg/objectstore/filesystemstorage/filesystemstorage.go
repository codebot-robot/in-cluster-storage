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

package filesystemstorage

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"iter"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/gke-labs/in-cluster-storage/pkg/errutil"
	"github.com/gke-labs/in-cluster-storage/pkg/objectfs/blob"
	"github.com/gke-labs/in-cluster-storage/pkg/objectstore/internal/storeerrors"
	"github.com/gke-labs/in-cluster-storage/pkg/tempfile"
)

var (
	// ErrNotSupported is returned when an operation is not supported by the backend.
	ErrNotSupported = errors.New("operation not supported by backend")
)

// Backend is a local filesystem implementation of ObjectStorageBackend.
type Backend struct {
	rootDir string
}

// New creates a new filesystem-backed object storage backend rooted at rootDir.
func New(rootDir string) (*Backend, error) {
	if rootDir == "" {
		return nil, errors.New("root directory cannot be empty")
	}
	absDir, err := filepath.Abs(rootDir)
	if err != nil {
		return nil, fmt.Errorf("failed to resolve absolute path for %s: %w", rootDir, err)
	}
	if err := os.MkdirAll(absDir, 0755); err != nil {
		return nil, fmt.Errorf("failed to create root directory %s: %w", absDir, err)
	}
	return &Backend{
		rootDir: absDir,
	}, nil
}

func (b *Backend) storageKey(volumeID, key string) string {
	if volumeID == "" || strings.HasPrefix(key, "volumes/") || strings.HasPrefix(key, "blobs/") {
		return key
	}
	return fmt.Sprintf("%s/%s", volumeID, key)
}

func (b *Backend) objectPath(volumeID, key string) string {
	k := b.storageKey(volumeID, key)
	return filepath.Join(b.rootDir, filepath.FromSlash(k))
}

func (b *Backend) PutObject(ctx context.Context, volumeID, key string, stream blob.ByteStream) (blob.ObjectVersion, error) {
	targetPath := b.objectPath(volumeID, key)
	dir := filepath.Dir(targetPath)
	if err := os.MkdirAll(dir, 0755); err != nil {
		return blob.ObjectVersion{}, fmt.Errorf("failed to create directory %s: %w", dir, err)
	}

	tempFile, err := tempfile.Create(dir, ".tmp-upload-*")
	if err != nil {
		return blob.ObjectVersion{}, fmt.Errorf("failed to create temp file in %s: %w", dir, err)
	}
	defer tempFile.CloseAndLog(ctx)

	if err := stream.Rewind(); err != nil {
		return blob.ObjectVersion{}, fmt.Errorf("failed to rewind stream: %w", err)
	}

	hasher := sha256.New()
	multiWriter := io.MultiWriter(tempFile, hasher)
	if _, err := io.Copy(multiWriter, stream); err != nil {
		return blob.ObjectVersion{}, fmt.Errorf("failed to write object data: %w", err)
	}

	if err := tempFile.Sync(); err != nil {
		return blob.ObjectVersion{}, fmt.Errorf("failed to fsync temp file: %w", err)
	}

	if err := tempFile.RenameTo(targetPath); err != nil {
		return blob.ObjectVersion{}, fmt.Errorf("failed to rename temp file to %s: %w", targetPath, err)
	}

	if err := tempFile.Close(); err != nil {
		return blob.ObjectVersion{}, fmt.Errorf("failed to close temp file: %w", err)
	}

	return blob.ObjectVersion{
		SHA256: hex.EncodeToString(hasher.Sum(nil)),
	}, nil
}

func (b *Backend) GetObject(ctx context.Context, volumeID, key string, offset, length int64, w io.Writer) (blob.ObjectVersion, error) {
	targetPath := b.objectPath(volumeID, key)
	f, err := os.Open(targetPath)
	if err != nil {
		if os.IsNotExist(err) {
			return blob.ObjectVersion{}, fmt.Errorf("object %s not found in volume %s: %w: %w", key, volumeID, storeerrors.ErrNotFound, err)
		}
		return blob.ObjectVersion{}, err
	}
	defer errutil.CloseAndLog(f, "backend object file")

	st, err := f.Stat()
	if err != nil {
		return blob.ObjectVersion{}, err
	}

	ranged := offset > 0 || length > 0
	total := st.Size()
	if offset >= total {
		if ranged {
			return blob.ObjectVersion{}, nil
		}
		emptySum := sha256.Sum256(nil)
		return blob.ObjectVersion{SHA256: hex.EncodeToString(emptySum[:])}, nil
	}
	if offset > 0 {
		if _, err := f.Seek(offset, io.SeekStart); err != nil {
			return blob.ObjectVersion{}, err
		}
	}

	end := offset + length
	if length <= 0 || end > total {
		length = total - offset
	}

	if ranged {
		if _, err := io.CopyN(w, f, length); err != nil {
			return blob.ObjectVersion{}, err
		}
		return blob.ObjectVersion{}, nil
	}
	hasher := sha256.New()
	if _, err := io.CopyN(io.MultiWriter(w, hasher), f, length); err != nil {
		return blob.ObjectVersion{}, err
	}
	return blob.ObjectVersion{SHA256: hex.EncodeToString(hasher.Sum(nil))}, nil
}

func (b *Backend) DeleteObject(ctx context.Context, volumeID, key string) error {
	targetPath := b.objectPath(volumeID, key)
	if err := os.Remove(targetPath); err != nil && !os.IsNotExist(err) {
		return err
	}
	return nil
}

func (b *Backend) GetRedirectURL(ctx context.Context, volumeID, key string) (string, error) {
	return "", ErrNotSupported
}

func dirEntrySortKey(entry os.DirEntry) string {
	if entry.IsDir() {
		return entry.Name() + "/"
	}
	return entry.Name()
}

func (backend *Backend) ListObjects(ctx context.Context, volumeID, prefix string) iter.Seq2[blob.ObjectEntry, error] {
	return func(yield func(blob.ObjectEntry, error) bool) {
		fullPrefix := backend.storageKey(volumeID, prefix)

		var walkDir func(directoryPath, directoryPrefix string) bool
		walkDir = func(directoryPath, directoryPrefix string) bool {
			if err := ctx.Err(); err != nil {
				yield(blob.ObjectEntry{}, err)
				return false
			}
			dirEntries, err := os.ReadDir(directoryPath)
			if err != nil {
				if os.IsNotExist(err) {
					return true
				}
				yield(blob.ObjectEntry{}, err)
				return false
			}
			slices.SortFunc(dirEntries, func(first, second os.DirEntry) int {
				return strings.Compare(dirEntrySortKey(first), dirEntrySortKey(second))
			})
			for _, dirEntry := range dirEntries {
				if err := ctx.Err(); err != nil {
					yield(blob.ObjectEntry{}, err)
					return false
				}
				name := dirEntry.Name()
				if dirEntry.IsDir() {
					subPrefix := directoryPrefix + name + "/"
					if !strings.HasPrefix(subPrefix, fullPrefix) && !strings.HasPrefix(fullPrefix, subPrefix) {
						continue
					}
					if !walkDir(filepath.Join(directoryPath, name), subPrefix) {
						return false
					}
					continue
				}
				if strings.HasPrefix(name, ".tmp-upload-") {
					continue
				}
				key := directoryPrefix + name
				if !strings.HasPrefix(key, fullPrefix) {
					continue
				}
				fileInfo, err := dirEntry.Info()
				if err != nil {
					if os.IsNotExist(err) {
						continue
					}
					yield(blob.ObjectEntry{}, err)
					return false
				}
				entry := blob.ObjectEntry{
					Key:          key,
					Size:         fileInfo.Size(),
					LastModified: fileInfo.ModTime(),
				}
				if !yield(entry, nil) {
					return false
				}
			}
			return true
		}

		walkDir(backend.rootDir, "")
	}
}
