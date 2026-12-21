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

package sds

import (
	"context"
	"errors"
	"fmt"
	"io"
	"iter"

	"github.com/gke-labs/in-cluster-storage/pkg/crypto/aead"
	"github.com/gke-labs/in-cluster-storage/pkg/objectfs/blob"
	"github.com/gke-labs/in-cluster-storage/pkg/objectstore"
	"github.com/gke-labs/in-cluster-storage/pkg/tempfile"
)

// SnapshotKeyFunc resolves the 256-bit key used to encrypt or decrypt SDS snapshots.
type SnapshotKeyFunc func() ([aead.KeySize]byte, error)

type encryptedSnapshotBackend struct {
	backend objectstore.Backend
	keyID   string
	keyFunc SnapshotKeyFunc
}

// NewEncryptedSnapshotBackend wraps backend so PutObject and GetObject encrypt and
// decrypt SDS snapshot objects with seekable 64 KiB-chunk AES-256-GCM bound to the
// object key as AAD. Returns nil when backend is nil.
func NewEncryptedSnapshotBackend(backend objectstore.Backend, keyID string, keyFunc SnapshotKeyFunc) objectstore.Backend {
	if backend == nil {
		return nil
	}
	return &encryptedSnapshotBackend{
		backend: backend,
		keyID:   keyID,
		keyFunc: keyFunc,
	}
}

func (b *encryptedSnapshotBackend) PutObject(ctx context.Context, volumeID, key string, stream blob.ByteStream) (objectstore.ObjectVersion, error) {
	if stream == nil {
		return objectstore.ObjectVersion{}, errors.New("encrypted snapshot backend: nil byte stream")
	}
	if b.keyFunc == nil {
		return objectstore.ObjectVersion{}, errors.New("encrypted snapshot backend: nil key function")
	}
	if err := stream.Rewind(); err != nil {
		return objectstore.ObjectVersion{}, fmt.Errorf("rewind snapshot stream %q: %w", key, err)
	}
	encryptionKey, err := b.keyFunc()
	if err != nil {
		return objectstore.ObjectVersion{}, err
	}
	defer clear(encryptionKey[:])

	tempFile, err := tempfile.Create("", "sds-encrypted-snapshot-*")
	if err != nil {
		return objectstore.ObjectVersion{}, fmt.Errorf("create encrypted snapshot temp file: %w", err)
	}
	defer tempFile.CloseAndLog(ctx)

	objectKey := objectstore.StorageKey(volumeID, key)
	encryptWriter, err := aead.NewEncryptWriter(tempFile, encryptionKey, b.keyID, objectKey, aead.DefaultChunkSize)
	if err != nil {
		return objectstore.ObjectVersion{}, fmt.Errorf("encrypt snapshot %q: %w", objectKey, err)
	}
	if _, err := io.Copy(encryptWriter, stream); err != nil {
		return objectstore.ObjectVersion{}, fmt.Errorf("encrypt snapshot %q: %w", objectKey, err)
	}
	if err := encryptWriter.Close(); err != nil {
		return objectstore.ObjectVersion{}, fmt.Errorf("finalize encrypted snapshot %q: %w", objectKey, err)
	}
	ciphertextSize, err := tempFile.Seek(0, io.SeekCurrent)
	if err != nil {
		return objectstore.ObjectVersion{}, fmt.Errorf("measure encrypted snapshot %q: %w", objectKey, err)
	}
	if _, err := tempFile.Seek(0, io.SeekStart); err != nil {
		return objectstore.ObjectVersion{}, fmt.Errorf("rewind encrypted snapshot %q: %w", objectKey, err)
	}
	encryptedStream := blob.NewByteStreamFromReadSeekCloser(tempFile, ciphertextSize)
	return b.backend.PutObject(ctx, volumeID, key, encryptedStream)
}

func (b *encryptedSnapshotBackend) GetObject(ctx context.Context, volumeID, key string, offset, length int64, writer io.Writer) (objectstore.ObjectVersion, error) {
	objectKey := objectstore.StorageKey(volumeID, key)
	if offset != 0 || length != 0 {
		return objectstore.ObjectVersion{}, fmt.Errorf("ranged read not supported on encrypted snapshot %q", objectKey)
	}
	if b.keyFunc == nil {
		return objectstore.ObjectVersion{}, errors.New("encrypted snapshot backend: nil key function")
	}

	pipeReader, pipeWriter := io.Pipe()
	getCtx, cancelGet := context.WithCancel(ctx)
	defer cancelGet()

	type getResult struct {
		version objectstore.ObjectVersion
		err     error
	}
	resultChannel := make(chan getResult, 1)
	go func() {
		version, getErr := b.backend.GetObject(getCtx, volumeID, key, 0, 0, pipeWriter)
		closeErr := pipeWriter.CloseWithError(getErr)
		resultChannel <- getResult{version: version, err: errors.Join(getErr, closeErr)}
	}()

	resolveKey := func(headerKeyID string) ([aead.KeySize]byte, error) {
		if headerKeyID != b.keyID {
			return [aead.KeySize]byte{}, fmt.Errorf("unexpected snapshot key id %q, want %q", headerKeyID, b.keyID)
		}
		return b.keyFunc()
	}

	var decryptErr error
	decryptReader, err := aead.NewDecryptReader(pipeReader, resolveKey, objectKey)
	if err != nil {
		decryptErr = fmt.Errorf("decrypt snapshot %q: %w", objectKey, err)
	} else if _, err := io.Copy(writer, decryptReader); err != nil {
		decryptErr = fmt.Errorf("decrypt snapshot %q: %w", objectKey, err)
	}

	closeReaderErr := pipeReader.CloseWithError(decryptErr)
	if decryptErr != nil {
		cancelGet()
	}
	result := <-resultChannel

	if decryptErr != nil {
		if result.err != nil && errors.Is(decryptErr, result.err) {
			return objectstore.ObjectVersion{}, result.err
		}
		return objectstore.ObjectVersion{}, errors.Join(decryptErr, closeReaderErr)
	}
	if result.err != nil {
		return objectstore.ObjectVersion{}, result.err
	}
	if closeReaderErr != nil {
		return objectstore.ObjectVersion{}, closeReaderErr
	}
	return result.version, nil
}

func (b *encryptedSnapshotBackend) DeleteObject(ctx context.Context, volumeID, key string) error {
	return b.backend.DeleteObject(ctx, volumeID, key)
}

func (b *encryptedSnapshotBackend) GetRedirectURL(_ context.Context, _, _ string) (string, error) {
	return "", objectstore.ErrNotSupported
}

func (b *encryptedSnapshotBackend) ListObjects(ctx context.Context, volumeID, prefix string) iter.Seq2[objectstore.ObjectEntry, error] {
	return b.backend.ListObjects(ctx, volumeID, prefix)
}
