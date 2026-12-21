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
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"iter"

	"github.com/gke-labs/in-cluster-storage/pkg/crypto/aead"
	"github.com/gke-labs/in-cluster-storage/pkg/errutil"
	"github.com/gke-labs/in-cluster-storage/pkg/objectfs/blob"
	"github.com/gke-labs/in-cluster-storage/pkg/objectstore"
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
	plaintext, err := io.ReadAll(stream)
	if err != nil {
		return objectstore.ObjectVersion{}, fmt.Errorf("read snapshot stream %q: %w", key, err)
	}
	encryptionKey, err := b.keyFunc()
	if err != nil {
		return objectstore.ObjectVersion{}, err
	}
	defer clear(encryptionKey[:])

	objectKey := objectstore.StorageKey(volumeID, key)
	ciphertext, err := aead.EncryptObject(encryptionKey, b.keyID, objectKey, plaintext)
	if err != nil {
		return objectstore.ObjectVersion{}, fmt.Errorf("encrypt snapshot %q: %w", objectKey, err)
	}
	encryptedStream := blob.NewByteStreamFromBytes(ciphertext)
	defer errutil.CloseAndLog(encryptedStream, "encrypted snapshot stream")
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
	var ciphertextBuffer bytes.Buffer
	version, err := b.backend.GetObject(ctx, volumeID, key, 0, 0, &ciphertextBuffer)
	if err != nil {
		return objectstore.ObjectVersion{}, err
	}
	encryptionKey, err := b.keyFunc()
	if err != nil {
		return objectstore.ObjectVersion{}, err
	}
	defer clear(encryptionKey[:])

	resolveKey := func(headerKeyID string) ([aead.KeySize]byte, error) {
		if headerKeyID != b.keyID {
			return [aead.KeySize]byte{}, fmt.Errorf("unexpected snapshot key id %q, want %q", headerKeyID, b.keyID)
		}
		return encryptionKey, nil
	}
	plaintext, err := aead.DecryptObject(resolveKey, objectKey, ciphertextBuffer.Bytes())
	if err != nil {
		return objectstore.ObjectVersion{}, fmt.Errorf("decrypt snapshot %q: %w", objectKey, err)
	}
	if _, err := writer.Write(plaintext); err != nil {
		return objectstore.ObjectVersion{}, fmt.Errorf("write decrypted snapshot %q: %w", objectKey, err)
	}
	return version, nil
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
