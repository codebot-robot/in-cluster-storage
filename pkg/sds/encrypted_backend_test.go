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
	"errors"
	"testing"

	"github.com/gke-labs/in-cluster-storage/pkg/crypto/aead"
	"github.com/gke-labs/in-cluster-storage/pkg/objectfs/blob"
	"github.com/gke-labs/in-cluster-storage/pkg/objectstore"
	"github.com/gke-labs/in-cluster-storage/pkg/objectstore/inmemorystorage"
)

func TestEncryptedSnapshotBackend(t *testing.T) {
	ctx := t.Context()
	rawBackend := inmemorystorage.New()
	keyA := [aead.KeySize]byte{0x21}
	keyB := [aead.KeySize]byte{0x73}

	encryptedA := NewEncryptedSnapshotBackend(rawBackend, "volume-v1", func() ([aead.KeySize]byte, error) { return keyA, nil })
	encryptedB := NewEncryptedSnapshotBackend(rawBackend, "volume-v1", func() ([aead.KeySize]byte, error) { return keyB, nil })

	const (
		objectKey = "streams/11111111-1111-1111-1111-111111111111/snapshots/sqlite/00000000000000000001.sqlite"
		otherKey  = "streams/22222222-2222-2222-2222-222222222222/snapshots/sqlite/00000000000000000001.sqlite"
	)
	plaintext := []byte("secret-filename-alpha/super-sensitive-snapshot-payload")
	inputStream := blob.NewByteStreamFromBytes(plaintext)
	if _, err := encryptedA.PutObject(ctx, "", objectKey, inputStream); err != nil {
		t.Fatalf("PutObject: %v", err)
	}
	if err := inputStream.Close(); err != nil {
		t.Fatalf("close input stream: %v", err)
	}

	var rawCiphertext, decrypted bytes.Buffer
	if _, err := rawBackend.GetObject(ctx, "", objectKey, 0, 0, &rawCiphertext); err != nil {
		t.Fatalf("raw GetObject: %v", err)
	}
	if bytes.Contains(rawCiphertext.Bytes(), []byte("secret-filename-alpha")) {
		t.Fatalf("raw snapshot object leaked plaintext")
	}
	if _, err := encryptedA.GetObject(ctx, "", objectKey, 0, 0, &decrypted); err != nil || !bytes.Equal(decrypted.Bytes(), plaintext) {
		t.Fatalf("encrypted GetObject = (%q, %v), want (%q, nil)", decrypted.Bytes(), err, plaintext)
	}

	var output bytes.Buffer
	if _, err := encryptedB.GetObject(ctx, "", objectKey, 0, 0, &output); err == nil {
		t.Fatalf("expected error decrypting with wrong key")
	}
	copyStream := blob.NewByteStreamFromBytes(rawCiphertext.Bytes())
	if _, err := rawBackend.PutObject(ctx, "", otherKey, copyStream); err != nil {
		t.Fatalf("copy raw ciphertext: %v", err)
	}
	if err := copyStream.Close(); err != nil {
		t.Fatalf("close copy stream: %v", err)
	}
	if _, err := encryptedA.GetObject(ctx, "", otherKey, 0, 0, &output); err == nil {
		t.Fatalf("expected error decrypting ciphertext under wrong object key AAD")
	}
	if _, err := encryptedA.GetObject(ctx, "", objectKey, 1, 10, &output); err == nil {
		t.Fatalf("expected error on ranged read")
	}
	if _, err := encryptedA.GetRedirectURL(ctx, "", objectKey); !errors.Is(err, objectstore.ErrNotSupported) {
		t.Fatalf("GetRedirectURL err = %v, want ErrNotSupported", err)
	}
}
