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

package aead

import (
	"bytes"
	"crypto/aes"
	"crypto/cipher"
	"crypto/hkdf"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
)

// KeySize is the byte length of all 256-bit symmetric keys in this package.
const KeySize = 32

// KeyProvider wraps and unwraps key material using a configured key encryption key ring.
type KeyProvider interface {
	PrimaryKeyID() string
	Wrap(plaintext []byte) (keyID string, wrapped []byte, err error)
	Unwrap(keyID string, wrapped []byte) ([]byte, error)
}

type keyFileDocument struct {
	PrimaryKeyID string            `json:"primary_key_id"`
	Keys         map[string]string `json:"keys"`
}

// FileKeyProvider implements KeyProvider backed by an immutable ring of 256-bit AES-GCM keys.
type FileKeyProvider struct {
	primaryKeyID string
	ciphers      map[string]cipher.AEAD
}

// LoadFileKeyProvider loads a JSON key ring file from path.
func LoadFileKeyProvider(path string) (*FileKeyProvider, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read encryption key file %q: %w", path, err)
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	var document keyFileDocument
	if err := decoder.Decode(&document); err != nil {
		return nil, fmt.Errorf("parse encryption key file %q: %w", path, err)
	}
	if err := decoder.Decode(&struct{}{}); err != io.EOF {
		return nil, fmt.Errorf("parse encryption key file %q: unexpected trailing content", path)
	}
	keys := make(map[string][KeySize]byte, len(document.Keys))
	for keyID, encodedKey := range document.Keys {
		rawKey, err := base64.StdEncoding.DecodeString(encodedKey)
		if err != nil {
			return nil, fmt.Errorf("decode key %q in %q: %w", keyID, path, err)
		}
		if len(rawKey) != KeySize {
			return nil, fmt.Errorf("key %q in %q has length %d, want %d", keyID, path, len(rawKey), KeySize)
		}
		var key [KeySize]byte
		copy(key[:], rawKey)
		keys[keyID] = key
	}
	return NewFileKeyProvider(document.PrimaryKeyID, keys)
}

// NewFileKeyProvider constructs a FileKeyProvider from an explicit primary key ID and 256-bit key map.
func NewFileKeyProvider(primaryKeyID string, keys map[string][KeySize]byte) (*FileKeyProvider, error) {
	if primaryKeyID == "" {
		return nil, errors.New("primary key id must not be empty")
	}
	if _, ok := keys[primaryKeyID]; !ok {
		return nil, fmt.Errorf("primary key id %q not found in key set", primaryKeyID)
	}
	ciphers := make(map[string]cipher.AEAD, len(keys))
	for keyID, key := range keys {
		if keyID == "" {
			return nil, errors.New("key id must not be empty")
		}
		aeadCipher, err := newAES256GCM(key)
		if err != nil {
			return nil, err
		}
		ciphers[keyID] = aeadCipher
	}
	return &FileKeyProvider{primaryKeyID: primaryKeyID, ciphers: ciphers}, nil
}

// PrimaryKeyID returns the identifier of the key currently used by Wrap.
func (p *FileKeyProvider) PrimaryKeyID() string { return p.primaryKeyID }

// Wrap encrypts plaintext under the primary key using AES-256-GCM with a random 12-byte nonce.
func (p *FileKeyProvider) Wrap(plaintext []byte) (string, []byte, error) {
	aeadCipher := p.ciphers[p.primaryKeyID]
	nonceSize := aeadCipher.NonceSize()
	wrapped := make([]byte, nonceSize, nonceSize+len(plaintext)+aeadCipher.Overhead())
	if _, err := rand.Read(wrapped); err != nil {
		return "", nil, fmt.Errorf("generate wrap nonce: %w", err)
	}
	return p.primaryKeyID, aeadCipher.Seal(wrapped, wrapped[:nonceSize], plaintext, []byte(p.primaryKeyID)), nil
}

// Unwrap decrypts wrapped key material using the configured key identified by keyID.
func (p *FileKeyProvider) Unwrap(keyID string, wrapped []byte) ([]byte, error) {
	aeadCipher, ok := p.ciphers[keyID]
	if !ok {
		return nil, fmt.Errorf("unknown encryption key id %q", keyID)
	}
	nonceSize := aeadCipher.NonceSize()
	if len(wrapped) < nonceSize+aeadCipher.Overhead() {
		return nil, fmt.Errorf("wrapped key for %q too short: %d bytes", keyID, len(wrapped))
	}
	destination := make([]byte, 0, len(wrapped)-nonceSize-aeadCipher.Overhead())
	plaintext, err := aeadCipher.Open(destination, wrapped[:nonceSize], wrapped[nonceSize:], []byte(keyID))
	if err != nil {
		return nil, fmt.Errorf("unwrap key with %q: %w", keyID, err)
	}
	return plaintext, nil
}

// DeriveKey derives a 256-bit key using HKDF-SHA256 from secret, optional salt, and info.
func DeriveKey(secret, salt []byte, info string) ([KeySize]byte, error) {
	if len(secret) == 0 {
		return [KeySize]byte{}, errors.New("hkdf secret must not be empty")
	}
	derived, err := hkdf.Key(sha256.New, secret, salt, info, KeySize)
	if err != nil {
		return [KeySize]byte{}, fmt.Errorf("derive key: %w", err)
	}
	var key [KeySize]byte
	copy(key[:], derived)
	return key, nil
}

func newAES256GCM(key [KeySize]byte) (cipher.AEAD, error) {
	blockCipher, err := aes.NewCipher(key[:])
	if err != nil {
		return nil, fmt.Errorf("create aes cipher: %w", err)
	}
	aeadCipher, err := cipher.NewGCM(blockCipher)
	if err != nil {
		return nil, fmt.Errorf("create aes-gcm cipher: %w", err)
	}
	return aeadCipher, nil
}
