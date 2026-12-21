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
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"

	"golang.org/x/crypto/chacha20poly1305"
)

const (
	// RecordEnvelopeVersion is the wire version for per-record AEAD envelopes.
	RecordEnvelopeVersion byte = 1

	// AlgorithmPlaintext indicates an unencrypted payload.
	AlgorithmPlaintext byte = 0
	// AlgorithmAES256GCM indicates AES-256-GCM.
	AlgorithmAES256GCM byte = 1
	// AlgorithmXChaCha20Poly1305 indicates XChaCha20-Poly1305.
	AlgorithmXChaCha20Poly1305 byte = 3

	recordHeaderSize      = 4
	recordMinEnvelopeSize = recordHeaderSize + chacha20poly1305.NonceSizeX + chacha20poly1305.Overhead
)

// SealRecord encrypts plaintext into a versioned XChaCha20-Poly1305 envelope with a random 24-byte nonce.
// Wire format: Version(1B) | Algorithm(1B) | KeyVersion(2B BE) | Nonce(24B) | Ciphertext || Tag(16B).
func SealRecord(key [KeySize]byte, keyVersion uint16, aad, plaintext []byte) ([]byte, error) {
	aeadCipher, err := chacha20poly1305.NewX(key[:])
	if err != nil {
		return nil, fmt.Errorf("create xchacha20-poly1305 cipher: %w", err)
	}
	prefixSize := recordHeaderSize + chacha20poly1305.NonceSizeX
	envelope := make([]byte, prefixSize, prefixSize+len(plaintext)+chacha20poly1305.Overhead)
	envelope[0] = RecordEnvelopeVersion
	envelope[1] = AlgorithmXChaCha20Poly1305
	binary.BigEndian.PutUint16(envelope[2:4], keyVersion)
	if _, err := rand.Read(envelope[recordHeaderSize:prefixSize]); err != nil {
		return nil, fmt.Errorf("generate record nonce: %w", err)
	}
	fullAAD := buildRecordAAD(envelope[:recordHeaderSize], aad)
	return aeadCipher.Seal(envelope, envelope[recordHeaderSize:prefixSize], plaintext, fullAAD), nil
}

// OpenRecord authenticates and decrypts an XChaCha20-Poly1305 record envelope produced by SealRecord.
func OpenRecord(keys func(keyVersion uint16) ([KeySize]byte, bool), aad, envelope []byte) ([]byte, error) {
	if keys == nil {
		return nil, errors.New("record key resolver must not be nil")
	}
	if len(envelope) < recordMinEnvelopeSize {
		return nil, fmt.Errorf("record envelope too short: %d bytes", len(envelope))
	}
	if envelope[0] != RecordEnvelopeVersion {
		return nil, fmt.Errorf("unsupported record envelope version %d", envelope[0])
	}
	if envelope[1] != AlgorithmXChaCha20Poly1305 {
		return nil, fmt.Errorf("unsupported record envelope algorithm %d", envelope[1])
	}
	keyVersion := binary.BigEndian.Uint16(envelope[2:4])
	key, ok := keys(keyVersion)
	if !ok {
		return nil, fmt.Errorf("unknown record key version %d", keyVersion)
	}
	aeadCipher, err := chacha20poly1305.NewX(key[:])
	if err != nil {
		return nil, fmt.Errorf("create xchacha20-poly1305 cipher: %w", err)
	}
	prefixSize := recordHeaderSize + chacha20poly1305.NonceSizeX
	fullAAD := buildRecordAAD(envelope[:recordHeaderSize], aad)
	destination := make([]byte, 0, len(envelope)-prefixSize-chacha20poly1305.Overhead)
	plaintext, err := aeadCipher.Open(destination, envelope[recordHeaderSize:prefixSize], envelope[prefixSize:], fullAAD)
	if err != nil {
		return nil, fmt.Errorf("open record envelope: %w", err)
	}
	return plaintext, nil
}

func buildRecordAAD(header, callerAAD []byte) []byte {
	fullAAD := make([]byte, len(header)+len(callerAAD))
	copy(fullAAD, header)
	copy(fullAAD[len(header):], callerAAD)
	return fullAAD
}
