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

package client

import (
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/gke-labs/in-cluster-storage/pkg/crypto/aead"
	"github.com/gke-labs/in-cluster-storage/pkg/wal"
	"github.com/google/uuid"
)

const (
	// recordAADSize is the fixed byte length of the per-record AAD: streamID (16B) || streamSeq (8B BE).
	recordAADSize = 16 + 8

	// recordEnvelopeOverhead is the exact byte overhead added by aead.SealRecord:
	// header (4B) + XChaCha20-Poly1305 nonce (24B) + Poly1305 tag (16B).
	recordEnvelopeOverhead = 4 + 24 + 16
)

// EncryptionConfig configures client-side per-record XChaCha20-Poly1305 encryption.
type EncryptionConfig struct {
	KeyVersion uint16
	ActiveKey  [aead.KeySize]byte
	// ResolveKey resolves a key version to its 256-bit key for decryption.
	// Implementations must be safe for concurrent calls.
	ResolveKey func(keyVersion uint16) ([aead.KeySize]byte, bool)
}

type encryptionOptions struct {
	canEncrypt bool
	config     EncryptionConfig
}

// WithEncryption configures client-side per-record XChaCha20-Poly1305 encryption.
// Payloads are sealed before writing to local segments and sending to streamserver,
// and decrypted on recovery, divergence checks, and tail reads.
func WithEncryption(config EncryptionConfig) Option {
	return func(o *options) {
		o.encryption = &encryptionOptions{
			canEncrypt: true,
			config:     config,
		}
	}
}

// WithTailEncryption configures read-only per-record XChaCha20-Poly1305 decryption
// for TailStream and TailStreamRecords callers.
func WithTailEncryption(resolveKey func(keyVersion uint16) ([aead.KeySize]byte, bool)) Option {
	return func(o *options) {
		o.encryption = &encryptionOptions{
			config: EncryptionConfig{ResolveKey: resolveKey},
		}
	}
}

func (e *encryptionOptions) validateForOpen() error {
	if e == nil {
		return nil
	}
	if !e.canEncrypt {
		return errors.New("walclient: Open requires WithEncryption, not WithTailEncryption")
	}
	if e.config.ResolveKey == nil {
		return errors.New("walclient: encryption ResolveKey must not be nil")
	}
	resolvedKey, ok := e.config.ResolveKey(e.config.KeyVersion)
	if !ok {
		return fmt.Errorf("walclient: encryption ResolveKey does not resolve active key version %d", e.config.KeyVersion)
	}
	if resolvedKey != e.config.ActiveKey {
		return fmt.Errorf("walclient: encryption ResolveKey key for active version %d does not match ActiveKey", e.config.KeyVersion)
	}
	return nil
}

func (e *encryptionOptions) validateForTail() error {
	if e == nil {
		return nil
	}
	if e.config.ResolveKey == nil {
		return errors.New("walclient: encryption ResolveKey must not be nil")
	}
	return nil
}

func (e *encryptionOptions) verifyRecoveredRecords(streamID uuid.UUID, records []*wal.ClientRecord) error {
	if e == nil {
		return nil
	}
	for _, record := range records {
		if record.StreamID != streamID {
			return fmt.Errorf("recovered WAL record %d belongs to stream %s, want %s", record.StreamSeq, record.StreamID, streamID)
		}
		if _, err := openRecordPayload(e.config.ResolveKey, streamID, record.StreamSeq, record.Payload); err != nil {
			return fmt.Errorf("decrypt recovered WAL record %d: %w", record.StreamSeq, err)
		}
	}
	return nil
}

func buildRecordAAD(streamID uuid.UUID, streamSeq uint64) [recordAADSize]byte {
	var aad [recordAADSize]byte
	copy(aad[:16], streamID[:])
	binary.BigEndian.PutUint64(aad[16:24], streamSeq)
	return aad
}

func sealRecordPayload(encryption *encryptionOptions, streamID uuid.UUID, streamSeq uint64, plaintext []byte) ([]byte, error) {
	aad := buildRecordAAD(streamID, streamSeq)
	sealed, err := aead.SealRecord(encryption.config.ActiveKey, encryption.config.KeyVersion, aad[:], plaintext)
	if err != nil {
		return nil, fmt.Errorf("seal WAL record (stream=%s seq=%d): %w", streamID, streamSeq, err)
	}
	return sealed, nil
}

func openRecordPayload(resolveKey func(keyVersion uint16) ([aead.KeySize]byte, bool), streamID uuid.UUID, streamSeq uint64, envelope []byte) ([]byte, error) {
	aad := buildRecordAAD(streamID, streamSeq)
	plaintext, err := aead.OpenRecord(resolveKey, aad[:], envelope)
	if err != nil {
		return nil, fmt.Errorf("open WAL record (stream=%s seq=%d): %w", streamID, streamSeq, err)
	}
	return plaintext, nil
}
