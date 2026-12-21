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
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

func TestFileKeyProviderRotationAndTamper(t *testing.T) {
	keyV1 := makeTestKey(0x11)
	keyV2 := makeTestKey(0x22)
	keyPath := filepath.Join(t.TempDir(), "keys.json")

	writeKeyFile(t, keyPath, "kek-v1", map[string][KeySize]byte{"kek-v1": keyV1})
	providerV1, err := LoadFileKeyProvider(keyPath)
	if err != nil {
		t.Fatalf("LoadFileKeyProvider(v1) failed: %v", err)
	}
	if providerV1.PrimaryKeyID() != "kek-v1" {
		t.Fatalf("PrimaryKeyID() = %q, want %q", providerV1.PrimaryKeyID(), "kek-v1")
	}

	dek := makeTestKey(0xab)
	wrappedKeyID1, wrapped1, err := providerV1.Wrap(dek[:])
	if err != nil {
		t.Fatalf("Wrap() failed: %v", err)
	}
	if wrappedKeyID1 != "kek-v1" {
		t.Fatalf("Wrap() keyID = %q, want %q", wrappedKeyID1, "kek-v1")
	}
	_, wrapped1Again, err := providerV1.Wrap(dek[:])
	if err != nil {
		t.Fatalf("second Wrap() failed: %v", err)
	}
	if bytes.Equal(wrapped1, wrapped1Again) {
		t.Fatalf("Wrap() reused nonce across calls")
	}

	// Rotate primary to kek-v2 while keeping kek-v1 for zero-rewrite decryption.
	writeKeyFile(t, keyPath, "kek-v2", map[string][KeySize]byte{
		"kek-v1": keyV1,
		"kek-v2": keyV2,
		"alias":  keyV1,
	})
	providerV2, err := LoadFileKeyProvider(keyPath)
	if err != nil {
		t.Fatalf("LoadFileKeyProvider(v2) failed: %v", err)
	}
	if providerV2.PrimaryKeyID() != "kek-v2" {
		t.Fatalf("PrimaryKeyID() = %q, want %q", providerV2.PrimaryKeyID(), "kek-v2")
	}

	unwrappedOld, err := providerV2.Unwrap(wrappedKeyID1, wrapped1)
	if err != nil {
		t.Fatalf("Unwrap(old key) failed: %v", err)
	}
	if !bytes.Equal(unwrappedOld, dek[:]) {
		t.Fatalf("Unwrap(old key) mismatch")
	}

	wrappedKeyID2, wrapped2, err := providerV2.Wrap(dek[:])
	if err != nil {
		t.Fatalf("Wrap(v2) failed: %v", err)
	}
	if wrappedKeyID2 != "kek-v2" {
		t.Fatalf("Wrap(v2) keyID = %q, want %q", wrappedKeyID2, "kek-v2")
	}
	unwrappedNew, err := providerV2.Unwrap(wrappedKeyID2, wrapped2)
	if err != nil {
		t.Fatalf("Unwrap(v2) failed: %v", err)
	}
	if !bytes.Equal(unwrappedNew, dek[:]) {
		t.Fatalf("Unwrap(v2) mismatch")
	}

	// Tamper checks: wrong keyID (even with identical key bytes), unknown keyID, flipped bytes, truncated.
	if _, err := providerV2.Unwrap("alias", wrapped1); err == nil {
		t.Errorf("Unwrap with aliased keyID succeeded, want error (keyID bound as AAD)")
	}
	if _, err := providerV2.Unwrap("kek-v2", wrapped1); err == nil {
		t.Errorf("Unwrap with wrong keyID succeeded, want error")
	}
	if _, err := providerV2.Unwrap("unknown", wrapped1); err == nil {
		t.Errorf("Unwrap with unknown keyID succeeded, want error")
	}
	if _, err := providerV2.Unwrap("kek-v1", wrapped1[:10]); err == nil {
		t.Errorf("Unwrap with truncated ciphertext succeeded, want error")
	}
	for _, index := range []int{0, 12, len(wrapped1) - 1} {
		corrupted := bytes.Clone(wrapped1)
		corrupted[index] ^= 0x01
		if _, err := providerV2.Unwrap("kek-v1", corrupted); err == nil {
			t.Errorf("Unwrap with flipped byte at %d succeeded, want error", index)
		}
	}
}

func TestLoadFileKeyProviderErrors(t *testing.T) {
	validKey := base64.StdEncoding.EncodeToString(make([]byte, KeySize))
	shortKey := base64.StdEncoding.EncodeToString(make([]byte, 16))

	cases := []struct {
		name    string
		content string
	}{
		{name: "empty file", content: ""},
		{name: "unknown field", content: `{"primary_key_id":"k1","keys":{"k1":"` + validKey + `"},"extra":true}`},
		{name: "trailing garbage", content: `{"primary_key_id":"k1","keys":{"k1":"` + validKey + `"}}{}`},
		{name: "missing primary", content: `{"primary_key_id":"missing","keys":{"k1":"` + validKey + `"}}`},
		{name: "empty primary", content: `{"primary_key_id":"","keys":{"k1":"` + validKey + `"}}`},
		{name: "empty key id", content: `{"primary_key_id":"k1","keys":{"k1":"` + validKey + `","":"` + validKey + `"}}`},
		{name: "bad base64", content: `{"primary_key_id":"k1","keys":{"k1":"!!!not-base64"}}`},
		{name: "wrong key length", content: `{"primary_key_id":"k1","keys":{"k1":"` + shortKey + `"}}`},
	}

	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "keys.json")
			if err := os.WriteFile(path, []byte(testCase.content), 0o600); err != nil {
				t.Fatalf("WriteFile failed: %v", err)
			}
			if _, err := LoadFileKeyProvider(path); err == nil {
				t.Errorf("LoadFileKeyProvider(%s) succeeded, want error", testCase.name)
			}
		})
	}

	if _, err := LoadFileKeyProvider(filepath.Join(t.TempDir(), "nonexistent.json")); err == nil {
		t.Errorf("LoadFileKeyProvider(nonexistent) succeeded, want error")
	}
}

func TestDeriveKeyKnownAnswer(t *testing.T) {
	// RFC 5869 Appendix A.1 (HKDF-SHA256) first 32 bytes of OKM.
	secret := bytes.Repeat([]byte{0x0b}, 22)
	salt, err := hex.DecodeString("000102030405060708090a0b0c")
	if err != nil {
		t.Fatalf("decode salt: %v", err)
	}
	infoBytes, err := hex.DecodeString("f0f1f2f3f4f5f6f7f8f9")
	if err != nil {
		t.Fatalf("decode info: %v", err)
	}
	wantHex := "3cb25f25faacd57a90434f64d0362f2a2d2d0a90cf1a5a4c5db02d56ecc4c5bf"

	got, err := DeriveKey(secret, salt, string(infoBytes))
	if err != nil {
		t.Fatalf("DeriveKey() failed: %v", err)
	}
	if hex.EncodeToString(got[:]) != wantHex {
		t.Fatalf("DeriveKey() = %x, want %s", got, wantHex)
	}

	// Nil salt is valid and domain separation changes the output.
	keyA, err := DeriveKey(secret, nil, "objectfs-v1-stream/a")
	if err != nil {
		t.Fatalf("DeriveKey(nil salt) failed: %v", err)
	}
	keyB, err := DeriveKey(secret, nil, "objectfs-v1-stream/b")
	if err != nil {
		t.Fatalf("DeriveKey(info b) failed: %v", err)
	}
	if keyA == keyB {
		t.Fatalf("DeriveKey produced identical keys for distinct info values")
	}
	if _, err := DeriveKey(nil, salt, "info"); err == nil {
		t.Errorf("DeriveKey(empty secret) succeeded, want error")
	}
}

func makeTestKey(seed byte) [KeySize]byte {
	var key [KeySize]byte
	for i := range key {
		key[i] = seed + byte(i)
	}
	return key
}

func writeKeyFile(t *testing.T, path, primaryKeyID string, keys map[string][KeySize]byte) {
	t.Helper()
	encoded := make(map[string]string, len(keys))
	for keyID, key := range keys {
		encoded[keyID] = base64.StdEncoding.EncodeToString(key[:])
	}
	payload, err := json.Marshal(keyFileDocument{
		PrimaryKeyID: primaryKeyID,
		Keys:         encoded,
	})
	if err != nil {
		t.Fatalf("json.Marshal failed: %v", err)
	}
	if err := os.WriteFile(path, payload, 0o600); err != nil {
		t.Fatalf("WriteFile failed: %v", err)
	}
}
