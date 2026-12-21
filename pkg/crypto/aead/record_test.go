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
	"encoding/binary"
	"testing"

	"golang.org/x/crypto/chacha20poly1305"
)

func TestRecordRoundTripAndKnownAnswer(t *testing.T) {
	keyV1 := makeTestKey(0x30)
	keyV2 := makeTestKey(0x40)
	resolver := func(keyVersion uint16) ([KeySize]byte, bool) {
		switch keyVersion {
		case 1:
			return keyV1, true
		case 2:
			return keyV2, true
		default:
			return [KeySize]byte{}, false
		}
	}

	aad := []byte("stream-uuid-1/seq-42")
	for _, plaintext := range [][]byte{{}, []byte("a"), []byte("mutation payload with inline file data")} {
		envelope1, err := SealRecord(keyV1, 1, aad, plaintext)
		if err != nil {
			t.Fatalf("SealRecord() failed: %v", err)
		}
		if wantLength := 4 + chacha20poly1305.NonceSizeX + len(plaintext) + chacha20poly1305.Overhead; len(envelope1) != wantLength {
			t.Fatalf("len(envelope) = %d, want %d", len(envelope1), wantLength)
		}
		if envelope1[0] != RecordEnvelopeVersion || envelope1[1] != AlgorithmXChaCha20Poly1305 {
			t.Fatalf("unexpected header prefix: version=%d algorithm=%d", envelope1[0], envelope1[1])
		}
		if gotVersion := binary.BigEndian.Uint16(envelope1[2:4]); gotVersion != 1 {
			t.Fatalf("header keyVersion = %d, want 1", gotVersion)
		}

		envelope2, err := SealRecord(keyV2, 2, aad, plaintext)
		if err != nil {
			t.Fatalf("SealRecord(v2) failed: %v", err)
		}
		if bytes.Equal(envelope1[4:28], envelope2[4:28]) {
			t.Fatalf("SealRecord reused 24-byte nonce")
		}

		for _, envelope := range [][]byte{envelope1, envelope2} {
			opened, err := OpenRecord(resolver, aad, envelope)
			if err != nil {
				t.Fatalf("OpenRecord() failed: %v", err)
			}
			if !bytes.Equal(opened, plaintext) {
				t.Fatalf("OpenRecord() = %q, want %q", opened, plaintext)
			}
		}
	}

	// Known-answer wire-format test: construct an envelope directly from chacha20poly1305.NewX
	// with fixed nonce and verify OpenRecord decodes the exact wire specification.
	var fixedNonce [chacha20poly1305.NonceSizeX]byte
	for i := range fixedNonce {
		fixedNonce[i] = byte(i + 1)
	}
	header := []byte{RecordEnvelopeVersion, AlgorithmXChaCha20Poly1305, 0x00, 0x02}
	fullAAD := append(bytes.Clone(header), aad...)
	aeadCipher, err := chacha20poly1305.NewX(keyV2[:])
	if err != nil {
		t.Fatalf("chacha20poly1305.NewX failed: %v", err)
	}
	wantPlaintext := []byte("known-answer record")
	wireEnvelope := append(bytes.Clone(header), fixedNonce[:]...)
	wireEnvelope = aeadCipher.Seal(wireEnvelope, fixedNonce[:], wantPlaintext, fullAAD)

	gotPlaintext, err := OpenRecord(resolver, aad, wireEnvelope)
	if err != nil {
		t.Fatalf("OpenRecord(known-answer) failed: %v", err)
	}
	if !bytes.Equal(gotPlaintext, wantPlaintext) {
		t.Fatalf("OpenRecord(known-answer) = %q, want %q", gotPlaintext, wantPlaintext)
	}
}

func TestRecordTamper(t *testing.T) {
	key := makeTestKey(0x55)
	// Return the same key for every keyVersion so a KeyVersion bit-flip is caught specifically by AAD.
	alwaysSameKey := func(uint16) ([KeySize]byte, bool) { return key, true }

	aad := []byte("stream-1/seq-99")
	envelope, err := SealRecord(key, 3, aad, []byte("secret mutation"))
	if err != nil {
		t.Fatalf("SealRecord() failed: %v", err)
	}

	cases := []struct {
		name   string
		mutate func([]byte) []byte
		aad    []byte
		keys   func(uint16) ([KeySize]byte, bool)
	}{
		{
			name:   "flipped version",
			mutate: func(data []byte) []byte { data[0] ^= 0x01; return data },
		},
		{
			name:   "downgrade algorithm to plaintext",
			mutate: func(data []byte) []byte { data[1] = AlgorithmPlaintext; return data },
		},
		{
			name:   "flipped keyVersion with same key",
			mutate: func(data []byte) []byte { data[3] ^= 0x01; return data },
		},
		{
			name:   "flipped nonce",
			mutate: func(data []byte) []byte { data[10] ^= 0x80; return data },
		},
		{
			name:   "flipped ciphertext",
			mutate: func(data []byte) []byte { data[30] ^= 0x01; return data },
		},
		{
			name:   "flipped tag",
			mutate: func(data []byte) []byte { data[len(data)-1] ^= 0x01; return data },
		},
		{
			name:   "truncated envelope",
			mutate: func(data []byte) []byte { return data[:recordMinEnvelopeSize-1] },
		},
		{
			name: "wrong caller AAD",
			aad:  []byte("stream-1/seq-100"),
		},
		{
			name: "unknown key version",
			keys: func(uint16) ([KeySize]byte, bool) { return [KeySize]byte{}, false },
		},
	}

	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			candidate := bytes.Clone(envelope)
			if testCase.mutate != nil {
				candidate = testCase.mutate(candidate)
			}
			callAAD := aad
			if testCase.aad != nil {
				callAAD = testCase.aad
			}
			callKeys := alwaysSameKey
			if testCase.keys != nil {
				callKeys = testCase.keys
			}
			if _, err := OpenRecord(callKeys, callAAD, candidate); err == nil {
				t.Errorf("OpenRecord(%s) succeeded, want error", testCase.name)
			}
		})
	}

	if _, err := OpenRecord(nil, aad, envelope); err == nil {
		t.Errorf("OpenRecord(nil keys) succeeded, want error")
	}
}
