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
	"errors"
	"io"
	"math"
	"strings"
	"testing"
)

func TestPlaintextCiphertextSizeBijection(t *testing.T) {
	for _, chunkSize := range []int{64, DefaultChunkSize} {
		sizes := []int64{
			0, 1, 15, 16, 17,
			int64(chunkSize) - 1,
			int64(chunkSize),
			int64(chunkSize) + 1,
			2*int64(chunkSize) - 1,
			2 * int64(chunkSize),
			2*int64(chunkSize) + 1,
			10*int64(chunkSize) + 37,
		}
		for _, plaintextSize := range sizes {
			ciphertextSize, err := CiphertextSize(plaintextSize, chunkSize)
			if err != nil {
				t.Fatalf("CiphertextSize(%d, %d) failed: %v", plaintextSize, chunkSize, err)
			}
			roundTrip, err := PlaintextSize(ciphertextSize, chunkSize)
			if err != nil {
				t.Fatalf("PlaintextSize(%d, %d) failed: %v", ciphertextSize, chunkSize, err)
			}
			if roundTrip != plaintextSize {
				t.Fatalf("bijection failed for chunkSize=%d: %d -> %d -> %d", chunkSize, plaintextSize, ciphertextSize, roundTrip)
			}
		}

		// Invalid ciphertext lengths: negative/underflow, shorter than header+tag, or truncated/empty trailing block.
		invalidCipherSizes := []int64{
			math.MinInt64,
			math.MinInt64 + HeaderSize - 1,
			-1,
			0,
			HeaderSize,
			HeaderSize + gcmTagSize - 1,
			HeaderSize + int64(chunkSize) + gcmTagSize + 1,
			HeaderSize + int64(chunkSize) + gcmTagSize + gcmTagSize,
		}
		for _, invalidSize := range invalidCipherSizes {
			if _, err := PlaintextSize(invalidSize, chunkSize); err == nil {
				t.Errorf("PlaintextSize(%d, %d) succeeded, want error", invalidSize, chunkSize)
			}
		}
	}

	if _, err := CiphertextSize(-1, DefaultChunkSize); err == nil {
		t.Errorf("CiphertextSize(-1) succeeded, want error")
	}
	if _, err := CiphertextSize(0, 0); err == nil {
		t.Errorf("CiphertextSize(chunkSize=0) succeeded, want error")
	}
}

func TestChunkHeaderAndKnownAnswer(t *testing.T) {
	dek := makeTestKey(0x70)
	keyID := "dek-2026-12-21-0001"
	objectKey := "packs/vol-1/pack-0001.pack"
	plaintext := []byte("known answer chunked payload")

	ciphertext, err := EncryptObject(dek, keyID, objectKey, plaintext)
	if err != nil {
		t.Fatalf("EncryptObject() failed: %v", err)
	}
	wantSize, err := CiphertextSize(int64(len(plaintext)), DefaultChunkSize)
	if err != nil {
		t.Fatalf("CiphertextSize() failed: %v", err)
	}
	if int64(len(ciphertext)) != wantSize {
		t.Fatalf("len(ciphertext) = %d, want %d", len(ciphertext), wantSize)
	}

	header, err := ParseHeader(ciphertext[:HeaderSize])
	if err != nil {
		t.Fatalf("ParseHeader() failed: %v", err)
	}
	if header.Version != ChunkEnvelopeVersion || header.Algorithm != AlgorithmAES256GCM || header.ChunkSize != DefaultChunkSize || header.KeyID != keyID {
		t.Fatalf("unexpected parsed header: %+v", header)
	}

	// Independently derive per-object key and decrypt block 0 to verify wire format, HKDF info, nonce, and AAD.
	derivedKey, err := DeriveKey(dek[:], header.Salt[:], "objectfs-v1-chunkaead")
	if err != nil {
		t.Fatalf("DeriveKey() failed: %v", err)
	}
	gcmCipher, err := newAES256GCM(derivedKey)
	if err != nil {
		t.Fatalf("newAES256GCM() failed: %v", err)
	}
	var nonce [12]byte
	binary.BigEndian.PutUint64(nonce[4:], 0)
	aad := append(bytes.Clone(ciphertext[:HeaderSize]), []byte(objectKey)...)
	aad = append(aad, 0, 0, 0, 0, 0, 0, 0, 0, 1)
	decrypted, err := gcmCipher.Open(nil, nonce[:], ciphertext[HeaderSize:], aad)
	if err != nil {
		t.Fatalf("independent AES-GCM Open failed: %v", err)
	}
	if !bytes.Equal(decrypted, plaintext) {
		t.Fatalf("independent decrypted = %q, want %q", decrypted, plaintext)
	}

	// Header validation edge cases.
	for _, mutate := range []struct {
		name string
		fn   func([]byte)
	}{
		{"bad magic", func(header []byte) { header[0] = 'X' }},
		{"bad version", func(header []byte) { header[4] = 2 }},
		{"bad algorithm", func(header []byte) { header[5] = AlgorithmXChaCha20Poly1305 }},
		{"zero chunk size", func(header []byte) { binary.BigEndian.PutUint32(header[6:10], 0) }},
		{"oversized chunk size", func(header []byte) { binary.BigEndian.PutUint32(header[6:10], MaxChunkSize+1) }},
		{"non-zero key id padding", func(header []byte) { header[63] = '!' }},
	} {
		corrupted := bytes.Clone(ciphertext[:HeaderSize])
		mutate.fn(corrupted)
		if _, err := ParseHeader(corrupted); err == nil {
			t.Errorf("ParseHeader(%s) succeeded, want error", mutate.name)
		}
	}

	if _, err := EncryptObject(dek, strings.Repeat("k", MaxKeyIDLength+1), objectKey, plaintext); err == nil {
		t.Errorf("EncryptObject with oversized keyID succeeded, want error")
	}
	if _, err := EncryptObject(dek, "bad\x00id", objectKey, plaintext); err == nil {
		t.Errorf("EncryptObject with NUL in keyID succeeded, want error")
	}
}

func TestChunkObjectAndStreamingRoundTrip(t *testing.T) {
	dek := makeTestKey(0x80)
	maxLenKeyID := strings.Repeat("k", MaxKeyIDLength)
	resolveDEK := func(keyID string) ([KeySize]byte, error) {
		if keyID == "" || keyID == maxLenKeyID {
			return dek, nil
		}
		return [KeySize]byte{}, errors.New("unknown key")
	}

	objectKey := "snapshots/vol-1/snap-1"
	sizes := []int{
		0,
		1,
		100,
		DefaultChunkSize - 1,
		DefaultChunkSize,
		DefaultChunkSize + 1,
		2 * DefaultChunkSize,
		2*DefaultChunkSize + 137,
	}

	for _, size := range sizes {
		plaintext := makePattern(size)
		keyID := maxLenKeyID
		if size == 0 {
			keyID = ""
		}

		ciphertext, err := EncryptObject(dek, keyID, objectKey, plaintext)
		if err != nil {
			t.Fatalf("EncryptObject(size=%d) failed: %v", size, err)
		}
		wantCipherSize, err := CiphertextSize(int64(size), DefaultChunkSize)
		if err != nil {
			t.Fatalf("CiphertextSize(size=%d) failed: %v", size, err)
		}
		if int64(len(ciphertext)) != wantCipherSize {
			t.Fatalf("size=%d: len(ciphertext)=%d, want %d", size, len(ciphertext), wantCipherSize)
		}

		decrypted, err := DecryptObject(resolveDEK, objectKey, ciphertext)
		if err != nil {
			t.Fatalf("DecryptObject(size=%d) failed: %v", size, err)
		}
		if !bytes.Equal(decrypted, plaintext) {
			t.Fatalf("DecryptObject(size=%d) mismatch", size)
		}

		// Streaming round-trip with small writes and small reads.
		var streamCipher bytes.Buffer
		writer, err := NewEncryptWriter(&streamCipher, dek, keyID, objectKey, DefaultChunkSize)
		if err != nil {
			t.Fatalf("NewEncryptWriter(size=%d) failed: %v", size, err)
		}
		for offset := 0; offset < len(plaintext); offset += 1021 {
			end := min(offset+1021, len(plaintext))
			if _, err := writer.Write(plaintext[offset:end]); err != nil {
				t.Fatalf("writer.Write(size=%d) failed: %v", size, err)
			}
		}
		if err := writer.Close(); err != nil {
			t.Fatalf("writer.Close(size=%d) failed: %v", size, err)
		}
		if int64(streamCipher.Len()) != wantCipherSize {
			t.Fatalf("streaming size=%d: len=%d, want %d", size, streamCipher.Len(), wantCipherSize)
		}
		reader, err := NewDecryptReader(bytes.NewReader(streamCipher.Bytes()), resolveDEK, objectKey)
		if err != nil {
			t.Fatalf("NewDecryptReader(size=%d) failed: %v", size, err)
		}
		var streamPlain bytes.Buffer
		readBuffer := make([]byte, 509)
		for {
			readCount, readErr := reader.Read(readBuffer)
			if readCount > 0 {
				streamPlain.Write(readBuffer[:readCount])
			}
			if errors.Is(readErr, io.EOF) {
				break
			}
			if readErr != nil {
				t.Fatalf("reader.Read(size=%d) failed: %v", size, readErr)
			}
		}
		if !bytes.Equal(streamPlain.Bytes(), plaintext) {
			t.Fatalf("streaming round-trip mismatch for size=%d", size)
		}
	}
}

func TestChunkCiphertextRangeAndDecryptRange(t *testing.T) {
	dek := makeTestKey(0x90)
	resolveDEK := func(string) ([KeySize]byte, error) { return dek, nil }
	objectKey := "packs/vol-2/pack-0002.pack"

	type rangeRequest struct {
		offset int64
		length int64
	}

	objectSizes := []int{
		0,
		100,
		DefaultChunkSize,
		2 * DefaultChunkSize,
		3*DefaultChunkSize + 123,
	}

	for _, size := range objectSizes {
		plaintext := makePattern(size)
		ciphertext, err := EncryptObject(dek, "dek-1", objectKey, plaintext)
		if err != nil {
			t.Fatalf("EncryptObject(size=%d) failed: %v", size, err)
		}
		totalCipher := int64(len(ciphertext))

		requests := []rangeRequest{
			{0, 0},
			{0, 1},
			{0, 50},
			{0, int64(DefaultChunkSize)},
			{0, int64(DefaultChunkSize) + 10},
			{17, 33},
			{int64(DefaultChunkSize) - 10, 20},
			{int64(DefaultChunkSize), int64(DefaultChunkSize)},
			{int64(DefaultChunkSize) + 17, 0},
			{int64(DefaultChunkSize) - 5, 2*int64(DefaultChunkSize) + 10},
			{3 * int64(DefaultChunkSize), 1000},
			{int64(size), 10},
			{int64(size) + 50, 10},
		}

		for _, request := range requests {
			cipherOffset, cipherLength, _, err := CiphertextRange(request.offset, request.length, totalCipher, DefaultChunkSize)
			if err != nil {
				t.Fatalf("CiphertextRange(size=%d, off=%d, len=%d) failed: %v", size, request.offset, request.length, err)
			}
			if cipherOffset < HeaderSize || cipherOffset+cipherLength > totalCipher {
				t.Fatalf("CiphertextRange out of bounds: offset=%d len=%d total=%d", cipherOffset, cipherLength, totalCipher)
			}
			// Verify sub-chunk reads fetch only a single chunk instead of the whole object.
			if size > DefaultChunkSize && request.offset == 17 && request.length == 33 {
				if want := int64(DefaultChunkSize + gcmTagSize); cipherLength != want {
					t.Fatalf("sub-chunk read fetched %d bytes, want single chunk %d", cipherLength, want)
				}
			}

			got, err := DecryptRange(
				resolveDEK,
				objectKey,
				ciphertext[:HeaderSize],
				ciphertext[cipherOffset:cipherOffset+cipherLength],
				request.offset,
				request.length,
				totalCipher,
			)
			if err != nil {
				t.Fatalf("DecryptRange(size=%d, off=%d, len=%d) failed: %v", size, request.offset, request.length, err)
			}
			var want []byte
			if request.offset < int64(size) {
				end := int64(size)
				if request.length > 0 && request.offset+request.length < end {
					end = request.offset + request.length
				}
				want = plaintext[request.offset:end]
			}
			if !bytes.Equal(got, want) {
				t.Fatalf("DecryptRange(size=%d, off=%d, len=%d) mismatch: got %d bytes, want %d bytes", size, request.offset, request.length, len(got), len(want))
			}
		}
	}
}

func TestChunkTamper(t *testing.T) {
	dek := makeTestKey(0xa0)
	wrongDEK := makeTestKey(0xa1)
	resolveDEK := func(string) ([KeySize]byte, error) { return dek, nil }
	objectKey := "packs/vol-3/pack-0003.pack"

	// 3-chunk object: block 0 (full), block 1 (full), block 2 (partial).
	plaintext := makePattern(2*DefaultChunkSize + 500)
	ciphertext, err := EncryptObject(dek, "dek-1", objectKey, plaintext)
	if err != nil {
		t.Fatalf("EncryptObject() failed: %v", err)
	}
	cipherBlockSize := DefaultChunkSize + gcmTagSize

	tamperCases := []struct {
		name       string
		objectKey  string
		resolveDEK func(string) ([KeySize]byte, error)
		mutate     func([]byte) []byte
	}{
		{
			name:   "flipped ciphertext in block 0",
			mutate: func(data []byte) []byte { data[HeaderSize+10] ^= 0x01; return data },
		},
		{
			name:   "flipped tag in block 0",
			mutate: func(data []byte) []byte { data[HeaderSize+cipherBlockSize-1] ^= 0x01; return data },
		},
		{
			name:   "flipped final tag",
			mutate: func(data []byte) []byte { data[len(data)-1] ^= 0x01; return data },
		},
		{
			name:   "flipped header salt",
			mutate: func(data []byte) []byte { data[20] ^= 0x01; return data },
		},
		{
			name:      "wrong objectKey (object swap)",
			objectKey: "packs/vol-3/pack-other.pack",
		},
		{
			name: "swapped block 0 and block 1",
			mutate: func(data []byte) []byte {
				block0 := bytes.Clone(data[HeaderSize : HeaderSize+cipherBlockSize])
				block1 := bytes.Clone(data[HeaderSize+cipherBlockSize : HeaderSize+2*cipherBlockSize])
				copy(data[HeaderSize:HeaderSize+cipherBlockSize], block1)
				copy(data[HeaderSize+cipherBlockSize:HeaderSize+2*cipherBlockSize], block0)
				return data
			},
		},
		{
			name: "truncated tail (drop final block)",
			mutate: func(data []byte) []byte {
				return data[:HeaderSize+2*cipherBlockSize]
			},
		},
		{
			name: "truncated to header only",
			mutate: func(data []byte) []byte {
				return data[:HeaderSize]
			},
		},
		{
			name: "appended trailing byte",
			mutate: func(data []byte) []byte {
				return append(data, 0x00)
			},
		},
		{
			name:       "wrong DEK",
			resolveDEK: func(string) ([KeySize]byte, error) { return wrongDEK, nil },
		},
	}

	for _, testCase := range tamperCases {
		t.Run(testCase.name, func(t *testing.T) {
			candidate := bytes.Clone(ciphertext)
			if testCase.mutate != nil {
				candidate = testCase.mutate(candidate)
			}
			key := objectKey
			if testCase.objectKey != "" {
				key = testCase.objectKey
			}
			resolver := resolveDEK
			if testCase.resolveDEK != nil {
				resolver = testCase.resolveDEK
			}

			if _, err := DecryptObject(resolver, key, candidate); err == nil {
				t.Errorf("DecryptObject(%s) succeeded, want error", testCase.name)
			}
			reader, err := NewDecryptReader(bytes.NewReader(candidate), resolver, key)
			if err == nil {
				if _, readErr := io.ReadAll(reader); readErr == nil {
					t.Errorf("NewDecryptReader(%s) succeeded, want error", testCase.name)
				}
			}
		})
	}

	// Verify DecryptRange rejects truncated totalCiphertextSize (non-final block presented as final)
	// and mismatched cipherBlocks length.
	truncatedTotal := int64(HeaderSize + 2*cipherBlockSize)
	if _, err := DecryptRange(resolveDEK, objectKey, ciphertext[:HeaderSize], ciphertext[HeaderSize+cipherBlockSize:truncatedTotal], DefaultChunkSize, 100, truncatedTotal); err == nil {
		t.Errorf("DecryptRange with truncated totalCiphertextSize succeeded, want error")
	}
	if _, err := DecryptRange(resolveDEK, objectKey, ciphertext[:HeaderSize], ciphertext[HeaderSize:HeaderSize+10], 0, 100, int64(len(ciphertext))); err == nil {
		t.Errorf("DecryptRange with mismatched cipherBlocks length succeeded, want error")
	}

	// Verify mutating header fields (ChunkSize, KeyID) on a single-chunk object fails authentication
	// even when ParseHeader succeeds and resolveDEK returns the same DEK.
	singleChunkCipher, err := EncryptObject(dek, "dek-1", objectKey, []byte("single-chunk payload"))
	if err != nil {
		t.Fatalf("EncryptObject(single-chunk) failed: %v", err)
	}
	headerMutations := []struct {
		name   string
		mutate func([]byte)
	}{
		{
			name:   "mutated header chunk size",
			mutate: func(data []byte) { binary.BigEndian.PutUint32(data[6:10], DefaultChunkSize*2) },
		},
		{
			name:   "mutated header key id",
			mutate: func(data []byte) { data[42] = 'z' },
		},
	}
	for _, mutation := range headerMutations {
		t.Run(mutation.name, func(t *testing.T) {
			candidate := bytes.Clone(singleChunkCipher)
			mutation.mutate(candidate)
			if _, err := DecryptObject(resolveDEK, objectKey, candidate); err == nil {
				t.Errorf("DecryptObject(%s) succeeded, want error", mutation.name)
			}
			if _, err := DecryptRange(resolveDEK, objectKey, candidate[:HeaderSize], candidate[HeaderSize:], 0, 0, int64(len(candidate))); err == nil {
				t.Errorf("DecryptRange(%s) succeeded, want error", mutation.name)
			}
			reader, err := NewDecryptReader(bytes.NewReader(candidate), resolveDEK, objectKey)
			if err != nil {
				t.Fatalf("NewDecryptReader(%s) unexpected header error: %v", mutation.name, err)
			}
			if _, readErr := io.ReadAll(reader); readErr == nil {
				t.Errorf("NewDecryptReader(%s) succeeded, want error", mutation.name)
			}
		})
	}

	// Verify NewDecryptReader latches final-chunk authentication errors and never turns a subsequent Read into io.EOF.
	tamperedSingle := bytes.Clone(singleChunkCipher)
	tamperedSingle[len(tamperedSingle)-1] ^= 0x01
	tamperedReader, err := NewDecryptReader(bytes.NewReader(tamperedSingle), resolveDEK, objectKey)
	if err != nil {
		t.Fatalf("NewDecryptReader(tamperedSingle) failed: %v", err)
	}
	readBuffer := make([]byte, 64)
	if _, firstErr := tamperedReader.Read(readBuffer); firstErr == nil || errors.Is(firstErr, io.EOF) {
		t.Fatalf("first Read on tampered final chunk = %v, want non-EOF error", firstErr)
	}
	if _, secondErr := tamperedReader.Read(readBuffer); secondErr == nil || errors.Is(secondErr, io.EOF) {
		t.Fatalf("second Read on tampered final chunk = %v, want latched non-EOF error", secondErr)
	}

	// Verify 0-byte objects also reject wrong objectKey and flipped tag.
	emptyCipher, err := EncryptObject(dek, "dek-1", objectKey, nil)
	if err != nil {
		t.Fatalf("EncryptObject(empty) failed: %v", err)
	}
	if _, err := DecryptObject(resolveDEK, "packs/vol-3/other.pack", emptyCipher); err == nil {
		t.Errorf("DecryptObject(empty, wrong objectKey) succeeded, want error")
	}
	flippedEmpty := bytes.Clone(emptyCipher)
	flippedEmpty[len(flippedEmpty)-1] ^= 0x01
	if _, err := DecryptObject(resolveDEK, objectKey, flippedEmpty); err == nil {
		t.Errorf("DecryptObject(empty, flipped tag) succeeded, want error")
	}
}

func makePattern(length int) []byte {
	data := make([]byte, length)
	for i := range data {
		data[i] = byte((i*31 + 17) & 0xff)
	}
	return data
}
