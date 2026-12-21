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
	"crypto/cipher"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"strings"
)

const (
	// HeaderSize is the fixed byte length of the seekable chunked-AEAD object header.
	HeaderSize = 64

	// DefaultChunkSize is the default plaintext block size (64 KiB) for seekable object encryption.
	DefaultChunkSize = 64 * 1024

	// MaxChunkSize bounds header chunk size to prevent excessive allocations from malformed headers.
	MaxChunkSize = 16 * 1024 * 1024

	// MaxKeyIDLength is the maximum byte length of a key ID stored in the fixed chunk header.
	MaxKeyIDLength = 22

	// ChunkEnvelopeVersion is the wire version for seekable chunked-AEAD objects.
	ChunkEnvelopeVersion byte = 1

	chunkHeaderMagic = "OFEC"
	chunkHKDFInfo    = "objectfs-v1-chunkaead"
	gcmNonceSize     = 12
	gcmTagSize       = 16
	saltSize         = 32
)

// ChunkHeader holds the parsed 64-byte header of a seekable chunked-AEAD object.
// Wire layout: Magic(4B) | Version(1B) | Algorithm(1B) | ChunkSize(4B BE) | Salt(32B) | KeyID(22B zero-padded).
type ChunkHeader struct {
	Version   byte
	Algorithm byte
	ChunkSize int
	Salt      [saltSize]byte
	KeyID     string
}

// ParseHeader decodes and validates a fixed 64-byte chunked-AEAD object header.
func ParseHeader(raw []byte) (ChunkHeader, error) {
	if len(raw) < HeaderSize {
		return ChunkHeader{}, fmt.Errorf("chunk header too short: %d bytes", len(raw))
	}
	if string(raw[0:4]) != chunkHeaderMagic {
		return ChunkHeader{}, fmt.Errorf("invalid chunk header magic %q", raw[0:4])
	}
	if raw[4] != ChunkEnvelopeVersion {
		return ChunkHeader{}, fmt.Errorf("unsupported chunk header version %d", raw[4])
	}
	if raw[5] != AlgorithmAES256GCM {
		return ChunkHeader{}, fmt.Errorf("unsupported chunk header algorithm %d", raw[5])
	}
	chunkSize := int(binary.BigEndian.Uint32(raw[6:10]))
	if err := validateChunkSize(chunkSize); err != nil {
		return ChunkHeader{}, err
	}
	keyIDField := raw[42:64]
	keyIDLength := bytes.IndexByte(keyIDField, 0)
	if keyIDLength < 0 {
		keyIDLength = len(keyIDField)
	} else if len(bytes.TrimLeft(keyIDField[keyIDLength:], "\x00")) != 0 {
		return ChunkHeader{}, errors.New("chunk header key id contains non-zero trailing padding")
	}
	header := ChunkHeader{
		Version:   raw[4],
		Algorithm: raw[5],
		ChunkSize: chunkSize,
		KeyID:     string(keyIDField[:keyIDLength]),
	}
	copy(header.Salt[:], raw[10:42])
	return header, nil
}

// CiphertextSize returns the exact ciphertext byte length for a plaintext of plaintextSize bytes.
func CiphertextSize(plaintextSize int64, chunkSize int) (int64, error) {
	if plaintextSize < 0 {
		return 0, fmt.Errorf("negative plaintext size %d", plaintextSize)
	}
	if err := validateChunkSize(chunkSize); err != nil {
		return 0, err
	}
	if plaintextSize == 0 {
		return HeaderSize + gcmTagSize, nil
	}
	blocks := (plaintextSize-1)/int64(chunkSize) + 1
	if blocks > (math.MaxInt64-HeaderSize-plaintextSize)/gcmTagSize {
		return 0, fmt.Errorf("plaintext size %d overflows ciphertext size", plaintextSize)
	}
	return HeaderSize + plaintextSize + blocks*gcmTagSize, nil
}

// PlaintextSize returns the exact plaintext byte length for a ciphertext of ciphertextSize bytes.
func PlaintextSize(ciphertextSize int64, chunkSize int) (int64, error) {
	if err := validateChunkSize(chunkSize); err != nil {
		return 0, err
	}
	if ciphertextSize < HeaderSize+gcmTagSize {
		return 0, fmt.Errorf("invalid ciphertext size %d", ciphertextSize)
	}
	bodySize := ciphertextSize - HeaderSize
	if bodySize == gcmTagSize {
		return 0, nil
	}
	cipherBlockSize := int64(chunkSize) + gcmTagSize
	fullBlocks, remainder := bodySize/cipherBlockSize, bodySize%cipherBlockSize
	if remainder == 0 {
		return fullBlocks * int64(chunkSize), nil
	}
	if remainder <= gcmTagSize {
		return 0, fmt.Errorf("invalid ciphertext size %d: truncated or empty trailing block", ciphertextSize)
	}
	return fullBlocks*int64(chunkSize) + (remainder - gcmTagSize), nil
}

// CiphertextRange maps a plaintext byte range [plaintextOffset, plaintextOffset+plaintextLength)
// to the covering ciphertext block range [cipherOffset, cipherOffset+cipherLength) and its firstBlock index.
// A plaintextLength of 0 selects all bytes from plaintextOffset to the end of the object.
func CiphertextRange(plaintextOffset, plaintextLength, totalCiphertextSize int64, chunkSize int) (int64, int64, uint64, error) {
	if plaintextOffset < 0 || plaintextLength < 0 {
		return 0, 0, 0, fmt.Errorf("invalid plaintext range offset=%d length=%d", plaintextOffset, plaintextLength)
	}
	totalPlaintextSize, err := PlaintextSize(totalCiphertextSize, chunkSize)
	if err != nil {
		return 0, 0, 0, err
	}
	if totalPlaintextSize == 0 {
		if plaintextOffset == 0 {
			return HeaderSize, gcmTagSize, 0, nil
		}
		return totalCiphertextSize, 0, 1, nil
	}
	totalBlocks := uint64((totalPlaintextSize-1)/int64(chunkSize) + 1)
	if plaintextOffset >= totalPlaintextSize {
		return totalCiphertextSize, 0, totalBlocks, nil
	}
	endPlaintext := totalPlaintextSize
	if plaintextLength > 0 && plaintextLength < totalPlaintextSize-plaintextOffset {
		endPlaintext = plaintextOffset + plaintextLength
	}
	firstBlock := uint64(plaintextOffset / int64(chunkSize))
	lastBlock := uint64((endPlaintext - 1) / int64(chunkSize))
	cipherBlockSize := int64(chunkSize) + gcmTagSize
	cipherOffset := HeaderSize + int64(firstBlock)*cipherBlockSize
	cipherEnd := totalCiphertextSize
	if lastBlock < totalBlocks-1 {
		cipherEnd = HeaderSize + int64(lastBlock+1)*cipherBlockSize
	}
	return cipherOffset, cipherEnd - cipherOffset, firstBlock, nil
}

// EncryptObject encrypts plaintext into a seekable 64 KiB-chunk AES-256-GCM object.
func EncryptObject(dek [KeySize]byte, keyID, objectKey string, plaintext []byte) ([]byte, error) {
	size, err := CiphertextSize(int64(len(plaintext)), DefaultChunkSize)
	if err != nil {
		return nil, err
	}
	buffer := bytes.NewBuffer(make([]byte, 0, size))
	writer, err := NewEncryptWriter(buffer, dek, keyID, objectKey, DefaultChunkSize)
	if err != nil {
		return nil, err
	}
	if _, err := writer.Write(plaintext); err != nil {
		return nil, err
	}
	if err := writer.Close(); err != nil {
		return nil, err
	}
	return buffer.Bytes(), nil
}

// DecryptObject authenticates and decrypts a complete seekable chunked-AEAD object.
func DecryptObject(resolveDEK func(keyID string) ([KeySize]byte, error), objectKey string, ciphertext []byte) ([]byte, error) {
	if len(ciphertext) < HeaderSize {
		return nil, fmt.Errorf("ciphertext too short: %d bytes", len(ciphertext))
	}
	return DecryptRange(resolveDEK, objectKey, ciphertext[:HeaderSize], ciphertext[HeaderSize:], 0, 0, int64(len(ciphertext)))
}

// DecryptRange authenticates and decrypts covering ciphertext blocks for [plaintextOffset, plaintextOffset+plaintextLength).
// A plaintextLength of 0 returns all plaintext bytes from plaintextOffset to the end of the object.
func DecryptRange(
	resolveDEK func(keyID string) ([KeySize]byte, error),
	objectKey string,
	headerBytes []byte,
	cipherBlocks []byte,
	plaintextOffset int64,
	plaintextLength int64,
	totalCiphertextSize int64,
) ([]byte, error) {
	if resolveDEK == nil {
		return nil, errors.New("dek resolver must not be nil")
	}
	header, err := ParseHeader(headerBytes)
	if err != nil {
		return nil, err
	}
	totalPlaintextSize, err := PlaintextSize(totalCiphertextSize, header.ChunkSize)
	if err != nil {
		return nil, err
	}
	_, cipherLength, firstBlock, err := CiphertextRange(plaintextOffset, plaintextLength, totalCiphertextSize, header.ChunkSize)
	if err != nil {
		return nil, err
	}
	if int64(len(cipherBlocks)) != cipherLength {
		return nil, fmt.Errorf("ciphertext range length %d does not match expected %d", len(cipherBlocks), cipherLength)
	}
	if cipherLength == 0 {
		return []byte{}, nil
	}
	aeadCipher, err := deriveChunkCipher(resolveDEK, header)
	if err != nil {
		return nil, err
	}
	var rawHeader [HeaderSize]byte
	copy(rawHeader[:], headerBytes[:HeaderSize])
	totalBlocks := uint64(1)
	if totalPlaintextSize > 0 {
		totalBlocks = uint64((totalPlaintextSize-1)/int64(header.ChunkSize) + 1)
	}
	cipherBlockSize := header.ChunkSize + gcmTagSize
	decrypted := make([]byte, 0, len(cipherBlocks))
	for blockIndex, remaining := firstBlock, cipherBlocks; len(remaining) > 0; blockIndex++ {
		blockSize := min(len(remaining), cipherBlockSize)
		nonce := buildChunkNonce(blockIndex)
		aad := buildChunkAAD(rawHeader, objectKey, blockIndex, blockIndex == totalBlocks-1)
		decrypted, err = aeadCipher.Open(decrypted, nonce[:], remaining[:blockSize], aad)
		if err != nil {
			return nil, fmt.Errorf("decrypt chunk %d: %w", blockIndex, err)
		}
		remaining = remaining[blockSize:]
	}
	if totalPlaintextSize == 0 {
		return []byte{}, nil
	}
	endPlaintext := totalPlaintextSize
	if plaintextLength > 0 && plaintextLength < totalPlaintextSize-plaintextOffset {
		endPlaintext = plaintextOffset + plaintextLength
	}
	startOffset := plaintextOffset - int64(firstBlock)*int64(header.ChunkSize)
	return decrypted[startOffset : startOffset+(endPlaintext-plaintextOffset)], nil
}

type chunkEncryptWriter struct {
	writer      io.Writer
	aeadCipher  cipher.AEAD
	headerBytes [HeaderSize]byte
	objectKey   string
	chunkSize   int
	pending     []byte
	sealed      []byte
	blockIndex  uint64
	closed      bool
}

// NewEncryptWriter writes the 64-byte chunked-AEAD header to writer and returns a streaming
// io.WriteCloser that seals fixed-size AES-256-GCM chunks. Callers must call Close to flush the final block.
func NewEncryptWriter(writer io.Writer, dek [KeySize]byte, keyID, objectKey string, chunkSize int) (io.WriteCloser, error) {
	if err := validateChunkSize(chunkSize); err != nil {
		return nil, err
	}
	if len(keyID) > MaxKeyIDLength || strings.ContainsRune(keyID, 0) {
		return nil, fmt.Errorf("invalid key id %q: must be at most %d bytes without NUL", keyID, MaxKeyIDLength)
	}
	var salt [saltSize]byte
	if _, err := rand.Read(salt[:]); err != nil {
		return nil, fmt.Errorf("generate object salt: %w", err)
	}
	objectSecret, err := DeriveKey(dek[:], salt[:], chunkHKDFInfo)
	if err != nil {
		return nil, err
	}
	defer clear(objectSecret[:])
	aeadCipher, err := newAES256GCM(objectSecret)
	if err != nil {
		return nil, err
	}
	headerBytes := buildChunkHeader(chunkSize, salt, keyID)
	if _, err := writer.Write(headerBytes[:]); err != nil {
		return nil, fmt.Errorf("write chunk header: %w", err)
	}
	return &chunkEncryptWriter{
		writer:      writer,
		aeadCipher:  aeadCipher,
		headerBytes: headerBytes,
		objectKey:   objectKey,
		chunkSize:   chunkSize,
		pending:     make([]byte, 0, chunkSize),
		sealed:      make([]byte, 0, chunkSize+gcmTagSize),
	}, nil
}

func (w *chunkEncryptWriter) Write(plaintext []byte) (int, error) {
	if w.closed {
		return 0, errors.New("write to closed encrypt writer")
	}
	written := 0
	for len(plaintext) > 0 {
		if len(w.pending) == w.chunkSize {
			if err := w.flushBlock(false); err != nil {
				return written, err
			}
		}
		take := min(len(plaintext), w.chunkSize-len(w.pending))
		w.pending = append(w.pending, plaintext[:take]...)
		plaintext = plaintext[take:]
		written += take
	}
	return written, nil
}

func (w *chunkEncryptWriter) Close() error {
	if w.closed {
		return nil
	}
	w.closed = true
	return w.flushBlock(true)
}

func (w *chunkEncryptWriter) flushBlock(isFinal bool) error {
	nonce := buildChunkNonce(w.blockIndex)
	w.sealed = w.aeadCipher.Seal(w.sealed[:0], nonce[:], w.pending, buildChunkAAD(w.headerBytes, w.objectKey, w.blockIndex, isFinal))
	if _, err := w.writer.Write(w.sealed); err != nil {
		return fmt.Errorf("write encrypted chunk %d: %w", w.blockIndex, err)
	}
	w.pending = w.pending[:0]
	w.blockIndex++
	return nil
}

type chunkDecryptReader struct {
	reader       io.Reader
	aeadCipher   cipher.AEAD
	headerBytes  [HeaderSize]byte
	objectKey    string
	chunkSize    int
	cipherBuffer []byte
	plainStorage []byte
	plainBuffer  []byte
	lookahead    byte
	hasLookahead bool
	blockIndex   uint64
	eof          bool
	err          error
}

// NewDecryptReader reads and validates the 64-byte header from reader and returns a streaming
// io.Reader that authenticates and decrypts each chunk on demand.
func NewDecryptReader(reader io.Reader, resolveDEK func(keyID string) ([KeySize]byte, error), objectKey string) (io.Reader, error) {
	if resolveDEK == nil {
		return nil, errors.New("dek resolver must not be nil")
	}
	var headerBytes [HeaderSize]byte
	if _, err := io.ReadFull(reader, headerBytes[:]); err != nil {
		return nil, fmt.Errorf("read chunk header: %w", err)
	}
	header, err := ParseHeader(headerBytes[:])
	if err != nil {
		return nil, err
	}
	aeadCipher, err := deriveChunkCipher(resolveDEK, header)
	if err != nil {
		return nil, err
	}
	return &chunkDecryptReader{
		reader:       reader,
		aeadCipher:   aeadCipher,
		headerBytes:  headerBytes,
		objectKey:    objectKey,
		chunkSize:    header.ChunkSize,
		cipherBuffer: make([]byte, header.ChunkSize+gcmTagSize+1),
		plainStorage: make([]byte, 0, header.ChunkSize),
	}, nil
}

func (r *chunkDecryptReader) Read(destination []byte) (int, error) {
	for len(r.plainBuffer) == 0 {
		if r.err != nil {
			return 0, r.err
		}
		if r.eof {
			return 0, io.EOF
		}
		if err := r.readNextBlock(); err != nil {
			r.err = err
			return 0, err
		}
	}
	copied := copy(destination, r.plainBuffer)
	r.plainBuffer = r.plainBuffer[copied:]
	return copied, nil
}

func (r *chunkDecryptReader) readNextBlock() error {
	start := 0
	if r.hasLookahead {
		r.cipherBuffer[0] = r.lookahead
		r.hasLookahead = false
		start = 1
	}
	readCount, err := io.ReadFull(r.reader, r.cipherBuffer[start:])
	totalBytes := start + readCount
	cipherBlockSize := r.chunkSize + gcmTagSize
	var block []byte
	isFinal := false
	switch {
	case err == nil:
		block = r.cipherBuffer[:cipherBlockSize]
		r.lookahead = r.cipherBuffer[cipherBlockSize]
		r.hasLookahead = true
	case errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF):
		if totalBytes == 0 {
			return errors.New("ciphertext truncated: missing final chunk")
		}
		if totalBytes < gcmTagSize || (totalBytes == gcmTagSize && r.blockIndex > 0) {
			return fmt.Errorf("ciphertext chunk %d truncated: %d bytes", r.blockIndex, totalBytes)
		}
		block = r.cipherBuffer[:totalBytes]
		isFinal = true
	default:
		return fmt.Errorf("read encrypted chunk %d: %w", r.blockIndex, err)
	}
	nonce := buildChunkNonce(r.blockIndex)
	plaintext, err := r.aeadCipher.Open(r.plainStorage[:0], nonce[:], block, buildChunkAAD(r.headerBytes, r.objectKey, r.blockIndex, isFinal))
	if err != nil {
		return fmt.Errorf("decrypt chunk %d: %w", r.blockIndex, err)
	}
	r.plainStorage = plaintext
	r.plainBuffer = plaintext
	r.blockIndex++
	r.eof = isFinal
	return nil
}

func deriveChunkCipher(resolveDEK func(keyID string) ([KeySize]byte, error), header ChunkHeader) (cipher.AEAD, error) {
	dek, err := resolveDEK(header.KeyID)
	if err != nil {
		return nil, fmt.Errorf("resolve dek %q: %w", header.KeyID, err)
	}
	defer clear(dek[:])
	objectSecret, err := DeriveKey(dek[:], header.Salt[:], chunkHKDFInfo)
	if err != nil {
		return nil, err
	}
	defer clear(objectSecret[:])
	return newAES256GCM(objectSecret)
}

func buildChunkHeader(chunkSize int, salt [saltSize]byte, keyID string) [HeaderSize]byte {
	var header [HeaderSize]byte
	copy(header[0:4], chunkHeaderMagic)
	header[4] = ChunkEnvelopeVersion
	header[5] = AlgorithmAES256GCM
	binary.BigEndian.PutUint32(header[6:10], uint32(chunkSize))
	copy(header[10:42], salt[:])
	copy(header[42:64], keyID)
	return header
}

func buildChunkNonce(blockIndex uint64) [gcmNonceSize]byte {
	var nonce [gcmNonceSize]byte
	binary.BigEndian.PutUint64(nonce[4:], blockIndex)
	return nonce
}

func buildChunkAAD(headerBytes [HeaderSize]byte, objectKey string, blockIndex uint64, isFinal bool) []byte {
	aad := make([]byte, HeaderSize+len(objectKey)+9)
	copy(aad, headerBytes[:])
	copy(aad[HeaderSize:], objectKey)
	binary.BigEndian.PutUint64(aad[HeaderSize+len(objectKey):], blockIndex)
	if isFinal {
		aad[HeaderSize+len(objectKey)+8] = 1
	}
	return aad
}

func validateChunkSize(chunkSize int) error {
	if chunkSize <= 0 || chunkSize > MaxChunkSize {
		return fmt.Errorf("invalid chunk size %d: must be in [1, %d]", chunkSize, MaxChunkSize)
	}
	return nil
}
