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

package blob

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"

	"github.com/gke-labs/in-cluster-storage/pkg/crypto/aead"
	"github.com/gke-labs/in-cluster-storage/pkg/scoped"
	"github.com/gke-labs/in-cluster-storage/pkg/tempfile"
)

const (
	encryptedPackHeaderMagic          = "OFEC"
	encryptedPackGCMTagSize           = 16
	encryptedPackTableInitialReadSize = aead.HeaderSize + aead.DefaultChunkSize + encryptedPackGCMTagSize
)

// ErrKeyUnavailable indicates that a volume's pack encryption key is not
// currently available on this store (for example, an unloaded volume during
// background index refresh).
var ErrKeyUnavailable = errors.New("pack encryption key unavailable")

// PackKeyResolver supplies per-volume data encryption keys for packfiles under
// packs/<volume>/. Returning an empty keyID from ActiveDEK disables encryption
// for that volume.
type PackKeyResolver interface {
	ActiveDEK(ctx context.Context, volumeID string) (keyID string, dek [aead.KeySize]byte, err error)
	ResolveDEK(ctx context.Context, volumeID, keyID string) ([aead.KeySize]byte, error)
	RecordDEKBytes(ctx context.Context, volumeID string, written int64)
}

type packCipherMetadata struct {
	headerLoaded   bool
	encrypted      bool
	headerBytes    [aead.HeaderSize]byte
	chunkSize      int
	ciphertextSize int64
}

// SetPackKeyResolver configures an optional per-volume key resolver for packfiles
// stored under packs/<volume>/. Passing nil disables packfile encryption.
func (s *Store) SetPackKeyResolver(resolver PackKeyResolver) {
	s.mu.Lock()
	s.keyResolver = resolver
	s.mu.Unlock()
}

func (s *Store) packKeyResolver() PackKeyResolver {
	s.mu.RLock()
	resolver := s.keyResolver
	s.mu.RUnlock()
	return resolver
}

func isEncryptedPackHeader(data []byte) bool {
	return len(data) >= len(encryptedPackHeaderMagic) && string(data[:len(encryptedPackHeaderMagic)]) == encryptedPackHeaderMagic
}

func (s *Store) recordPackSizeLocked(packKey string, size int64) {
	if size <= 0 {
		return
	}
	metadata := s.packCipherMetadata[packKey]
	if metadata.ciphertextSize != size {
		metadata.ciphertextSize = size
		s.packCipherMetadata[packKey] = metadata
	}
}

func (s *Store) isPackEncrypted(packKey string) bool {
	s.mu.RLock()
	encrypted := s.packCipherMetadata[packKey].encrypted
	s.mu.RUnlock()
	return encrypted
}

func (s *Store) isVolumeEncryptionActive(ctx context.Context, volumeID string) (bool, error) {
	resolver := s.packKeyResolver()
	if resolver == nil {
		return false, nil
	}
	keyID, dek, err := resolver.ActiveDEK(ctx, volumeID)
	clear(dek[:])
	return keyID != "", err
}

func (s *Store) logicalPackSize(ctx context.Context, packKey string, rawSize int64) int64 {
	s.mu.RLock()
	metadata := s.packCipherMetadata[packKey]
	s.mu.RUnlock()
	if !metadata.headerLoaded || !metadata.encrypted || metadata.chunkSize <= 0 {
		return rawSize
	}
	plaintextSize, err := aead.PlaintextSize(rawSize, metadata.chunkSize)
	if err != nil {
		scoped.Log(ctx).Error(err, "failed to compute logical size for encrypted packfile", "pack", packKey, "rawSize", rawSize)
		return rawSize
	}
	return plaintextSize
}

func encryptPackToTempFile(packKey, keyID string, dek [aead.KeySize]byte, stream ByteStream) (temporaryFile *tempfile.TempFile, headerBytes [aead.HeaderSize]byte, plaintextSize, ciphertextSize int64, retErr error) {
	defer func() {
		if retErr != nil && temporaryFile != nil {
			retErr = errors.Join(retErr, temporaryFile.Close())
			temporaryFile = nil
		}
	}()
	if err := stream.Rewind(); err != nil {
		return nil, headerBytes, 0, 0, fmt.Errorf("rewind packfile stream %s: %w", packKey, err)
	}
	if temporaryFile, retErr = tempfile.Create("", "objectfs-pack-encrypted-*"); retErr != nil {
		return nil, headerBytes, 0, 0, fmt.Errorf("create encrypted pack temp file for %s: %w", packKey, retErr)
	}
	encryptWriter, err := aead.NewEncryptWriter(temporaryFile, dek, keyID, packKey, aead.DefaultChunkSize)
	if err != nil {
		return nil, headerBytes, 0, 0, fmt.Errorf("encrypt packfile %s: %w", packKey, err)
	}
	plaintextSize, copyErr := io.Copy(encryptWriter, stream)
	if err := errors.Join(copyErr, encryptWriter.Close()); err != nil {
		return nil, headerBytes, 0, 0, fmt.Errorf("encrypt packfile %s: %w", packKey, err)
	}
	if ciphertextSize, err = temporaryFile.Seek(0, io.SeekCurrent); err != nil {
		return nil, headerBytes, 0, 0, fmt.Errorf("measure encrypted packfile %s: %w", packKey, err)
	}
	if _, err := temporaryFile.ReadAt(headerBytes[:], 0); err != nil {
		return nil, headerBytes, 0, 0, fmt.Errorf("read encrypted packfile header %s: %w", packKey, err)
	}
	if _, err := temporaryFile.Seek(0, io.SeekStart); err != nil {
		return nil, headerBytes, 0, 0, fmt.Errorf("rewind encrypted packfile %s: %w", packKey, err)
	}
	return temporaryFile, headerBytes, plaintextSize, ciphertextSize, nil
}

func (s *Store) putPackObject(ctx context.Context, packKey string, stream ByteStream) (ObjectVersion, error) {
	resolver := s.packKeyResolver()
	volumeID, _, hasVolume := parsePackKey(packKey)
	if resolver == nil || !hasVolume {
		return s.backend.PutObject(ctx, "", packKey, stream)
	}
	keyID, dek, err := resolver.ActiveDEK(ctx, volumeID)
	if err != nil {
		return ObjectVersion{}, fmt.Errorf("resolve active dek for pack %s: %w", packKey, err)
	}
	defer clear(dek[:])
	if keyID == "" {
		return s.backend.PutObject(ctx, "", packKey, stream)
	}

	temporaryFile, headerBytes, plaintextSize, ciphertextSize, err := encryptPackToTempFile(packKey, keyID, dek, stream)
	if err != nil {
		return ObjectVersion{}, err
	}
	defer temporaryFile.CloseAndLog(ctx)

	version, err := s.backend.PutObject(ctx, "", packKey, NewByteStreamFromReadSeekCloser(temporaryFile, ciphertextSize))
	if err != nil {
		return ObjectVersion{}, err
	}
	s.mu.Lock()
	s.packCipherMetadata[packKey] = packCipherMetadata{
		headerLoaded: true, encrypted: true, headerBytes: headerBytes,
		chunkSize: aead.DefaultChunkSize, ciphertextSize: ciphertextSize,
	}
	s.mu.Unlock()
	resolver.RecordDEKBytes(ctx, volumeID, plaintextSize)
	return version, nil
}

func (s *Store) parseAndCachePackMetadata(ctx context.Context, packKey string, initialBytes []byte, initialReadSize int64) (packCipherMetadata, error) {
	if !isEncryptedPackHeader(initialBytes) {
		s.mu.Lock()
		metadata := s.packCipherMetadata[packKey]
		metadata.headerLoaded, metadata.encrypted = true, false
		s.packCipherMetadata[packKey] = metadata
		s.mu.Unlock()
		return metadata, nil
	}
	if len(initialBytes) < aead.HeaderSize {
		return packCipherMetadata{}, fmt.Errorf("short encrypted header for packfile %s: got %d bytes, want %d", packKey, len(initialBytes), aead.HeaderSize)
	}
	header, err := aead.ParseHeader(initialBytes[:aead.HeaderSize])
	if err != nil {
		return packCipherMetadata{}, fmt.Errorf("parse encrypted header for packfile %s: %w", packKey, err)
	}

	ciphertextSize := int64(0)
	if initialLength := int64(len(initialBytes)); initialReadSize > 0 && initialLength < initialReadSize {
		ciphertextSize = initialLength
	} else {
		s.mu.RLock()
		ciphertextSize = s.packCipherMetadata[packKey].ciphertextSize
		s.mu.RUnlock()
		if ciphertextSize == 0 {
			for entry, listErr := range s.backend.ListObjects(ctx, "", packKey) {
				if listErr != nil {
					return packCipherMetadata{}, fmt.Errorf("stat packfile %s: %w", packKey, listErr)
				}
				if entry.Key == packKey {
					ciphertextSize = entry.Size
					break
				}
			}
			if ciphertextSize == 0 {
				return packCipherMetadata{}, fmt.Errorf("packfile %s: %w", packKey, ErrObjectNotFound)
			}
		}
	}

	loaded := packCipherMetadata{headerLoaded: true, encrypted: true, chunkSize: header.ChunkSize, ciphertextSize: ciphertextSize}
	copy(loaded.headerBytes[:], initialBytes[:aead.HeaderSize])
	s.mu.Lock()
	s.packCipherMetadata[packKey] = loaded
	s.mu.Unlock()
	return loaded, nil
}

func (s *Store) ensurePackCipherMetadata(ctx context.Context, packKey string) (packCipherMetadata, error) {
	s.mu.RLock()
	metadata := s.packCipherMetadata[packKey]
	s.mu.RUnlock()
	if metadata.headerLoaded && (!metadata.encrypted || metadata.ciphertextSize > 0) {
		return metadata, nil
	}
	var headerBuffer bytes.Buffer
	if _, err := s.backend.GetObject(ctx, "", packKey, 0, aead.HeaderSize, &headerBuffer); err != nil {
		return packCipherMetadata{}, err
	}
	return s.parseAndCachePackMetadata(ctx, packKey, headerBuffer.Bytes(), 0)
}

func (s *Store) packDEKResolver(ctx context.Context, packKey string) (func(string) ([aead.KeySize]byte, error), error) {
	resolver := s.packKeyResolver()
	if resolver == nil {
		return nil, fmt.Errorf("packfile %s is encrypted but no pack key resolver is configured", packKey)
	}
	volumeID, _, ok := parsePackKey(packKey)
	if !ok {
		return nil, fmt.Errorf("cannot resolve volume id for encrypted packfile %s", packKey)
	}
	return func(keyID string) ([aead.KeySize]byte, error) {
		return resolver.ResolveDEK(ctx, volumeID, keyID)
	}, nil
}

func (s *Store) readEncryptedPackRange(ctx context.Context, packKey string, metadata packCipherMetadata, plaintextOffset, plaintextLength int64) ([]byte, error) {
	resolveDEK, err := s.packDEKResolver(ctx, packKey)
	if err != nil {
		return nil, err
	}
	cipherOffset, cipherLength, _, err := aead.CiphertextRange(plaintextOffset, plaintextLength, metadata.ciphertextSize, metadata.chunkSize)
	if err != nil {
		return nil, fmt.Errorf("compute encrypted range for packfile %s: %w", packKey, err)
	}
	var cipherBuffer bytes.Buffer
	if cipherLength > 0 {
		if _, err := s.backend.GetObject(ctx, "", packKey, cipherOffset, cipherLength, &cipherBuffer); err != nil {
			return nil, fmt.Errorf("read encrypted slice from pack %s: %w", packKey, err)
		}
	}
	plaintext, err := aead.DecryptRange(resolveDEK, packKey, metadata.headerBytes[:], cipherBuffer.Bytes(), plaintextOffset, plaintextLength, metadata.ciphertextSize)
	if err != nil {
		return nil, fmt.Errorf("decrypt slice from pack %s: %w", packKey, err)
	}
	return plaintext, nil
}

func (s *Store) readPackSlice(ctx context.Context, packKey string, offset, length int64) ([]byte, error) {
	if s.packKeyResolver() != nil {
		metadata, err := s.ensurePackCipherMetadata(ctx, packKey)
		if err != nil {
			return nil, fmt.Errorf("read packfile metadata %s: %w", packKey, err)
		}
		if metadata.encrypted {
			return s.readEncryptedPackRange(ctx, packKey, metadata, offset, length)
		}
	}
	var buffer bytes.Buffer
	if _, err := s.backend.GetObject(ctx, "", packKey, offset, length, &buffer); err != nil {
		return nil, fmt.Errorf("failed to read blob slice from pack %s: %w", packKey, err)
	}
	return buffer.Bytes(), nil
}

func packTableSize(packKey string, rawHeader []byte) (int64, error) {
	if len(rawHeader) < PackV1HeaderSize {
		return 0, fmt.Errorf("short header for packfile %s: got %d bytes, want %d", packKey, len(rawHeader), PackV1HeaderSize)
	}
	baseHeader, err := ParseFileHeader(rawHeader[0:FileHeaderSize])
	if err != nil {
		return 0, fmt.Errorf("invalid header for packfile %s: %w", packKey, err)
	}
	if baseHeader.FileType != FileTypePack {
		return 0, fmt.Errorf("invalid file type %d for packfile %s", baseHeader.FileType, packKey)
	}
	switch baseHeader.Version {
	case VersionV1:
		entriesCount := int64(binary.BigEndian.Uint32(rawHeader[8:12]))
		return int64(PackV1HeaderSize) + entriesCount*32 + (entriesCount+1)*4, nil
	case VersionV2:
		slotsCount := int64(binary.BigEndian.Uint32(rawHeader[8:12]))
		return int64(PackV2HeaderSize) + slotsCount*int64(PackV2SlotSize), nil
	default:
		return 0, fmt.Errorf("unsupported packfile version %d for %s", baseHeader.Version, packKey)
	}
}

func (s *Store) decryptInitialTablePrefix(ctx context.Context, packKey string, resolveDEK func(string) ([aead.KeySize]byte, error), metadata packCipherMetadata, initialBytes []byte, totalPlaintextSize int64) ([]byte, error) {
	firstPlaintextLength := min(totalPlaintextSize, int64(metadata.chunkSize))
	cipherOffset, cipherLength, _, err := aead.CiphertextRange(0, firstPlaintextLength, metadata.ciphertextSize, metadata.chunkSize)
	if err != nil {
		return nil, fmt.Errorf("compute encrypted table range for packfile %s: %w", packKey, err)
	}
	if int64(len(initialBytes)) >= cipherOffset+cipherLength {
		decrypted, err := aead.DecryptRange(resolveDEK, packKey, metadata.headerBytes[:], initialBytes[cipherOffset:cipherOffset+cipherLength], 0, firstPlaintextLength, metadata.ciphertextSize)
		if err != nil {
			return nil, fmt.Errorf("decrypt table for packfile %s: %w", packKey, err)
		}
		return decrypted, nil
	}
	return s.readEncryptedPackRange(ctx, packKey, metadata, 0, firstPlaintextLength)
}

func (s *Store) loadEncryptedPackTable(ctx context.Context, packKey string, initialBytes []byte, initialReadSize int64) (*PackFile, []byte, error) {
	resolveDEK, err := s.packDEKResolver(ctx, packKey)
	if err != nil {
		return nil, nil, err
	}
	metadata, err := s.parseAndCachePackMetadata(ctx, packKey, initialBytes, initialReadSize)
	if err != nil {
		return nil, nil, err
	}
	totalPlaintextSize, err := aead.PlaintextSize(metadata.ciphertextSize, metadata.chunkSize)
	if err != nil {
		return nil, nil, fmt.Errorf("invalid encrypted size for packfile %s: %w", packKey, err)
	}
	tableBytes, err := s.decryptInitialTablePrefix(ctx, packKey, resolveDEK, metadata, initialBytes, totalPlaintextSize)
	if err != nil {
		return nil, nil, err
	}
	totalTableSize, err := packTableSize(packKey, tableBytes)
	if err != nil {
		scoped.Log(ctx).Error(err, "invalid encrypted packfile header", "path", packKey)
		return nil, nil, err
	}
	if totalTableSize > totalPlaintextSize {
		return nil, nil, fmt.Errorf("short table for packfile %s: got %d bytes, want %d", packKey, totalPlaintextSize, totalTableSize)
	}
	if totalTableSize > int64(len(tableBytes)) {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
		tailBytes, err := s.readEncryptedPackRange(ctx, packKey, metadata, int64(len(tableBytes)), totalTableSize-int64(len(tableBytes)))
		if err != nil {
			return nil, nil, err
		}
		tableBytes = append(tableBytes, tailBytes...)
	}
	rawTable := tableBytes[:totalTableSize]
	packFile, err := DecodePackTable(bytes.NewReader(rawTable))
	if err != nil {
		scoped.Log(ctx).Error(err, "failed to decode table for encrypted packfile", "path", packKey)
		return nil, nil, fmt.Errorf("decode table for packfile %s: %w", packKey, err)
	}
	return packFile, rawTable, nil
}

func (s *Store) startPackPipe(ctx context.Context, packKey string, offset, length int64) (*io.PipeReader, func(error) error) {
	pipeReader, pipeWriter := io.Pipe()
	getCtx, cancelGet := context.WithCancel(ctx)
	getErrorChannel := make(chan error, 1)
	go func() {
		_, getErr := s.backend.GetObject(getCtx, "", packKey, offset, length, pipeWriter)
		getErrorChannel <- errors.Join(getErr, pipeWriter.CloseWithError(getErr))
	}()
	finishStream := func(readErr error) error {
		closeErr := pipeReader.CloseWithError(readErr)
		if readErr != nil {
			cancelGet()
		}
		getErr := <-getErrorChannel
		cancelGet()
		if readErr != nil {
			if getErr != nil && errors.Is(readErr, getErr) {
				return fmt.Errorf("read pack %s: %w", packKey, getErr)
			}
			return errors.Join(readErr, closeErr)
		}
		if getErr != nil {
			return fmt.Errorf("read pack %s: %w", packKey, getErr)
		}
		return closeErr
	}
	return pipeReader, finishStream
}

func (s *Store) openPackStream(ctx context.Context, packKey string, firstOffset, rangeLength int64) (io.Reader, func(error) error, error) {
	if rangeLength == 0 {
		return bytes.NewReader(nil), func(err error) error { return err }, nil
	}
	var metadata packCipherMetadata
	if s.packKeyResolver() != nil {
		var err error
		if metadata, err = s.ensurePackCipherMetadata(ctx, packKey); err != nil {
			return nil, nil, fmt.Errorf("read pack metadata %s: %w", packKey, err)
		}
	}
	if !metadata.encrypted {
		pipeReader, finishStream := s.startPackPipe(ctx, packKey, firstOffset, rangeLength)
		return pipeReader, finishStream, nil
	}
	cipherOffset, cipherLength, _, err := aead.CiphertextRange(0, firstOffset+rangeLength, metadata.ciphertextSize, metadata.chunkSize)
	if err != nil {
		return nil, nil, fmt.Errorf("compute encrypted stream range for pack %s: %w", packKey, err)
	}
	readLength := cipherOffset + cipherLength
	if readLength < metadata.ciphertextSize {
		// One lookahead byte ensures NewDecryptReader marks the last covering block non-final
		// and GetObject finishes cleanly without hitting ErrClosedPipe.
		readLength++
	}
	pipeReader, finishStream := s.startPackPipe(ctx, packKey, 0, readLength)
	resolveDEK, err := s.packDEKResolver(ctx, packKey)
	if err != nil {
		return nil, nil, finishStream(err)
	}
	decryptReader, err := aead.NewDecryptReader(pipeReader, resolveDEK, packKey)
	if err != nil {
		return nil, nil, finishStream(fmt.Errorf("decrypt pack %s: %w", packKey, err))
	}
	if firstOffset > 0 {
		if _, err := io.CopyN(io.Discard, decryptReader, firstOffset); err != nil {
			return nil, nil, finishStream(fmt.Errorf("skip prefix of encrypted pack %s: %w", packKey, err))
		}
	}
	return decryptReader, finishStream, nil
}
