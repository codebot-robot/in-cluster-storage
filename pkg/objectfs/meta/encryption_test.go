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

package meta

import (
	"bytes"
	"errors"
	"strings"
	"testing"
	"time"

	pb "github.com/gke-labs/in-cluster-storage/pkg/api/objectfs/v1alpha1"
	"github.com/gke-labs/in-cluster-storage/pkg/crypto/aead"
	"github.com/gke-labs/in-cluster-storage/pkg/objectfs/blob"
	"github.com/gke-labs/in-cluster-storage/pkg/objectstore"
	"github.com/gke-labs/in-cluster-storage/pkg/objectstore/inmemorystorage"
	"github.com/gke-labs/in-cluster-storage/pkg/wal/streamserver/streamservertest"
)

func makeTestKEK(seed byte) [aead.KeySize]byte {
	var key [aead.KeySize]byte
	for i := range key {
		key[i] = seed + byte(i)
	}
	return key
}

func TestVolumeKeyWrappingPersistsAndRotatesKEK(t *testing.T) {
	ctx := t.Context()
	serverTest, _ := streamservertest.Start(ctx, t)
	clock := streamservertest.NewFakeClock(time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC))

	kekV1 := makeTestKEK(0x10)
	kekV2 := makeTestKEK(0x80)
	providerV1, err := aead.NewFileKeyProvider("kek-v1", map[string][aead.KeySize]byte{
		"kek-v1": kekV1,
	})
	if err != nil {
		t.Fatalf("NewFileKeyProvider(v1): %v", err)
	}

	openWithProvider := func(provider aead.KeyProvider) (*Controller, func()) {
		t.Helper()
		stream := openMetaStream(ctx, t, serverTest, serverTest.Client)
		controller, err := New(ctx, Config{
			Stream:      stream,
			Clock:       clock,
			KeyProvider: provider,
		})
		if err != nil {
			_ = stream.Close()
			t.Fatalf("meta.New: %v", err)
		}
		return controller, func() {
			if err := stream.Close(); err != nil {
				t.Errorf("stream.Close: %v", err)
			}
		}
	}

	controller1, close1 := openWithProvider(providerV1)
	created1, err := controller1.CreateVolume(ctx, &pb.CreateVolumeRequest{VolumeId: "vol-1"})
	if err != nil {
		t.Fatalf("CreateVolume(vol-1): %v", err)
	}
	created2, err := controller1.CreateVolume(ctx, &pb.CreateVolumeRequest{VolumeId: "vol-2"})
	if err != nil {
		t.Fatalf("CreateVolume(vol-2): %v", err)
	}

	info1 := created1.GetVolume()
	info2 := created2.GetVolume()
	if info1.GetKekId() != "kek-v1" || len(info1.GetWrappedVolumeKey()) == 0 {
		t.Fatalf("vol-1 missing wrapped key: kek_id=%q len=%d", info1.GetKekId(), len(info1.GetWrappedVolumeKey()))
	}
	if info2.GetKekId() != "kek-v1" || len(info2.GetWrappedVolumeKey()) == 0 {
		t.Fatalf("vol-2 missing wrapped key: kek_id=%q len=%d", info2.GetKekId(), len(info2.GetWrappedVolumeKey()))
	}

	key1, encrypted1, err := UnwrapVolumeKey(providerV1, info1)
	if err != nil || !encrypted1 {
		t.Fatalf("UnwrapVolumeKey(vol-1): encrypted=%v err=%v", encrypted1, err)
	}
	key2, encrypted2, err := UnwrapVolumeKey(providerV1, info2)
	if err != nil || !encrypted2 {
		t.Fatalf("UnwrapVolumeKey(vol-2): encrypted=%v err=%v", encrypted2, err)
	}
	var zeroKey [aead.KeySize]byte
	if key1 == zeroKey || key2 == zeroKey {
		t.Fatalf("expected non-zero volume keys")
	}
	if key1 == key2 {
		t.Fatalf("expected unique volume keys per volume, both got %x", key1)
	}
	if bytes.Equal(info1.GetWrappedVolumeKey(), info2.GetWrappedVolumeKey()) {
		t.Fatalf("expected distinct wrapped_volume_key ciphertexts per volume")
	}
	close1()

	// Restart with rotated primary KEK (kek-v2 primary, kek-v1 retained for decryption).
	providerV2, err := aead.NewFileKeyProvider("kek-v2", map[string][aead.KeySize]byte{
		"kek-v1": kekV1,
		"kek-v2": kekV2,
	})
	if err != nil {
		t.Fatalf("NewFileKeyProvider(v2): %v", err)
	}
	controller2, close2 := openWithProvider(providerV2)
	defer close2()

	got1, err := controller2.GetVolume(ctx, &pb.GetVolumeRequest{VolumeId: "vol-1"})
	if err != nil {
		t.Fatalf("GetVolume(vol-1) after restart: %v", err)
	}
	unwrapped1AfterRestart, encryptedAfterRestart, err := UnwrapVolumeKey(providerV2, got1.GetVolume())
	if err != nil || !encryptedAfterRestart {
		t.Fatalf("UnwrapVolumeKey(vol-1) after KEK rotation: encrypted=%v err=%v", encryptedAfterRestart, err)
	}
	if unwrapped1AfterRestart != key1 {
		t.Fatalf("unwrapped K_vol mismatch after restart: got %x, want %x", unwrapped1AfterRestart, key1)
	}

	created3, err := controller2.CreateVolume(ctx, &pb.CreateVolumeRequest{VolumeId: "vol-3"})
	if err != nil {
		t.Fatalf("CreateVolume(vol-3) after KEK rotation: %v", err)
	}
	if created3.GetVolume().GetKekId() != "kek-v2" {
		t.Fatalf("vol-3 kek_id = %q, want %q", created3.GetVolume().GetKekId(), "kek-v2")
	}
	key3, encrypted3, err := UnwrapVolumeKey(providerV2, created3.GetVolume())
	if err != nil || !encrypted3 || key3 == zeroKey {
		t.Fatalf("UnwrapVolumeKey(vol-3): encrypted=%v err=%v", encrypted3, err)
	}

	// Unwrapping an encrypted volume with no KeyProvider fails clearly.
	if _, _, err := UnwrapVolumeKey(nil, got1.GetVolume()); err == nil || !strings.Contains(err.Error(), "no KeyProvider") {
		t.Fatalf("UnwrapVolumeKey(nil, encrypted) = %v, want clear missing-KeyProvider error", err)
	}
	// Incomplete encryption metadata fails clearly.
	if _, _, err := UnwrapVolumeKey(providerV2, &pb.VolumeInfo{VolumeId: "bad", KekId: "kek-v1"}); err == nil {
		t.Fatalf("expected error for kek_id without wrapped_volume_key")
	}
	if _, _, err := UnwrapVolumeKey(providerV2, &pb.VolumeInfo{VolumeId: "bad", WrappedVolumeKey: []byte{1, 2, 3}}); err == nil {
		t.Fatalf("expected error for wrapped_volume_key without kek_id")
	}
}

func TestVolumeKeyDisabledWhenNoKeyProvider(t *testing.T) {
	ctx := t.Context()
	serverTest, _ := streamservertest.Start(ctx, t)
	clock := streamservertest.NewFakeClock(time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC))

	controller, closeController := openMetaController(ctx, t, serverTest, clock, nil, 0)
	defer closeController()

	created, err := controller.CreateVolume(ctx, &pb.CreateVolumeRequest{VolumeId: "plain-vol"})
	if err != nil {
		t.Fatalf("CreateVolume(plain-vol): %v", err)
	}
	if created.GetVolume().GetKekId() != "" || len(created.GetVolume().GetWrappedVolumeKey()) != 0 {
		t.Fatalf("expected empty encryption fields when KeyProvider is nil, got kek_id=%q len=%d",
			created.GetVolume().GetKekId(), len(created.GetVolume().GetWrappedVolumeKey()))
	}
	key, encrypted, err := UnwrapVolumeKey(nil, created.GetVolume())
	if err != nil || encrypted || key != ([aead.KeySize]byte{}) {
		t.Fatalf("UnwrapVolumeKey(plain-vol) = (%x, %v, %v), want (zero, false, nil)", key, encrypted, err)
	}
}

func TestLoadOrCreateMetaKey(t *testing.T) {
	ctx := t.Context()
	backend := inmemorystorage.New()
	if key, encrypted, err := LoadOrCreateMetaKey(ctx, backend, nil); err != nil || encrypted || key != ([aead.KeySize]byte{}) {
		t.Fatalf("LoadOrCreateMetaKey(plain) = (%x, %v, %v), want (zero, false, nil)", key, encrypted, err)
	}

	kekV1 := makeTestKEK(0x31)
	providerV1, err := aead.NewFileKeyProvider("kek-v1", map[string][aead.KeySize]byte{"kek-v1": kekV1})
	if err != nil {
		t.Fatalf("NewFileKeyProvider(v1): %v", err)
	}
	providerV2, err := aead.NewFileKeyProvider("kek-v2", map[string][aead.KeySize]byte{"kek-v1": kekV1, "kek-v2": makeTestKEK(0x91)})
	if err != nil {
		t.Fatalf("NewFileKeyProvider(v2): %v", err)
	}

	// Existing plaintext meta stream objects must prevent creating meta/encryption-key.json.
	plaintextBackend := inmemorystorage.New()
	existingKey := "streams/" + MetaStreamID.String() + "/snapshots/memory/00000000000000000001.snap"
	existingStream := blob.NewByteStreamFromBytes([]byte("{}"))
	if _, err := plaintextBackend.PutObject(ctx, "", existingKey, existingStream); err != nil {
		t.Fatalf("PutObject(existing plaintext): %v", err)
	}
	if err := existingStream.Close(); err != nil {
		t.Fatalf("Close existing stream: %v", err)
	}
	if _, _, err := LoadOrCreateMetaKey(ctx, plaintextBackend, providerV1); err == nil || !strings.Contains(err.Error(), "plaintext meta stream") {
		t.Fatalf("LoadOrCreateMetaKey(existing plaintext) = %v, want plaintext refusal error", err)
	}
	var unused bytes.Buffer
	if _, err := plaintextBackend.GetObject(ctx, "", MetaEncryptionKeyObjectKey, 0, 0, &unused); !errors.Is(err, objectstore.ErrNotFound) {
		t.Fatalf("meta encryption key object should not be written on refusal, got err=%v", err)
	}

	metaKey1, encrypted, err := LoadOrCreateMetaKey(ctx, backend, providerV1)
	if err != nil || !encrypted || metaKey1 == ([aead.KeySize]byte{}) {
		t.Fatalf("LoadOrCreateMetaKey(create) = (encrypted=%v, err=%v)", encrypted, err)
	}
	metaKey2, encrypted, err := LoadOrCreateMetaKey(ctx, backend, providerV2)
	if err != nil || !encrypted || metaKey2 != metaKey1 {
		t.Fatalf("LoadOrCreateMetaKey(rotated) = (encrypted=%v, match=%v, err=%v)", encrypted, metaKey2 == metaKey1, err)
	}
	if _, _, err := LoadOrCreateMetaKey(ctx, backend, nil); err == nil || !strings.Contains(err.Error(), "no KeyProvider") {
		t.Fatalf("LoadOrCreateMetaKey(nil) = %v, want missing KeyProvider error", err)
	}
}

func TestEncryptedMetaSnapshotAndClose(t *testing.T) {
	ctx := t.Context()
	backend := inmemorystorage.New()
	serverTest, _ := streamservertest.Start(ctx, t, streamservertest.WithBackend(backend))
	clock := streamservertest.NewFakeClock(time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC))

	provider, err := aead.NewFileKeyProvider("kek-v1", map[string][aead.KeySize]byte{"kek-v1": makeTestKEK(0x31)})
	if err != nil {
		t.Fatalf("NewFileKeyProvider: %v", err)
	}
	metaKey, _, err := LoadOrCreateMetaKey(ctx, backend, provider)
	if err != nil {
		t.Fatalf("LoadOrCreateMetaKey: %v", err)
	}

	stream1 := openMetaStream(ctx, t, serverTest, serverTest.Client)
	controller1, err := New(ctx, Config{Stream: stream1, Backend: backend, Clock: clock, KeyProvider: provider, MetaKey: &metaKey})
	if err != nil {
		t.Fatalf("meta.New(1): %v (close=%v)", err, stream1.Close())
	}
	const secretVolumeID = "secret-meta-volume-99"
	if _, err := controller1.CreateVolume(ctx, &pb.CreateVolumeRequest{VolumeId: secretVolumeID}); err != nil {
		t.Fatalf("CreateVolume: %v", err)
	}
	location, position, err := controller1.Snapshot(ctx)
	if err != nil || location == "" || position == 0 {
		t.Fatalf("Snapshot() = (%q, %d, %v)", location, position, err)
	}
	if _, err := controller1.CreateVolume(ctx, &pb.CreateVolumeRequest{VolumeId: "post-snapshot-vol"}); err != nil {
		t.Fatalf("CreateVolume(post-snapshot): %v", err)
	}
	controller1.Close()
	if _, _, err := controller1.Snapshot(ctx); !errors.Is(err, errMetaKeyClosed) {
		t.Fatalf("Snapshot after Close = %v, want %v", err, errMetaKeyClosed)
	}
	if err := stream1.Close(); err != nil {
		t.Fatalf("stream1.Close: %v", err)
	}

	var rawSnapshot bytes.Buffer
	if _, err := backend.GetObject(ctx, "", location, 0, 0, &rawSnapshot); err != nil {
		t.Fatalf("GetObject(%q): %v", location, err)
	}
	if bytes.Contains(rawSnapshot.Bytes(), []byte(secretVolumeID)) {
		t.Fatalf("raw meta snapshot %q leaked plaintext volume ID %q", location, secretVolumeID)
	}

	stream2 := openMetaStream(ctx, t, serverTest, serverTest.Client)
	t.Cleanup(func() {
		if closeErr := stream2.Close(); closeErr != nil {
			t.Errorf("stream2.Close: %v", closeErr)
		}
	})
	controller2, err := New(ctx, Config{Stream: stream2, Backend: backend, Clock: clock, KeyProvider: provider, MetaKey: &metaKey})
	if err != nil {
		t.Fatalf("meta.New(2): %v", err)
	}
	defer controller2.Close()
	if got, err := controller2.GetVolume(ctx, &pb.GetVolumeRequest{VolumeId: secretVolumeID}); err != nil || got.GetVolume().GetVolumeId() != secretVolumeID {
		t.Fatalf("GetVolume after encrypted meta snapshot restore: got=%v err=%v", got, err)
	}
}
