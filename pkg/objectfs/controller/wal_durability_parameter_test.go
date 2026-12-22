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

package controller

import (
	"strings"
	"testing"

	"github.com/container-storage-interface/spec/lib/go/csi"
	pb "github.com/gke-labs/in-cluster-storage/pkg/api/objectfs/v1alpha1"
	walclient "github.com/gke-labs/in-cluster-storage/pkg/wal/client"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestWALDurability_CSIParameter(t *testing.T) {
	ctx := t.Context()
	environment := newDurabilityTestEnvironment(t, ctx)

	server1 := newServerWithWALDurability(t, environment, walclient.Witness)
	csiController := NewCSIController(server1)

	create := func(controller *CSIController, name string, parameters map[string]string) error {
		_, err := controller.CreateVolume(ctx, &csi.CreateVolumeRequest{
			Name:               name,
			VolumeCapabilities: mountCapability(),
			Parameters:         parameters,
		})
		return err
	}

	cases := []struct {
		name           string
		parameterValue string
		wantEffective  pb.WalDurability
		wantStored     pb.WalDurability
	}{
		{"vol-wal-local", "local", pb.WalDurability_LOCAL, pb.WalDurability_LOCAL},
		{"vol-wal-witness", "witness", pb.WalDurability_WITNESS, pb.WalDurability_WITNESS},
		{"vol-wal-permanent", "permanent", pb.WalDurability_PERMANENT, pb.WalDurability_PERMANENT},
		{"vol-wal-default", "", pb.WalDurability_WITNESS, pb.WalDurability_WAL_DURABILITY_UNSPECIFIED},
	}
	for _, testCase := range cases {
		parameters := map[string]string{}
		if testCase.parameterValue != "" {
			parameters["wal-durability"] = testCase.parameterValue
		}
		if err := create(csiController, testCase.name, parameters); err != nil {
			t.Fatalf("CreateVolume(%s): %v", testCase.name, err)
		}
		volume, err := server1.getOrCreateVolume(ctx, testCase.name)
		if err != nil {
			t.Fatalf("getOrCreateVolume(%s): %v", testCase.name, err)
		}
		assertVolumeDurabilitySettings(t, volume, testCase.wantEffective, testCase.wantStored)
		assertVolumeWALDurability(ctx, t, server1, testCase.name, testCase.wantStored)
	}

	// Invalid value is rejected naming accepted values and does not create the volume.
	if err := create(csiController, "vol-wal-invalid", map[string]string{"wal-durability": "bogus"}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("invalid wal-durability code = %v, want InvalidArgument (err=%v)", status.Code(err), err)
	} else {
		for _, accepted := range []string{"local", "witness", "permanent"} {
			if !strings.Contains(err.Error(), accepted) {
				t.Fatalf("invalid wal-durability error %q missing accepted value %q", err.Error(), accepted)
			}
		}
	}
	server1.mu.RLock()
	_, exists := server1.volumes["vol-wal-invalid"]
	server1.mu.RUnlock()
	if exists {
		t.Fatal("vol-wal-invalid was unexpectedly created")
	}

	// Idempotent re-create with matching or omitted parameter succeeds; conflicting value fails
	// with AlreadyExists without modifying any volume settings.
	if err := create(csiController, "vol-wal-local", map[string]string{"wal-durability": "local"}); err != nil {
		t.Fatalf("idempotent CreateVolume same wal-durability: %v", err)
	}
	if err := create(csiController, "vol-wal-local", nil); err != nil {
		t.Fatalf("idempotent CreateVolume omitted wal-durability: %v", err)
	}
	if err := create(csiController, "vol-wal-local", map[string]string{
		"wal-durability": "permanent",
		"consistency":    "close-to-open",
	}); status.Code(err) != codes.AlreadyExists {
		t.Fatalf("conflicting wal-durability code = %v, want AlreadyExists (err=%v)", status.Code(err), err)
	}
	localVolume, err := server1.getOrCreateVolume(ctx, "vol-wal-local")
	if err != nil {
		t.Fatalf("getOrCreateVolume(vol-wal-local): %v", err)
	}
	assertVolumeDurabilitySettings(t, localVolume, pb.WalDurability_LOCAL, pb.WalDurability_LOCAL)
	if localVolume.StoredConsistencyMode() != pb.ConsistencyMode_CONSISTENCY_MODE_UNSPECIFIED {
		t.Fatalf("consistency mode changed after rejected re-create: %v", localVolume.StoredConsistencyMode())
	}

	if err := server1.Close(); err != nil {
		t.Fatalf("server1.Close: %v", err)
	}

	// Restart with a different controller default: stored values survive, unset adopts new default.
	server2 := newServerWithWALDurability(t, environment, walclient.Permanent)
	defer func() {
		if err := server2.Close(); err != nil {
			t.Errorf("server2.Close: %v", err)
		}
	}()
	for _, testCase := range []struct {
		name          string
		wantEffective pb.WalDurability
		wantStored    pb.WalDurability
	}{
		{"vol-wal-local", pb.WalDurability_LOCAL, pb.WalDurability_LOCAL},
		{"vol-wal-witness", pb.WalDurability_WITNESS, pb.WalDurability_WITNESS},
		{"vol-wal-default", pb.WalDurability_PERMANENT, pb.WalDurability_WAL_DURABILITY_UNSPECIFIED},
	} {
		volume, err := server2.getOrCreateVolume(ctx, testCase.name)
		if err != nil {
			t.Fatalf("getOrCreateVolume(%s) after restart: %v", testCase.name, err)
		}
		assertVolumeDurabilitySettings(t, volume, testCase.wantEffective, testCase.wantStored)
		assertVolumeWALDurability(ctx, t, server2, testCase.name, testCase.wantStored)
	}
}

func TestCSICreateVolume_ParameterKeyValidation(t *testing.T) {
	ctx := t.Context()
	server := NewTestServer(t, NewMemoryBackend())
	csiController := NewCSIController(server)

	// Unknown parameter keys are rejected without creating the volume.
	for _, badKey := range []string{"wal_durability", "unknown-param", "volumeID"} {
		volumeName := "vol-bad-" + strings.ReplaceAll(badKey, "_", "-")
		_, err := csiController.CreateVolume(ctx, &csi.CreateVolumeRequest{
			Name:               volumeName,
			VolumeCapabilities: mountCapability(),
			Parameters:         map[string]string{badKey: "local"},
		})
		if status.Code(err) != codes.InvalidArgument {
			t.Fatalf("key %q: code = %v, want InvalidArgument (err=%v)", badKey, status.Code(err), err)
		}
		if !strings.Contains(err.Error(), badKey) {
			t.Fatalf("key %q: error %q does not name rejected key", badKey, err.Error())
		}
		server.mu.RLock()
		_, exists := server.volumes[volumeName]
		server.mu.RUnlock()
		if exists {
			t.Fatalf("volume %s was unexpectedly created for unknown key %q", volumeName, badKey)
		}
	}

	// All known ObjectFS keys and Kubernetes CSI extra-create-metadata keys are accepted.
	_, err := csiController.CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name:               "vol-known-params",
		VolumeCapabilities: mountCapability(),
		Parameters: map[string]string{
			"consistency":                      "close-to-open",
			"metadata-durability":              "operation",
			"blob-durability":                  "local",
			"wal-durability":                   "witness",
			"mode":                             "exclusive-local",
			"checkpointInterval":               "10s",
			"csi.storage.k8s.io/pvc/name":      "my-pvc",
			"csi.storage.k8s.io/pv/name":       "pvc-1234",
			"csi.storage.k8s.io/pvc/namespace": "default",
		},
	})
	if err != nil {
		t.Fatalf("CreateVolume with known parameters failed: %v", err)
	}
}
