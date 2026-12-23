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

package main

import (
	"bytes"
	"crypto/x509"
	"encoding/base64"
	"flag"
	"io"
	"math"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/cockroachdb/pebble/v2"
	pb "github.com/gke-labs/in-cluster-storage/pkg/api/objectfs/v1alpha1"
	storageoptions "github.com/gke-labs/in-cluster-storage/pkg/options"
	"github.com/gke-labs/in-cluster-storage/pkg/sds"
	"github.com/gke-labs/in-cluster-storage/pkg/sds/projection/table"
	"k8s.io/klog/v2"
)

func defaultTestOptions() *Options {
	var defaults Options
	defaults.InitDefaults()
	return &defaults
}

func bindTestOptions(t *testing.T) (*Options, *flag.FlagSet) {
	t.Helper()
	var parsed Options
	flagSet := flag.NewFlagSet("test", flag.ContinueOnError)
	flagSet.SetOutput(io.Discard)
	if err := storageoptions.Parse(flagSet, nil, &parsed); err != nil {
		t.Fatalf("options.Parse failed: %v", err)
	}
	return &parsed, flagSet
}

func TestParseEndpoint(t *testing.T) {
	tests := []struct {
		endpoint  string
		wantProto string
		wantAddr  string
		wantErr   bool
	}{
		{"unix:///tmp/csi.sock", "unix", "/tmp/csi.sock", false},
		{"tcp://127.0.0.1:50051", "tcp", "127.0.0.1:50051", false},
		{"http://127.0.0.1:50051", "", "", true},
		{"invalid", "", "", true},
	}

	for _, tt := range tests {
		proto, addr, err := parseEndpoint(tt.endpoint)
		if (err != nil) != tt.wantErr {
			t.Errorf("parseEndpoint(%q) error = %v, wantErr %v", tt.endpoint, err, tt.wantErr)
			continue
		}
		if !tt.wantErr {
			if proto != tt.wantProto || addr != tt.wantAddr {
				t.Errorf("parseEndpoint(%q) = (%q, %q), want (%q, %q)", tt.endpoint, proto, addr, tt.wantProto, tt.wantAddr)
			}
		}
	}
}

func TestMetadataIndexFlag(t *testing.T) {
	options, flagSet := bindTestOptions(t)
	flagOption := flagSet.Lookup("metadata-index")
	if flagOption == nil {
		t.Fatal("flag --metadata-index not registered")
	}
	if flagOption.DefValue != "sqlite" {
		t.Errorf("default value = %q, want sqlite", flagOption.DefValue)
	}
	for _, accepted := range []string{"table", "sqlite"} {
		if err := flagOption.Value.Set(accepted); err != nil || string(options.MetadataIndex) != accepted {
			t.Fatalf("Set(%q) error = %v, got %q", accepted, err, options.MetadataIndex)
		}
	}
	err := flagOption.Value.Set("memory")
	if err == nil || !strings.Contains(err.Error(), "sqlite") || !strings.Contains(err.Error(), "table") {
		t.Errorf("Set(memory) error = %v, want error naming accepted values sqlite and table", err)
	}
	if err := flagSet.Parse([]string{"--metadata-index=memory"}); err == nil {
		t.Fatal("expected flagSet.Parse to fail for --metadata-index=memory")
	}
}

func TestMetadataIndexCacheMBFlag(t *testing.T) {
	_, flagSet := bindTestOptions(t)
	f := flagSet.Lookup("metadata-index-cache-mb")
	if f == nil {
		t.Fatal("flag --metadata-index-cache-mb not registered")
	}
	if f.DefValue != "64" {
		t.Errorf("default value = %q, want 64", f.DefValue)
	}
}

// TestMaxLocalStagingBytesFlag verifies that --max-local-staging-bytes is registered with a 16 GiB default.
// Requires no locks held.
func TestMaxLocalStagingBytesFlag(t *testing.T) {
	_, flagSet := bindTestOptions(t)
	flagOption := flagSet.Lookup("max-local-staging-bytes")
	if flagOption == nil {
		t.Fatal("flag --max-local-staging-bytes not registered")
	}
	if flagOption.DefValue != "17179869184" {
		t.Errorf("default value = %q, want 17179869184", flagOption.DefValue)
	}
}

// TestLocalPackCacheTargetBytesFlag verifies that --local-pack-cache-target-bytes is registered with a 1 GiB default.
func TestLocalPackCacheTargetBytesFlag(t *testing.T) {
	_, flagSet := bindTestOptions(t)
	flagOption := flagSet.Lookup("local-pack-cache-target-bytes")
	if flagOption == nil {
		t.Fatal("flag --local-pack-cache-target-bytes not registered")
	}
	if flagOption.DefValue != "1073741824" {
		t.Errorf("default value = %q, want 1073741824", flagOption.DefValue)
	}
	if !strings.Contains(flagOption.Usage, "1 GiB") || !strings.Contains(flagOption.Usage, "0 disables") {
		t.Errorf("usage = %q, want mentioning 1 GiB default and 0 disables", flagOption.Usage)
	}
}

func TestWalDurabilityFlag(t *testing.T) {
	options, flagSet := bindTestOptions(t)
	f := flagSet.Lookup("wal-durability")
	if f == nil {
		t.Fatal("flag --wal-durability not registered")
	}
	if f.DefValue != "witness" {
		t.Errorf("default value = %q, want witness", f.DefValue)
	}
	if err := f.Value.Set("local"); err != nil {
		t.Fatalf("Set local failed: %v", err)
	}
	if pb.WalDurability(options.WALDurability) != pb.WalDurability_LOCAL {
		t.Errorf("options.WALDurability = %v, want %v", options.WALDurability, pb.WalDurability_LOCAL)
	}
	if err := f.Value.Set("permanent"); err != nil {
		t.Fatalf("Set permanent failed: %v", err)
	}
	if pb.WalDurability(options.WALDurability) != pb.WalDurability_PERMANENT {
		t.Errorf("options.WALDurability = %v, want %v", options.WALDurability, pb.WalDurability_PERMANENT)
	}
	err := f.Value.Set("invalid")
	if err == nil || !strings.Contains(err.Error(), "local") || !strings.Contains(err.Error(), "witness") || !strings.Contains(err.Error(), "permanent") {
		t.Errorf("Set invalid error = %v, want error naming accepted values local, witness, permanent", err)
	}
	if err := flagSet.Parse([]string{"--wal-durability=invalid"}); err == nil {
		t.Fatal("expected flagSet.Parse to fail for --wal-durability=invalid")
	}
}

// TestMetadataDurabilityFlag verifies that the --metadata-durability flag registers with default
// operation and accepts valid modes while rejecting unknown values with accepted ones listed.
func TestMetadataDurabilityFlag(t *testing.T) {
	options, flagSet := bindTestOptions(t)
	flagOption := flagSet.Lookup("metadata-durability")
	if flagOption == nil {
		t.Fatal("flag --metadata-durability not registered")
	}
	if flagOption.DefValue != "operation" {
		t.Errorf("default value = %q, want operation", flagOption.DefValue)
	}
	if err := flagOption.Value.Set("barrier"); err != nil {
		t.Fatalf("Set barrier failed: %v", err)
	}
	if pb.MetadataDurability(options.MetadataDurability) != pb.MetadataDurability_BARRIER {
		t.Errorf("options.MetadataDurability = %v, want %v", options.MetadataDurability, pb.MetadataDurability_BARRIER)
	}
	if err := flagOption.Value.Set("operation"); err != nil {
		t.Fatalf("Set operation failed: %v", err)
	}
	if pb.MetadataDurability(options.MetadataDurability) != pb.MetadataDurability_OPERATION {
		t.Errorf("options.MetadataDurability = %v, want %v", options.MetadataDurability, pb.MetadataDurability_OPERATION)
	}
	err := flagOption.Value.Set("invalid")
	if err == nil || !strings.Contains(err.Error(), "barrier") || !strings.Contains(err.Error(), "operation") {
		t.Errorf("Set invalid error = %v, want error naming accepted values barrier and operation", err)
	}
	if err := flagSet.Parse([]string{"--metadata-durability=invalid"}); err == nil {
		t.Fatal("expected flagSet.Parse to fail for --metadata-durability=invalid")
	}
}

func TestShutdownTimeoutFlag(t *testing.T) {
	options, flagSet := bindTestOptions(t)
	shutdownFlag := flagSet.Lookup("shutdown-timeout")
	if shutdownFlag == nil {
		t.Fatal("flag --shutdown-timeout not registered")
	}
	if shutdownFlag.DefValue != "20s" {
		t.Errorf("default value = %q, want 20s", shutdownFlag.DefValue)
	}
	if options.ShutdownTimeout != 20*time.Second {
		t.Errorf("options.ShutdownTimeout = %v, want 20s", options.ShutdownTimeout)
	}
	if !strings.Contains(shutdownFlag.Usage, "attempt") || !strings.Contains(shutdownFlag.Usage, "retry") {
		t.Errorf("usage = %q, want per-attempt retry description", shutdownFlag.Usage)
	}
}

func TestCompactDeleteGracePeriodFlag(t *testing.T) {
	options, flagSet := bindTestOptions(t)
	graceFlag := flagSet.Lookup("compact-delete-grace-period")
	if graceFlag == nil {
		t.Fatal("flag --compact-delete-grace-period not registered")
	}
	if graceFlag.DefValue != "15m0s" {
		t.Errorf("default value = %q, want 15m0s", graceFlag.DefValue)
	}
	if options.CompactDeleteGracePeriod != 15*time.Minute {
		t.Errorf("options.CompactDeleteGracePeriod = %v, want 15m", options.CompactDeleteGracePeriod)
	}
}

func TestVolumeIdleTimeoutFlag(t *testing.T) {
	options, flagSet := bindTestOptions(t)
	idleFlag := flagSet.Lookup("volume-idle-timeout")
	if idleFlag == nil {
		t.Fatal("flag --volume-idle-timeout not registered")
	}
	if idleFlag.DefValue != "30m0s" {
		t.Errorf("default value = %q, want 30m0s", idleFlag.DefValue)
	}
	if options.VolumeIdleTimeout != 30*time.Minute {
		t.Errorf("options.VolumeIdleTimeout = %v, want 30m", options.VolumeIdleTimeout)
	}

	options.Backend = "memory://"
	options.MetadataDir = "/tmp/meta"
	options.WALDir = "/tmp/wal"
	options.WALTarget = "localhost:50051"
	options.VolumeIdleTimeout = 0
	if err := options.Validate(); err != nil {
		t.Fatalf("Validate with 0 timeout failed: %v", err)
	}
	options.VolumeIdleTimeout = -time.Second
	if err := options.Validate(); err == nil || !strings.Contains(err.Error(), "volume-idle-timeout") {
		t.Fatalf("Validate with negative timeout = %v, want volume-idle-timeout error", err)
	}
}

func TestOptionsParseAndValidate(t *testing.T) {
	var options Options
	flagSet := flag.NewFlagSet("test", flag.ContinueOnError)
	flagSet.SetOutput(io.Discard)
	klog.InitFlags(flagSet)

	arguments := []string{
		"--v=2",
		"--backend=memory://",
		"--metadata-dir=/tmp/metadata",
		"--wal-dir=/tmp/wal",
		"--wal-target=127.0.0.1:50051",
		"--port=8080",
		"--trust-domain=example.local",
		"--wal-durability=permanent",
		"--metadata-durability=barrier",
		"--csi-endpoint=unix:///tmp/csi.sock",
	}
	if err := storageoptions.Parse(flagSet, arguments, &options); err != nil {
		t.Fatalf("options.Parse failed: %v", err)
	}

	if trustDomainFlag := flagSet.Lookup("trust-domain"); trustDomainFlag == nil {
		t.Fatal("flag --trust-domain not registered")
	} else if trustDomainFlag.DefValue != "cluster.local" {
		t.Errorf("trust-domain default = %q, want cluster.local", trustDomainFlag.DefValue)
	}
	if garbageCollectFlag := flagSet.Lookup("garbage-collect-interval"); garbageCollectFlag == nil {
		t.Fatal("flag --garbage-collect-interval not registered")
	} else if garbageCollectFlag.DefValue != "1h0m0s" {
		t.Errorf("garbage-collect-interval default = %q, want 1h0m0s", garbageCollectFlag.DefValue)
	}

	if options.Backend != "memory://" || options.MetadataDir != "/tmp/metadata" ||
		options.WALDir != "/tmp/wal" || options.WALTarget != "127.0.0.1:50051" ||
		options.Port != 8080 || options.TrustDomain != "example.local" ||
		pb.WalDurability(options.WALDurability) != pb.WalDurability_PERMANENT ||
		pb.MetadataDurability(options.MetadataDurability) != pb.MetadataDurability_BARRIER ||
		options.CSIEndpoint != "unix:///tmp/csi.sock" {
		t.Fatalf("parsed options mismatch: %+v", options)
	}
	if err := options.Validate(); err != nil {
		t.Fatalf("options.Validate() unexpected error: %v", err)
	}

	tests := []struct {
		name    string
		mutate  func(o *Options)
		wantErr string
	}{
		{"missing backend", func(o *Options) { o.Backend = "" }, "--backend"},
		{"missing metadata dir", func(o *Options) { o.MetadataDir = "" }, "--metadata-dir"},
		{"missing wal dir", func(o *Options) { o.WALDir = "" }, "--wal-dir"},
		{"missing wal target", func(o *Options) { o.WALTarget = "" }, "--wal-target"},
		{"invalid metadata index", func(o *Options) { o.MetadataIndex = "memory" }, "accepted values"},
		{"invalid csi endpoint", func(o *Options) { o.CSIEndpoint = "http://invalid" }, "invalid endpoint"},
		{"non-positive shutdown timeout", func(o *Options) { o.ShutdownTimeout = 0 }, "--shutdown-timeout"},
		{"negative max local staging bytes", func(o *Options) { o.MaxLocalStagingBytes = -1 }, "--max-local-staging-bytes"},
		{"negative local pack cache target bytes", func(o *Options) { o.LocalPackCacheTargetBytes = -1 }, "--local-pack-cache-target-bytes"},
		{"negative compact interval", func(o *Options) { o.CompactInterval = -time.Second }, "--compact-interval"},
		{"negative compact delete grace period", func(o *Options) { o.CompactDeleteGracePeriod = -time.Second }, "--compact-delete-grace-period"},
		{"negative garbage collect interval", func(o *Options) { o.GarbageCollectInterval = -time.Second }, "--garbage-collect-interval"},
		{"empty trust domain", func(o *Options) { o.TrustDomain = "" }, "--trust-domain"},
		{"uppercase trust domain", func(o *Options) { o.TrustDomain = "CLUSTER.LOCAL" }, "--trust-domain"},
		{"trust domain with port", func(o *Options) { o.TrustDomain = "cluster.local:8443" }, "--trust-domain"},
	}

	for _, testCase := range tests {
		t.Run(testCase.name, func(t *testing.T) {
			validOptions := options
			testCase.mutate(&validOptions)
			err := validOptions.Validate()
			if err == nil || !strings.Contains(err.Error(), testCase.wantErr) {
				t.Errorf("Validate() = %v, want error containing %q", err, testCase.wantErr)
			}
		})
	}

	insecureOptions := options
	insecureOptions.Insecure = true
	insecureOptions.TrustDomain = ""
	if err := insecureOptions.Validate(); err != nil {
		t.Errorf("Validate() with Insecure=true and empty TrustDomain failed: %v", err)
	}
}

func TestOptionsEnvAndPrecedence(t *testing.T) {
	defaults := *defaultTestOptions()
	tests := []struct {
		name           string
		env            map[string]string
		arguments      []string
		resolveOptions []storageoptions.ResolveOption
		mutateWant     func(*Options)
		wantErr        bool
	}{
		{
			name: "STORAGE env vars bind options",
			env: map[string]string{
				"STORAGE_WAL_DURABILITY":           "permanent",
				"STORAGE_METADATA_DURABILITY":      "barrier",
				"STORAGE_METADATA_INDEX":           "table",
				"STORAGE_BACKEND":                  "memory://",
				"STORAGE_COMPACT_INTERVAL":         "2m",
				"STORAGE_GARBAGE_COLLECT_INTERVAL": "30m",
			},
			mutateWant: func(o *Options) {
				o.WALDurability = walDurabilityOption(pb.WalDurability_PERMANENT)
				o.MetadataDurability = metadataDurabilityOption(pb.MetadataDurability_BARRIER)
				o.MetadataIndex = "table"
				o.Backend = "memory://"
				o.CompactInterval = 2 * time.Minute
				o.GarbageCollectInterval = 30 * time.Minute
			},
		},
		{
			name: "empty env vars preserve defaults",
			env:  map[string]string{"STORAGE_WAL_DURABILITY": "", "STORAGE_METADATA_INDEX": "", "STORAGE_COMPACT_INTERVAL": ""},
		},
		{
			name:      "explicit CLI flags override STORAGE env vars",
			env:       map[string]string{"STORAGE_WAL_DURABILITY": "permanent", "STORAGE_BACKEND": "s3://env", "STORAGE_COMPACT_INTERVAL": "2m"},
			arguments: []string{"--wal-durability=local", "--backend=memory://", "--compact-interval=0s"},
			mutateWant: func(o *Options) {
				o.WALDurability = walDurabilityOption(pb.WalDurability_LOCAL)
				o.Backend = "memory://"
				o.CompactInterval = 0
			},
		},
		{
			name:           "map binds custom option types",
			resolveOptions: []storageoptions.ResolveOption{storageoptions.WithMap(map[string]string{"walDurability": "local", "metadataDurability": "barrier", "metadataIndex": "table"})},
			mutateWant: func(o *Options) {
				o.WALDurability = walDurabilityOption(pb.WalDurability_LOCAL)
				o.MetadataDurability = metadataDurabilityOption(pb.MetadataDurability_BARRIER)
				o.MetadataIndex = "table"
			},
		},
		{
			name:    "invalid STORAGE env var fails",
			env:     map[string]string{"STORAGE_WAL_DURABILITY": "invalid"},
			wantErr: true,
		},
	}
	for _, testCase := range tests {
		t.Run(testCase.name, func(t *testing.T) {
			for key, value := range testCase.env {
				t.Setenv(key, value)
			}
			var parsed Options
			flagSet := flag.NewFlagSet("test", flag.ContinueOnError)
			flagSet.SetOutput(io.Discard)
			err := storageoptions.Parse(flagSet, testCase.arguments, &parsed, testCase.resolveOptions...)
			if (err != nil) != testCase.wantErr {
				t.Fatalf("Parse() error = %v, wantErr %v", err, testCase.wantErr)
			}
			if testCase.wantErr {
				return
			}
			want := defaults
			if testCase.mutateWant != nil {
				testCase.mutateWant(&want)
			}
			if parsed != want {
				t.Fatalf("Parse() = %+v, want %+v", parsed, want)
			}
		})
	}
}

func TestControllerTableRegistration(t *testing.T) {
	ctx := t.Context()
	cache := pebble.NewCache(64 * 1024 * 1024)
	defer cache.Unref()

	sds.RegisterIndexFactory(table.NewFactory(
		table.WithDisableWAL(true), // stream is the source of truth, position and rows move in one batch
		table.WithCache(cache),
	))

	factory, err := sds.GetIndexFactory("table")
	if err != nil {
		t.Fatalf("GetIndexFactory(table) failed: %v", err)
	}

	dir := t.TempDir()
	idx, err := factory.NewEmpty(ctx, "test-stream", dir)
	if err != nil {
		t.Fatalf("factory.NewEmpty failed: %v", err)
	}
	defer idx.Close()

	tableDB, ok := idx.(*table.DB)
	if !ok {
		t.Fatalf("expected *table.DB, got %T", idx)
	}
	if !tableDB.DisableWAL() {
		t.Errorf("tableDB.DisableWAL() = false, want true")
	}
}

func TestCheckLeafExpiry(t *testing.T) {
	ctx := t.Context()
	now := time.Now()

	t.Run("expired certificate", func(t *testing.T) {
		cert := &x509.Certificate{
			NotAfter: now.Add(-1 * time.Hour),
		}
		evaluateLeafExpiry(ctx, cert, now)
	})

	t.Run("warning when within 30 days of expiry (10 days left)", func(t *testing.T) {
		cert := &x509.Certificate{
			NotAfter: now.Add(10 * 24 * time.Hour),
		}
		evaluateLeafExpiry(ctx, cert, now)
	})

	t.Run("ok when well before 30-day window (200 days left)", func(t *testing.T) {
		cert := &x509.Certificate{
			NotAfter: now.Add(200 * 24 * time.Hour),
		}
		evaluateLeafExpiry(ctx, cert, now)
	})
}

func TestCheckStagingDiskSpace(t *testing.T) {
	tempDirectory := t.TempDir()
	assertRefusal := func(t *testing.T, err error, wants ...string) {
		t.Helper()
		if err == nil {
			t.Fatal("expected startup refusal, got nil")
		}
		errorMessage := err.Error()
		for _, want := range wants {
			if !strings.Contains(errorMessage, want) {
				t.Errorf("expected error to mention %q, got: %s", want, errorMessage)
			}
		}
	}

	t.Run("succeeds when disk space is sufficient", func(t *testing.T) {
		if err := checkStagingDiskSpace(tempDirectory, 1024, 1024, 1024); err != nil {
			t.Fatalf("checkStagingDiskSpace failed unexpectedly: %v", err)
		}
	})

	t.Run("skips check when both caps are disabled", func(t *testing.T) {
		if err := checkStagingDiskSpace(tempDirectory, 0, 0, int64(1)<<60); err != nil {
			t.Fatalf("expected check to be skipped when both caps are 0, got: %v", err)
		}
	})

	t.Run("counts existing regular files toward available space", func(t *testing.T) {
		existingDirectory := t.TempDir()
		var statfs syscall.Statfs_t
		if err := syscall.Statfs(existingDirectory, &statfs); err != nil {
			t.Fatalf("statfs failed: %v", err)
		}
		freeBytes := uint64(statfs.Bavail) * uint64(statfs.Bsize)
		const halfGiB, oneGiB = 512 * 1024 * 1024, 1024 * 1024 * 1024
		if freeBytes > math.MaxInt64-oneGiB {
			t.Skipf("free space %d too large for int64 cap test", freeBytes)
		}
		stagingCap := int64(freeBytes) + halfGiB
		if err := checkStagingDiskSpace(existingDirectory, 0, stagingCap, 0); err == nil {
			t.Fatal("expected refusal before existing files are present, got nil")
		}

		packDirectory := filepath.Join(existingDirectory, "volume-1", "staging")
		packPath := filepath.Join(packDirectory, "pack-1")
		if err := os.MkdirAll(packDirectory, 0755); err != nil {
			t.Fatalf("MkdirAll failed: %v", err)
		}
		if err := os.WriteFile(packPath, nil, 0644); err != nil {
			t.Fatalf("WriteFile failed: %v", err)
		}
		if err := os.Truncate(packPath, oneGiB); err != nil {
			t.Fatalf("Truncate failed: %v", err)
		}
		if err := checkStagingDiskSpace(existingDirectory, 0, stagingCap, 0); err != nil {
			t.Fatalf("expected check to pass once existing files are counted, got: %v", err)
		}
	})

	t.Run("refuses to start when caps exceed free space", func(t *testing.T) {
		hugeBytes := int64(1) << 60
		err := checkStagingDiskSpace(tempDirectory, hugeBytes, hugeBytes, defaultDiskMarginBytes)
		assertRefusal(t, err, "insufficient disk space", "required", "available", "--max-local-staging-bytes", "--local-pack-cache-target-bytes")
	})

	t.Run("refuses to start when required bytes overflow", func(t *testing.T) {
		err := checkStagingDiskSpace(tempDirectory, math.MaxInt64, math.MaxInt64, defaultDiskMarginBytes)
		assertRefusal(t, err, "insufficient disk space", "available", "--max-local-staging-bytes", "--local-pack-cache-target-bytes")
	})

	t.Run("startup refuses when caps exceed free space", func(t *testing.T) {
		options := defaultTestOptions()
		options.MetadataDir = tempDirectory
		options.MaxLocalStagingBytes = int64(1) << 60
		options.LocalPackCacheTargetBytes = int64(1) << 60
		_, err := startup(t.Context(), *options)
		assertRefusal(t, err, "insufficient disk space", "--max-local-staging-bytes", "--local-pack-cache-target-bytes")
	})
}

func TestStartupEncryptionKeyFile(t *testing.T) {
	tempDirectory := t.TempDir()

	baseOptions := func(keyFile string) Options {
		options := *defaultTestOptions()
		options.Insecure = true
		options.Port = 0
		options.Backend = "memory://"
		options.MetadataDir = filepath.Join(tempDirectory, "meta")
		options.WALDir = filepath.Join(tempDirectory, "wal")
		options.WALTarget = "127.0.0.1:1"
		options.MaxLocalStagingBytes = 0
		options.LocalPackCacheTargetBytes = 0
		options.EncryptionKeyFile = keyFile
		return options
	}

	t.Run("missing file fails fast", func(t *testing.T) {
		if _, err := startup(t.Context(), baseOptions(filepath.Join(tempDirectory, "does-not-exist.json"))); err == nil || !strings.Contains(err.Error(), "--encryption-key-file") {
			t.Fatalf("startup(missing key file) = %v, want --encryption-key-file error", err)
		}
	})

	t.Run("invalid JSON fails fast", func(t *testing.T) {
		badPath := filepath.Join(tempDirectory, "bad.json")
		if err := os.WriteFile(badPath, []byte(`{"primary_key_id":"kek-1","keys":{"kek-1":"not-base64!!!"}}`), 0600); err != nil {
			t.Fatalf("WriteFile: %v", err)
		}
		if _, err := startup(t.Context(), baseOptions(badPath)); err == nil || !strings.Contains(err.Error(), "--encryption-key-file") {
			t.Fatalf("startup(invalid key file) = %v, want --encryption-key-file error", err)
		}
	})

	t.Run("valid key file loads cleanly", func(t *testing.T) {
		validPath := filepath.Join(tempDirectory, "valid.json")
		encodedKey := base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{0x42}, 32))
		if err := os.WriteFile(validPath, []byte(`{"primary_key_id":"kek-1","keys":{"kek-1":"`+encodedKey+`"}}`), 0600); err != nil {
			t.Fatalf("WriteFile: %v", err)
		}
		result, err := startup(t.Context(), baseOptions(validPath))
		if err != nil {
			t.Fatalf("startup(valid key file): %v", err)
		}
		if err := result.server.Close(); err != nil {
			t.Fatalf("server.Close: %v", err)
		}
		if result.listener != nil {
			if err := result.listener.Close(); err != nil {
				t.Fatalf("listener.Close: %v", err)
			}
		}
		if result.tableCache != nil {
			result.tableCache.Unref()
		}
	})
}

func TestSnapshotPolicyFlag(t *testing.T) {
	_, flagSet := bindTestOptions(t)
	policyFlag := flagSet.Lookup("snapshot-policy")
	if policyFlag == nil {
		t.Fatal("flag --snapshot-policy not registered")
	}
	if policyFlag.DefValue != "" {
		t.Fatalf("default value = %q, want empty", policyFlag.DefValue)
	}

	validOptions := func(policy string) *Options {
		opts := defaultTestOptions()
		opts.Backend = "memory://"
		opts.MetadataDir = t.TempDir()
		opts.WALDir = t.TempDir()
		opts.WALTarget = "127.0.0.1:9000"
		opts.Insecure = true
		opts.SnapshotPolicy = policy
		return opts
	}

	for _, accepted := range []string{
		"",
		`{"keep_last":5}`,
		`{"keep_last":5,"tiers":[{"period":"DAILY","keep_count":30},{"period":"YEARLY"}]}`,
	} {
		if err := validOptions(accepted).Validate(); err != nil {
			t.Errorf("Validate(%q) failed: %v", accepted, err)
		}
	}
	for _, rejected := range []string{
		"keep_last=5",
		`{"tiers":[{"period":"DAILY","keep_count":0}]}`,
	} {
		if err := validOptions(rejected).Validate(); err == nil || !strings.Contains(err.Error(), "--snapshot-policy") {
			t.Errorf("Validate(%q) = %v, want error mentioning --snapshot-policy", rejected, err)
		}
	}
}
