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
	"flag"
	"strings"
	"testing"
)

func TestOptionsParseAndValidate(t *testing.T) {
	defaults, err := parseOptions(flag.NewFlagSet("objectfs-fuse-holder", flag.ContinueOnError), nil)
	if err != nil {
		t.Fatalf("parseOptions(defaults): %v", err)
	}
	wantDefaults := Options{SocketPath: "/run/objectfs/fuse-holder.sock", SocketGID: -1}
	if defaults != wantDefaults {
		t.Fatalf("defaults = %+v, want %+v", defaults, wantDefaults)
	}
	if err := defaults.Validate(); err != nil {
		t.Fatalf("Validate(defaults) = %v", err)
	}

	t.Setenv("STORAGE_SOCKET_PATH", "/tmp/env.sock")
	t.Setenv("STORAGE_SOCKET_GID", "65532")
	parsed, err := parseOptions(flag.NewFlagSet("objectfs-fuse-holder", flag.ContinueOnError), []string{"--socket-path=/tmp/cli.sock", "--v=0"})
	if err != nil {
		t.Fatalf("parseOptions(env+cli): %v", err)
	}
	if parsed.SocketPath != "/tmp/cli.sock" || parsed.SocketGID != 65532 {
		t.Fatalf("parsed = %+v, want socketPath=/tmp/cli.sock socketGID=65532", parsed)
	}

	parsed.SocketPath = ""
	if err := parsed.Validate(); err == nil || !strings.Contains(err.Error(), "--socket-path") {
		t.Fatalf("Validate(empty socket path) = %v, want --socket-path error", err)
	}
}
