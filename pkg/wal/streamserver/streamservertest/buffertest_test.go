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

package streamservertest

import (
	"testing"
	"time"
)

func TestBufferTest_StartCloseNoRemainingGoroutines(t *testing.T) {
	ctx := t.Context()
	dataDir := t.TempDir()
	bt, cleanup := Start(ctx, t, WithDataDir(dataDir), WithFlushInterval(10*time.Millisecond))
	cleanup()

	// Reopening on the same data directory succeeds only after Server.Run has
	// stopped its background loops and released the directory lock.
	_, cleanup2 := Start(ctx, t, WithDataDir(dataDir), WithBackend(bt.Backend), WithFlushInterval(10*time.Millisecond))
	cleanup2()
}
