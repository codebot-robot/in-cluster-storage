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

package controllertest

import (
	"context"
	"os"

	"github.com/gke-labs/in-cluster-storage/pkg/objectfs/controller"
	"github.com/gke-labs/in-cluster-storage/pkg/scoped"
	walclient "github.com/gke-labs/in-cluster-storage/pkg/wal/client"
	"github.com/gke-labs/in-cluster-storage/pkg/wal/streamserver/streamservertest"
	"github.com/go-logr/logr"
)

// processLogger returns the process logger for test server cleanup callbacks
// invoked from Server.Close, which takes no context.
func processLogger() logr.Logger {
	return scoped.Log(context.Background())
}

// NewTestServer constructs a controller.Server backed by an in-process WAL buffer over bufconn,
// skipping per-record WAL fsync.
func NewTestServer(backend controller.ObjectStorageBackend, opts ...controller.ServerOption) *controller.Server {
	ctx := context.Background()
	if target := controller.InspectServerTarget(opts...); target != "" {
		metadataDir, err := os.MkdirTemp("", "controllertest-meta-*")
		if err != nil {
			panic(err)
		}
		opts = append([]controller.ServerOption{
			controller.WithServerWithoutFsync(),
			controller.WithServerMetadataDir(metadataDir),
			controller.WithServerTestCleanup(func() {
				if err := os.RemoveAll(metadataDir); err != nil {
					processLogger().V(4).Info("controllertest: failed to remove metadata directory", "path", metadataDir, "err", err)
				}
			}),
		}, opts...)
		server, err := controller.NewServer(ctx, backend, opts...)
		if err != nil {
			panic(err)
		}
		if err := server.Start(ctx); err != nil {
			panic(err)
		}
		return server
	}

	bt, cleanup := streamservertest.Start(ctx, nil, streamservertest.WithBackend(backend))
	walDir, err := os.MkdirTemp("", "controllertest-wal-*")
	if err != nil {
		panic(err)
	}
	metadataDir, err := os.MkdirTemp("", "controllertest-meta-*")
	if err != nil {
		panic(err)
	}
	combinedCleanup := func() {
		cleanup()
		if err := os.RemoveAll(walDir); err != nil {
			processLogger().V(4).Info("controllertest: failed to remove WAL directory", "path", walDir, "err", err)
		}
		if err := os.RemoveAll(metadataDir); err != nil {
			processLogger().V(4).Info("controllertest: failed to remove metadata directory", "path", metadataDir, "err", err)
		}
	}

	testOpts := []controller.ServerOption{
		controller.WithServerWAL(walDir, bt.Target, walclient.Witness),
		controller.WithServerWALClient(bt.Client),
		controller.WithServerWALDialOptions(bt.DialOpts...),
		controller.WithServerWithoutFsync(),
		controller.WithServerMetadataDir(metadataDir),
		controller.WithServerTestCleanup(combinedCleanup),
	}
	testOpts = append(testOpts, opts...)
	server, err := controller.NewServer(ctx, backend, testOpts...)
	if err != nil {
		panic(err)
	}
	if err := server.Start(ctx); err != nil {
		panic(err)
	}
	return server
}
