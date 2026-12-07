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
	"context"
	"net"
	"strings"
	"time"

	"github.com/gke-labs/in-cluster-storage/pkg/scoped"
	"google.golang.org/grpc"
	"google.golang.org/grpc/connectivity"
)

func parseDialTarget(target string) (string, string) {
	if strings.HasPrefix(target, "unix://") {
		return "unix", strings.TrimPrefix(target, "unix://")
	}
	if strings.HasPrefix(target, "unix:") {
		return "unix", strings.TrimPrefix(target, "unix:")
	}
	if strings.HasPrefix(target, "\x00") {
		return "unix", target
	}
	return "tcp", target
}

func newControllerDialer(logCtx context.Context) func(context.Context, string) (net.Conn, error) {
	// Match gRPC's default net.Dialer: enable TCP keepalives with OS default
	// idle, interval, and count parameters rather than Go's 15s override.
	dialer := &net.Dialer{
		KeepAliveConfig: net.KeepAliveConfig{
			Enable:   true,
			Idle:     -1,
			Interval: -1,
			Count:    -1,
		},
	}

	return func(dialCtx context.Context, address string) (net.Conn, error) {
		network, dialAddress := parseDialTarget(address)
		started := time.Now()
		connection, err := dialer.DialContext(dialCtx, network, dialAddress)
		duration := time.Since(started)
		if err != nil {
			scoped.Log(logCtx).Error(err, "controller connection attempt",
				"address", address,
				"started", started.UTC().Format(time.RFC3339Nano),
				"duration", duration,
			)
			return nil, err
		}

		resolvedAddress := address
		if connection.RemoteAddr() != nil && connection.RemoteAddr().String() != "" {
			resolvedAddress = connection.RemoteAddr().String()
		}
		scoped.Log(logCtx).Info("controller connection attempt",
			"address", resolvedAddress,
			"started", started.UTC().Format(time.RFC3339Nano),
			"duration", duration,
			"result", "connected",
		)
		return connection, nil
	}
}

func watchControllerConnectivity(ctx context.Context, connection *grpc.ClientConn, target string, initialState connectivity.State, started chan<- struct{}) {
	state := initialState
	close(started)
	for {
		if state == connectivity.Shutdown {
			return
		}
		if !connection.WaitForStateChange(ctx, state) {
			return
		}
		nextState := connection.GetState()
		if nextState == state {
			continue
		}
		scoped.Log(ctx).Info("controller connectivity state changed",
			"target", target,
			"from", state.String(),
			"to", nextState.String(),
			"time", time.Now().UTC().Format(time.RFC3339Nano),
		)
		state = nextState
	}
}
