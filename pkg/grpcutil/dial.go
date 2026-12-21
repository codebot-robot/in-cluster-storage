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

package grpcutil

import (
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/keepalive"
)

// ConnectParams returns the standard connection parameters for controller and buffer clients.
// It bounds the reconnection backoff MaxDelay to 2 seconds (compared to gRPC's default 120 seconds)
// and sets MinConnectTimeout to 1 second so that clients recover promptly after a service outage
// and do not wait several seconds on a stalled dial attempt (for example, to a stale Service
// endpoint after a pod kill).
func ConnectParams() grpc.ConnectParams {
	return grpc.ConnectParams{
		Backoff: backoff.Config{
			BaseDelay:  200 * time.Millisecond,
			Multiplier: 1.6,
			Jitter:     0.2,
			MaxDelay:   2 * time.Second,
		},
		MinConnectTimeout: 1 * time.Second,
	}
}

// KeepaliveClientParameters returns HTTP/2 keepalive settings for gRPC clients
// so silently blackholed or partitioned connections are detected within seconds
// instead of hanging until the caller's RPC deadline.
func KeepaliveClientParameters() keepalive.ClientParameters {
	return keepalive.ClientParameters{
		Time:                15 * time.Second,
		Timeout:             5 * time.Second,
		PermitWithoutStream: true,
	}
}

// ServerKeepaliveOptions returns gRPC server options matching KeepaliveClientParameters.
// Setting EnforcementPolicy.MinTime below the client ping interval prevents servers from
// rejecting healthy client pings with ENHANCE_YOUR_CALM GOAWAY (gRPC's default MinTime is 5m).
func ServerKeepaliveOptions() []grpc.ServerOption {
	return []grpc.ServerOption{
		grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{
			MinTime:             5 * time.Second,
			PermitWithoutStream: true,
		}),
		grpc.KeepaliveParams(keepalive.ServerParameters{
			Time:    30 * time.Second,
			Timeout: 10 * time.Second,
		}),
	}
}

// DialOptions returns default gRPC dial options configuring reconnect backoff and keepalive parameters.
// Any extra options provided are appended.
func DialOptions(extra ...grpc.DialOption) []grpc.DialOption {
	options := []grpc.DialOption{
		grpc.WithConnectParams(ConnectParams()),
		grpc.WithKeepaliveParams(KeepaliveClientParameters()),
	}
	return append(options, extra...)
}
