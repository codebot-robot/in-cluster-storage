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
	"context"
	"time"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
)

const (
	// minimumRetryDelay is both the lower clamp for retry waits and the initial
	// back-off when an Unavailable error carries no RetryInfo delay.
	minimumRetryDelay = 20 * time.Millisecond

	// maximumRetryDelay caps both server-hinted RetryInfo delays and
	// exponential back-off waits between retry attempts.
	maximumRetryDelay = 1 * time.Second
)

// ResendStatus returns a gRPC Unavailable status error carrying a
// google.rpc.RetryInfo detail with the given delay, telling the caller that
// the request was not applied and may be sent again after waiting.
func ResendStatus(message string, delay time.Duration) error {
	statusObject := status.New(codes.Unavailable, message)
	statusWithDetails, err := statusObject.WithDetails(&errdetails.RetryInfo{
		RetryDelay: durationpb.New(delay),
	})
	if err != nil {
		return status.Errorf(codes.Internal, "failed to attach RetryInfo detail to status: %v", err)
	}
	return statusWithDetails.Err()
}

// ResendDelay reports whether err carries a gRPC Unavailable status with a
// google.rpc.RetryInfo detail, including through wrapped errors, and returns
// the advertised delay. A plain Unavailable status returns false.
func ResendDelay(err error) (delay time.Duration, resend bool) {
	if err == nil {
		return 0, false
	}
	statusObject, ok := status.FromError(err)
	if !ok || statusObject == nil || statusObject.Code() != codes.Unavailable {
		return 0, false
	}
	for _, detail := range statusObject.Details() {
		retryInfo, ok := detail.(*errdetails.RetryInfo)
		if !ok {
			continue
		}
		if retryDelay := retryInfo.GetRetryDelay(); retryDelay != nil {
			return retryDelay.AsDuration(), true
		}
		return 0, true
	}
	return 0, false
}

// nextRetryDelay returns the clamped wait duration for err and the next
// exponential back-off duration.
func nextRetryDelay(err error, backoff time.Duration) (time.Duration, time.Duration) {
	if delay, ok := ResendDelay(err); ok {
		return min(max(delay, minimumRetryDelay), maximumRetryDelay), backoff
	}
	return min(max(backoff, minimumRetryDelay), maximumRetryDelay), min(backoff*2, maximumRetryDelay)
}

// Retry invokes call until it succeeds, returns an error whose gRPC code is
// not codes.Unavailable, or ctx ends. Only codes.Unavailable is retried, and
// call must be safe to repeat. Before retrying, Retry waits the server's
// RetryInfo delay when present, otherwise a back-off starting at
// minimumRetryDelay and doubling on each attempt, clamped to
// [minimumRetryDelay, maximumRetryDelay]. When ctx ends, Retry returns the
// last result from call without waiting past ctx.
func Retry[Response any](ctx context.Context, call func(context.Context) (Response, error)) (Response, error) {
	backoff := minimumRetryDelay
	for {
		response, err := call(ctx)
		if err == nil || status.Code(err) != codes.Unavailable || ctx.Err() != nil {
			return response, err
		}

		var delay time.Duration
		delay, backoff = nextRetryDelay(err, backoff)

		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return response, err
		case <-timer.C:
		}
	}
}
