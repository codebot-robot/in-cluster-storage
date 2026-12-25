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

package fuse

import (
	"encoding/binary"
	"errors"
	"fmt"
	"unsafe"

	"github.com/hanwen/go-fuse/v2/fuse"
	"golang.org/x/sys/unix"
)

// MountExtraCapabilities lists the extra FUSE_INIT capabilities ObjectFS
// requests from the kernel on fresh mounts.
const MountExtraCapabilities uint64 = fuse.CAP_HAS_RESEND | fuse.CAP_WRITEBACK_CACHE

// ResendNegotiated reports whether the kernel and daemon both negotiated
// FUSE_HAS_RESEND during the FUSE_INIT exchange.
func ResendNegotiated(state *fuse.ReattachConn) bool {
	if state == nil {
		return false
	}
	return state.In.Flags64()&state.Out.Flags64()&fuse.CAP_HAS_RESEND != 0
}

// NotifyResend writes a FUSE_NOTIFY_RESEND notification to descriptor so the
// kernel replays requests that were in flight when a previous daemon exited.
// The caller retains ownership of descriptor; on /dev/fd/N mounts this must be
// a duplicate of the descriptor passed to go-fuse.
func NotifyResend(descriptor int) error {
	var header [unsafe.Sizeof(fuse.OutHeader{})]byte
	binary.NativeEndian.PutUint32(header[0:4], uint32(len(header)))
	binary.NativeEndian.PutUint32(header[4:8], uint32(int32(-fuse.NOTIFY_RESEND)))
	binary.NativeEndian.PutUint64(header[8:16], 0)

	for {
		written, err := unix.Write(descriptor, header[:])
		if errors.Is(err, unix.EINTR) {
			continue
		}
		if err != nil {
			return fmt.Errorf("write FUSE_NOTIFY_RESEND: %w", err)
		}
		if written != len(header) {
			return fmt.Errorf("short write for FUSE_NOTIFY_RESEND: wrote %d of %d bytes", written, len(header))
		}
		return nil
	}
}
