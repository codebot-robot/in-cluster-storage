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

import "github.com/hanwen/go-fuse/v2/fuse"

// SetDebug is a deprecated go-fuse debug toggle; no-op, so applications are unaffected (debug logging uses MountOptions.Debug and SetLogger).
func (fs *ObjectFS) SetDebug(debug bool) {}

// Tmpfile creates an unnamed temporary file (open with O_TMPFILE); returning ENOSYS makes the kernel fail with EOPNOTSUPP without asking again.
func (fs *ObjectFS) Tmpfile(cancel <-chan struct{}, input *fuse.CreateIn, output *fuse.CreateOut) fuse.Status {
	return fuse.ENOSYS
}

// Lseek locates data or hole extents (SEEK_DATA/SEEK_HOLE); returning ENOSYS makes the kernel treat the whole file as data with a hole at EOF without asking again.
func (fs *ObjectFS) Lseek(cancel <-chan struct{}, input *fuse.LseekIn, output *fuse.LseekOut) fuse.Status {
	return fuse.ENOSYS
}

// GetLk tests POSIX byte-range locks (fcntl F_GETLK); with EnableLocks false the kernel checks locks node-locally (invisible across nodes), otherwise fails with ENOSYS.
func (fs *ObjectFS) GetLk(cancel <-chan struct{}, input *fuse.LkIn, output *fuse.LkOut) fuse.Status {
	return fuse.ENOSYS
}

// SetLk acquires or releases advisory locks non-blocking (fcntl F_SETLK/flock); with EnableLocks false the kernel enforces locks node-locally only, otherwise fails with ENOSYS.
func (fs *ObjectFS) SetLk(cancel <-chan struct{}, input *fuse.LkIn) fuse.Status {
	return fuse.ENOSYS
}

// SetLkw acquires or releases advisory locks blocking (fcntl F_SETLKW/flock); with EnableLocks false the kernel enforces locks node-locally only, otherwise fails with ENOSYS.
func (fs *ObjectFS) SetLkw(cancel <-chan struct{}, input *fuse.LkIn) fuse.Status {
	return fuse.ENOSYS
}

// Writev is go-fuse's vectored FUSE_WRITE hook; returning ENOSYS makes go-fuse fall back to Write transparently.
func (fs *ObjectFS) Writev(cancel <-chan struct{}, input *fuse.WriteIn, data [][]byte) (uint32, fuse.Status) {
	return 0, fuse.ENOSYS
}

// CopyFileRange copies a byte range server-side (copy_file_range); returning ENOSYS makes the kernel fall back to read+write without asking again.
func (fs *ObjectFS) CopyFileRange(cancel <-chan struct{}, input *fuse.CopyFileRangeIn) (uint32, fuse.Status) {
	return 0, fuse.ENOSYS
}

// Ioctl handles filesystem-specific ioctl requests; returning ENOSYS makes the kernel fail the ioctl with ENOTTY.
func (fs *ObjectFS) Ioctl(cancel <-chan struct{}, input *fuse.IoctlIn, inputBuffer []byte, output *fuse.IoctlOut, outputBuffer []byte) fuse.Status {
	return fuse.ENOSYS
}

// ReleaseDir closes an open directory handle (closedir); no-op because OpenDir allocates no per-handle state, so closedir succeeds normally.
func (fs *ObjectFS) ReleaseDir(input *fuse.ReleaseIn) {}

// Statx returns extended file attributes such as birth time (statx); returning ENOSYS makes the kernel fall back to GetAttr without asking again.
func (fs *ObjectFS) Statx(cancel <-chan struct{}, input *fuse.StatxIn, output *fuse.StatxOut) fuse.Status {
	return fuse.ENOSYS
}

// OnUnmount is go-fuse's post-unmount callback; no-op because teardown is driven by mount context cancellation, so applications see normal unmount completion.
func (fs *ObjectFS) OnUnmount() {}
