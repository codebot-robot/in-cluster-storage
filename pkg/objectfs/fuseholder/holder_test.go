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

package fuseholder

import (
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

func createSocketpair(t *testing.T) (*net.UnixConn, *net.UnixConn) {
	t.Helper()
	descriptors, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM, 0)
	if err != nil {
		t.Fatalf("failed to create socketpair: %v", err)
	}
	serverFile := os.NewFile(uintptr(descriptors[0]), "serverSocket")
	clientFile := os.NewFile(uintptr(descriptors[1]), "clientSocket")
	serverConnection, err := net.FileConn(serverFile)
	if err != nil {
		t.Fatalf("failed to create server FileConn: %v", err)
	}
	clientConnection, err := net.FileConn(clientFile)
	if err != nil {
		t.Fatalf("failed to create client FileConn: %v", err)
	}
	if err := serverFile.Close(); err != nil {
		t.Fatalf("failed to close server file: %v", err)
	}
	if err := clientFile.Close(); err != nil {
		t.Fatalf("failed to close client file: %v", err)
	}
	return serverConnection.(*net.UnixConn), clientConnection.(*net.UnixConn)
}

func TestProtocolRoundTrip(t *testing.T) {
	serverUnixConnection, clientUnixConnection := createSocketpair(t)

	mockReaderPipe, mockWriterPipe, err := os.Pipe()
	if err != nil {
		t.Fatalf("failed to create mock pipe: %v", err)
	}

	holderServer := New()
	holderServer.mountFunc = func(request MountRequest) (int, error) {
		return int(mockReaderPipe.Fd()), nil
	}
	holderServer.unmountFunc = func(target string, detach bool) error {
		return nil
	}

	go holderServer.handleConnection(t.Context(), serverUnixConnection)
	client := NewClient(clientUnixConnection)

	mountRequest := MountRequest{
		Entry: Entry{
			Target:   "/var/mock/target",
			VolumeID: "volume-123",
			Mode:     "fsync",
			FsName:   "objectfs",
			Name:     "objectfs",
			MaxRead:  128 * 1024,
			Options:  []string{"default_permissions", "allow_other"},
		},
	}

	mountFd, err := client.Mount(mountRequest)
	if err != nil {
		t.Fatalf("client Mount failed: %v", err)
	}
	if mountFd < 0 {
		t.Fatalf("expected valid descriptor from mount, got %d", mountFd)
	}

	testMessage := []byte("pipe-roundtrip-check")
	if _, err := mockWriterPipe.Write(testMessage); err != nil {
		t.Fatalf("failed to write to pipe: %v", err)
	}
	receivedFile := os.NewFile(uintptr(mountFd), "receivedMountPipe")
	readBuffer := make([]byte, len(testMessage))
	if _, err := io.ReadFull(receivedFile, readBuffer); err != nil {
		t.Fatalf("failed to read from mounted descriptor: %v", err)
	}
	if string(readBuffer) != string(testMessage) {
		t.Fatalf("pipe content mismatch: got %s, want %s", string(readBuffer), string(testMessage))
	}
	if err := receivedFile.Close(); err != nil {
		t.Fatalf("failed to close received mount pipe: %v", err)
	}

	getFd, entry, err := client.Get("/var/mock/target")
	if err != nil {
		t.Fatalf("client Get failed: %v", err)
	}
	if getFd < 0 {
		t.Fatalf("expected valid descriptor from get, got %d", getFd)
	}
	if entry.VolumeID != "volume-123" || entry.Mode != "fsync" || entry.FsName != "objectfs" || entry.Name != "objectfs" {
		t.Fatalf("unexpected entry metadata: %+v", entry)
	}
	if err := unix.Close(getFd); err != nil {
		t.Fatalf("failed to close get descriptor: %v", err)
	}

	entries, err := client.List()
	if err != nil {
		t.Fatalf("client List failed: %v", err)
	}
	if len(entries) != 1 || entries[0].Target != "/var/mock/target" {
		t.Fatalf("unexpected list entries: %+v", entries)
	}

	if err := client.Unmount("/var/mock/target", false); err != nil {
		t.Fatalf("client Unmount failed: %v", err)
	}

	_, _, err = client.Get("/var/mock/target")
	if !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound after unmount, got: %v", err)
	}

	if err := client.Close(); err != nil {
		t.Fatalf("failed to close client: %v", err)
	}
	if err := mockWriterPipe.Close(); err != nil {
		t.Fatalf("failed to close mock writer pipe: %v", err)
	}
	if err := holderServer.Close(); err != nil {
		t.Fatalf("failed to close holder: %v", err)
	}
}

func TestHolderUnmountFailureRetainsEntry(t *testing.T) {
	serverUnixConnection, clientUnixConnection := createSocketpair(t)

	mockReaderPipe, mockWriterPipe, err := os.Pipe()
	if err != nil {
		t.Fatalf("failed to create mock pipe: %v", err)
	}

	unmountAttempts := 0
	holderServer := New()
	holderServer.mountFunc = func(request MountRequest) (int, error) {
		return int(mockReaderPipe.Fd()), nil
	}
	holderServer.unmountFunc = func(target string, detach bool) error {
		unmountAttempts++
		if unmountAttempts == 1 {
			return errors.New("device or resource busy")
		}
		return nil
	}

	go holderServer.handleConnection(t.Context(), serverUnixConnection)
	client := NewClient(clientUnixConnection)

	mountRequest := MountRequest{
		Entry: Entry{
			Target:   "/var/mock/busy-target",
			VolumeID: "volume-busy",
			Mode:     "fsync",
			FsName:   "objectfs",
			Name:     "objectfs",
			MaxRead:  128 * 1024,
			Options:  []string{"default_permissions"},
		},
	}

	mountFd, err := client.Mount(mountRequest)
	if err != nil {
		t.Fatalf("client Mount failed: %v", err)
	}
	if err := unix.Close(mountFd); err != nil {
		t.Fatalf("failed to close client mount descriptor: %v", err)
	}

	// First unmount fails with EBUSY.
	if err := client.Unmount("/var/mock/busy-target", false); err == nil {
		t.Fatalf("expected unmount to fail on first attempt")
	}

	// Entry and descriptor must still exist after failed unmount.
	getFd, entry, err := client.Get("/var/mock/busy-target")
	if err != nil {
		t.Fatalf("client Get failed after failed unmount: %v", err)
	}
	if entry.VolumeID != "volume-busy" {
		t.Fatalf("unexpected entry metadata after failed unmount: %+v", entry)
	}
	if err := unix.Close(getFd); err != nil {
		t.Fatalf("failed to close get descriptor: %v", err)
	}

	// Second unmount succeeds.
	if err := client.Unmount("/var/mock/busy-target", false); err != nil {
		t.Fatalf("client Unmount failed on second attempt: %v", err)
	}

	// Now Get returns ErrNotFound.
	_, _, err = client.Get("/var/mock/busy-target")
	if !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound after successful unmount, got: %v", err)
	}

	if err := client.Close(); err != nil {
		t.Fatalf("failed to close client: %v", err)
	}
	if err := mockWriterPipe.Close(); err != nil {
		t.Fatalf("failed to close mock writer pipe: %v", err)
	}
	if err := holderServer.Close(); err != nil {
		t.Fatalf("failed to close holder: %v", err)
	}
}

func TestHolderMountFUSE(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("skipping linux-only test")
	}
	if os.Geteuid() != 0 {
		t.Skip("skipping root-only test")
	}

	probeDescriptor, err := unix.Open("/dev/fuse", unix.O_RDWR|unix.O_CLOEXEC, 0)
	if err != nil {
		t.Fatalf("cannot open /dev/fuse: %v", err)
	}
	if err := unix.Close(probeDescriptor); err != nil {
		t.Fatalf("failed to close probe descriptor: %v", err)
	}

	socketPath := filepath.Join(t.TempDir(), "fuse-holder.sock")
	listener, err := net.Listen("unix", socketPath)
	if err != nil {
		t.Fatalf("failed to listen on socket %s: %v", socketPath, err)
	}
	defer func() {
		if err := listener.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
			t.Errorf("failed to close listener: %v", err)
		}
	}()

	holderServer := New()
	defer func() {
		if err := holderServer.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
			t.Errorf("failed to close holder: %v", err)
		}
	}()
	go func() {
		if err := holderServer.Serve(t.Context(), listener); err != nil && !errors.Is(err, net.ErrClosed) {
			t.Errorf("holder Serve failed: %v", err)
		}
	}()

	client, err := Dial(socketPath)
	if err != nil {
		t.Fatalf("failed to dial holder: %v", err)
	}
	defer func() {
		if err := client.Close(); err != nil {
			t.Errorf("failed to close client: %v", err)
		}
	}()

	targetDirectory := filepath.Join(t.TempDir(), "mount")
	fd, err := client.Mount(MountRequest{
		Entry: Entry{
			Target:   targetDirectory,
			VolumeID: "test-fuse-vol",
			Mode:     "fsync",
			FsName:   "objectfs",
			Name:     "objectfs",
			MaxRead:  DefaultMaxRead,
			Options:  []string{"default_permissions", "allow_other"},
		},
	})
	if err != nil {
		t.Fatalf("mount failed: %v", err)
	}
	if fd < 0 {
		t.Fatalf("expected positive descriptor, got %d", fd)
	}

	linkTarget, err := os.Readlink(fmt.Sprintf("/proc/self/fd/%d", fd))
	if err != nil {
		t.Fatalf("failed to readlink for descriptor %d: %v", fd, err)
	}
	if !strings.Contains(linkTarget, "fuse") {
		t.Fatalf("expected descriptor to point to /dev/fuse, got %s", linkTarget)
	}
	if err := unix.Close(fd); err != nil {
		t.Fatalf("failed to close client descriptor: %v", err)
	}

	if err := client.Unmount(targetDirectory, false); err != nil {
		t.Fatalf("failed to unmount %s: %v", targetDirectory, err)
	}

	_, _, err = client.Get(targetDirectory)
	if !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound after unmount, got: %v", err)
	}
}

func TestHolderReplacementSurvivesPredecessorStop(t *testing.T) {
	temporaryDirectory := t.TempDir()
	socketPath := filepath.Join(temporaryDirectory, "fuse-holder.sock")

	// 1. Start holder A
	listenerA, err := Listen(t.Context(), socketPath, -1)
	if err != nil {
		t.Fatalf("failed to listen for holder A: %v", err)
	}
	holderA := New()
	go func() {
		if serveErr := holderA.Serve(t.Context(), listenerA); serveErr != nil && !errors.Is(serveErr, net.ErrClosed) {
			t.Errorf("holder A Serve failed: %v", serveErr)
		}
	}()

	// Verify holder A is reachable
	clientA, err := Dial(socketPath)
	if err != nil {
		t.Fatalf("failed to dial holder A: %v", err)
	}
	entriesA, err := clientA.List()
	if err != nil {
		t.Fatalf("client A List failed: %v", err)
	}
	if len(entriesA) != 0 {
		t.Fatalf("expected empty list from holder A, got %+v", entriesA)
	}
	if err := clientA.Close(); err != nil {
		t.Fatalf("failed to close client A: %v", err)
	}

	// 2. Start holder B on the same final socket path
	listenerB, err := Listen(t.Context(), socketPath, -1)
	if err != nil {
		t.Fatalf("failed to listen for holder B: %v", err)
	}
	mockReaderB, mockWriterB, err := os.Pipe()
	if err != nil {
		t.Fatalf("failed to create mock pipe: %v", err)
	}
	defer func() {
		if closeErr := mockWriterB.Close(); closeErr != nil {
			t.Errorf("failed to close mock writer B: %v", closeErr)
		}
	}()
	holderB := New()
	holderB.mountFunc = func(request MountRequest) (int, error) {
		return int(mockReaderB.Fd()), nil
	}
	if _, err := holderB.Mount(MountRequest{
		Entry: Entry{
			Target:   "/mock/holder-b-target",
			VolumeID: "volume-b",
		},
	}); err != nil {
		t.Fatalf("failed to mount on holder B: %v", err)
	}
	go func() {
		if serveErr := holderB.Serve(t.Context(), listenerB); serveErr != nil && !errors.Is(serveErr, net.ErrClosed) {
			t.Errorf("holder B Serve failed: %v", serveErr)
		}
	}()

	// 3. Stop holder A (closing listenerA and holderA)
	if err := listenerA.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
		t.Fatalf("failed to close listener A: %v", err)
	}
	if err := holderA.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
		t.Fatalf("failed to close holder A: %v", err)
	}

	// 4. Assert a dial to socketPath still reaches B
	clientB, err := Dial(socketPath)
	if err != nil {
		t.Fatalf("failed to dial socket after holder A stopped: %v", err)
	}
	defer func() {
		if err := clientB.Close(); err != nil {
			t.Errorf("failed to close client B: %v", err)
		}
	}()

	entriesB, err := clientB.List()
	if err != nil {
		t.Fatalf("client B List failed: %v", err)
	}
	if len(entriesB) != 1 || entriesB[0].Target != "/mock/holder-b-target" {
		t.Fatalf("expected entries from holder B, got %+v", entriesB)
	}

	// Cleanup B
	if err := listenerB.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
		t.Errorf("failed to close listener B: %v", err)
	}
	if err := holderB.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
		t.Errorf("failed to close holder B: %v", err)
	}
}

func TestDialRetryDelayedListener(t *testing.T) {
	temporaryDirectory := t.TempDir()
	socketPath := filepath.Join(temporaryDirectory, "fuse-holder.sock")

	dialAttempted := make(chan struct{})
	var closeOnce sync.Once
	onRetry := func() {
		closeOnce.Do(func() {
			close(dialAttempted)
		})
	}

	listenerChannel := make(chan net.Listener, 1)
	holderChannel := make(chan *Holder, 1)

	mockReader, mockWriter, err := os.Pipe()
	if err != nil {
		t.Fatalf("failed to create mock pipe: %v", err)
	}
	defer func() {
		if closeErr := mockWriter.Close(); closeErr != nil {
			t.Errorf("failed to close mock writer pipe: %v", closeErr)
		}
	}()

	go func() {
		// Wait until the initial dial attempt has failed with ENOENT before starting the listener
		<-dialAttempted

		listener, err := Listen(t.Context(), socketPath, -1)
		if err != nil {
			t.Errorf("failed to listen on socket %s: %v", socketPath, err)
			return
		}
		holder := New()
		holder.mountFunc = func(request MountRequest) (int, error) {
			return int(mockReader.Fd()), nil
		}
		if _, err := holder.Mount(MountRequest{
			Entry: Entry{
				Target:   "/delayed/target",
				VolumeID: "delayed-volume",
			},
		}); err != nil {
			t.Errorf("failed to mount on delayed holder: %v", err)
			return
		}
		go func() {
			if serveErr := holder.Serve(t.Context(), listener); serveErr != nil && !errors.Is(serveErr, net.ErrClosed) {
				t.Errorf("delayed holder Serve failed: %v", serveErr)
			}
		}()

		listenerChannel <- listener
		holderChannel <- holder
	}()

	client, err := dialWithRetry(socketPath, 5*time.Second, 10*time.Millisecond, onRetry)
	if err != nil {
		t.Fatalf("dialWithRetry failed: %v", err)
	}
	defer func() {
		if err := client.Close(); err != nil {
			t.Errorf("failed to close client: %v", err)
		}
	}()

	listener := <-listenerChannel
	defer func() {
		if err := listener.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
			t.Errorf("failed to close listener: %v", err)
		}
	}()
	holder := <-holderChannel
	defer func() {
		if err := holder.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
			t.Errorf("failed to close holder: %v", err)
		}
	}()

	entries, err := client.List()
	if err != nil {
		t.Fatalf("client List failed: %v", err)
	}
	if len(entries) != 1 || entries[0].Target != "/delayed/target" {
		t.Fatalf("expected entries from delayed holder, got %+v", entries)
	}
}

func TestDialRetryConnectionRefused(t *testing.T) {
	temporaryDirectory := t.TempDir()
	socketPath := filepath.Join(temporaryDirectory, "fuse-holder.sock")

	// Create and immediately close a listener so the socket file exists on disk
	// but nothing is listening, causing dial to return ECONNREFUSED.
	initialListener, err := Listen(t.Context(), socketPath, -1)
	if err != nil {
		t.Fatalf("failed to create initial listener: %v", err)
	}
	if err := initialListener.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
		t.Fatalf("failed to close initial listener: %v", err)
	}

	dialAttempted := make(chan struct{})
	var closeOnce sync.Once
	onRetry := func() {
		closeOnce.Do(func() {
			close(dialAttempted)
		})
	}

	listenerChannel := make(chan net.Listener, 1)
	holderChannel := make(chan *Holder, 1)

	mockReader, mockWriter, err := os.Pipe()
	if err != nil {
		t.Fatalf("failed to create mock pipe: %v", err)
	}
	defer func() {
		if closeErr := mockWriter.Close(); closeErr != nil {
			t.Errorf("failed to close mock writer pipe: %v", closeErr)
		}
	}()

	go func() {
		// Wait until the initial dial attempt has failed with ECONNREFUSED before replacing the socket
		<-dialAttempted

		replacementListener, err := Listen(t.Context(), socketPath, -1)
		if err != nil {
			t.Errorf("failed to listen on replacement socket %s: %v", socketPath, err)
			return
		}
		holder := New()
		holder.mountFunc = func(request MountRequest) (int, error) {
			return int(mockReader.Fd()), nil
		}
		if _, err := holder.Mount(MountRequest{
			Entry: Entry{
				Target:   "/replacement/target",
				VolumeID: "replacement-volume",
			},
		}); err != nil {
			t.Errorf("failed to mount on replacement holder: %v", err)
			return
		}
		go func() {
			if serveErr := holder.Serve(t.Context(), replacementListener); serveErr != nil && !errors.Is(serveErr, net.ErrClosed) {
				t.Errorf("replacement holder Serve failed: %v", serveErr)
			}
		}()

		listenerChannel <- replacementListener
		holderChannel <- holder
	}()

	client, err := dialWithRetry(socketPath, 5*time.Second, 10*time.Millisecond, onRetry)
	if err != nil {
		t.Fatalf("dialWithRetry failed: %v", err)
	}
	defer func() {
		if err := client.Close(); err != nil {
			t.Errorf("failed to close client: %v", err)
		}
	}()

	replacementListener := <-listenerChannel
	defer func() {
		if err := replacementListener.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
			t.Errorf("failed to close replacement listener: %v", err)
		}
	}()
	holder := <-holderChannel
	defer func() {
		if err := holder.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
			t.Errorf("failed to close holder: %v", err)
		}
	}()

	entries, err := client.List()
	if err != nil {
		t.Fatalf("client List failed: %v", err)
	}
	if len(entries) != 1 || entries[0].Target != "/replacement/target" {
		t.Fatalf("expected entries from replacement holder, got %+v", entries)
	}
}

func TestDialRetryTimeout(t *testing.T) {
	temporaryDirectory := t.TempDir()
	socketPath := filepath.Join(temporaryDirectory, "nonexistent.sock")

	client, err := dialWithRetry(socketPath, 50*time.Millisecond, 10*time.Millisecond, nil)
	if err == nil {
		if closeErr := client.Close(); closeErr != nil {
			t.Errorf("failed to close client: %v", closeErr)
		}
		t.Fatalf("expected dial to fail for nonexistent socket")
	}
	if !errors.Is(err, syscall.ENOENT) && !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected error wrapping ENOENT, got: %v", err)
	}
}

func newTestHolder(t *testing.T) *Holder {
	t.Helper()
	mockReader, mockWriter, err := os.Pipe()
	if err != nil {
		t.Fatalf("failed to create mock pipe: %v", err)
	}
	holder := New()
	holder.mountFunc = func(MountRequest) (int, error) { return int(mockReader.Fd()), nil }
	t.Cleanup(func() {
		if closeErr := holder.Close(); closeErr != nil {
			t.Errorf("failed to close holder: %v", closeErr)
		}
		if closeErr := mockWriter.Close(); closeErr != nil {
			t.Errorf("failed to close mock writer pipe: %v", closeErr)
		}
	})
	return holder
}

func TestSetAttributes(t *testing.T) {
	serverConnection, clientConnection := createSocketpair(t)
	holder := newTestHolder(t)
	go holder.handleConnection(t.Context(), serverConnection)
	client := NewClient(clientConnection)
	t.Cleanup(func() {
		if closeErr := client.Close(); closeErr != nil {
			t.Errorf("failed to close client: %v", closeErr)
		}
	})

	if err := client.SetAttributes("/var/mock/missing", map[string]string{"key": "value"}); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound for unknown target, got: %v", err)
	}
	mountFd, err := client.Mount(MountRequest{
		Entry: Entry{Target: "/var/mock/attrs", VolumeID: "volume-attrs", Mode: "fsync"},
	})
	if err != nil {
		t.Fatalf("client Mount failed: %v", err)
	}
	if err := unix.Close(mountFd); err != nil {
		t.Fatalf("failed to close mount descriptor: %v", err)
	}
	for _, update := range []map[string]string{
		{"keep": "one", "override": "old"},
		{"override": "new", "added": "two"},
		nil,
	} {
		if err := client.SetAttributes("/var/mock/attrs", update); err != nil {
			t.Fatalf("SetAttributes(%v) failed: %v", update, err)
		}
	}

	want := map[string]string{"keep": "one", "override": "new", "added": "two"}
	getFd, entry, err := client.Get("/var/mock/attrs")
	if err != nil {
		t.Fatalf("client Get failed: %v", err)
	}
	if err := unix.Close(getFd); err != nil {
		t.Fatalf("failed to close get descriptor: %v", err)
	}
	if !maps.Equal(entry.Attributes, want) {
		t.Fatalf("Get attributes = %v, want %v", entry.Attributes, want)
	}
	entries, err := client.List()
	if err != nil || len(entries) != 1 || !maps.Equal(entries[0].Attributes, want) {
		t.Fatalf("List() = (%+v, %v), want attributes %v", entries, err, want)
	}
}

func TestEntryDefensiveCloning(t *testing.T) {
	holder := newTestHolder(t)
	options := []string{"allow_other"}
	attributes := map[string]string{"key": "initial"}
	if _, err := holder.Mount(MountRequest{
		Entry: Entry{Target: "/var/mock/clone", VolumeID: "volume-clone", Options: options, Attributes: attributes},
	}); err != nil {
		t.Fatalf("Mount failed: %v", err)
	}
	options[0], attributes["key"] = "mutated", "mutated"

	_, entry, err := holder.Get("/var/mock/clone")
	if err != nil {
		t.Fatalf("Get failed: %v", err)
	}
	entry.Options[0], entry.Attributes["key"] = "mutated-get", "mutated-get"

	entries := holder.List()
	entries[0].Options[0], entries[0].Attributes["key"] = "mutated-list", "mutated-list"

	update := map[string]string{"added": "v1"}
	if err := holder.SetAttributes("/var/mock/clone", update); err != nil {
		t.Fatalf("SetAttributes failed: %v", err)
	}
	update["added"] = "mutated-update"

	_, entry, err = holder.Get("/var/mock/clone")
	if err != nil || entry.Options[0] != "allow_other" || entry.Attributes["key"] != "initial" || entry.Attributes["added"] != "v1" {
		t.Fatalf("Get() = (%+v, %v), stored entry was mutated through aliased slice/map", entry, err)
	}

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := range 50 {
			if setErr := holder.SetAttributes("/var/mock/clone", map[string]string{"counter": fmt.Sprintf("%d", i)}); setErr != nil {
				t.Errorf("concurrent SetAttributes failed: %v", setErr)
			}
		}
	}()
	for range 50 {
		_, got, getErr := holder.Get("/var/mock/clone")
		if getErr != nil {
			t.Fatalf("concurrent Get failed: %v", getErr)
		}
		_ = got.Attributes["counter"]
		for _, listed := range holder.List() {
			_ = listed.Attributes["counter"]
		}
	}
	wg.Wait()
}

func TestListenSocketGroupID(t *testing.T) {
	socketPath := filepath.Join(t.TempDir(), "fuse-holder.sock")
	groupID := os.Getgid()

	listener, err := Listen(t.Context(), socketPath, groupID)
	if err != nil {
		t.Fatalf("Listen(%s, %d) failed: %v", socketPath, groupID, err)
	}
	defer func() {
		if closeErr := listener.Close(); closeErr != nil && !errors.Is(closeErr, net.ErrClosed) {
			t.Errorf("failed to close listener: %v", closeErr)
		}
	}()

	info, err := os.Stat(socketPath)
	if err != nil {
		t.Fatalf("stat %s: %v", socketPath, err)
	}
	if perm := info.Mode().Perm(); perm != 0660 {
		t.Fatalf("socket mode = %04o, want 0660", perm)
	}
	var stat unix.Stat_t
	if err := unix.Stat(socketPath, &stat); err != nil {
		t.Fatalf("unix.Stat %s: %v", socketPath, err)
	}
	if int(stat.Gid) != groupID {
		t.Fatalf("socket gid = %d, want %d", stat.Gid, groupID)
	}
}
