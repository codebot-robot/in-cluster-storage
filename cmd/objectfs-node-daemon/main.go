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
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"maps"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	pb "github.com/gke-labs/in-cluster-storage/pkg/api/objectfs/v1alpha1"
	"github.com/gke-labs/in-cluster-storage/pkg/grpcutil"
	"github.com/gke-labs/in-cluster-storage/pkg/healthz"
	"github.com/gke-labs/in-cluster-storage/pkg/lifecycle"
	"github.com/gke-labs/in-cluster-storage/pkg/lifecycle/grpcrunnable"
	"github.com/gke-labs/in-cluster-storage/pkg/objectfs/consistency"
	objectfuse "github.com/gke-labs/in-cluster-storage/pkg/objectfs/fuse"
	"github.com/gke-labs/in-cluster-storage/pkg/objectfs/fuseholder"
	"github.com/gke-labs/in-cluster-storage/pkg/objectfs/volumemode"
	"github.com/gke-labs/in-cluster-storage/pkg/options"
	"github.com/gke-labs/in-cluster-storage/pkg/scoped"
	"github.com/gke-labs/in-cluster-storage/pkg/scoped/otlp"
	"github.com/go-logr/logr"
	gofuse "github.com/hanwen/go-fuse/v2/fuse"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	"go.opentelemetry.io/otel/trace"
	"golang.org/x/sys/unix"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"k8s.io/klog/v2"
)

// Options holds configuration for the ObjectFS CSI node daemon.
type Options struct {
	Endpoint               string        `desc:"CSI endpoint"`
	HealthAddress          string        `desc:"HTTP address for /healthz and /readyz probes (e.g. :8081; empty disables)"`
	NodeID                 string        `desc:"Node identifier"`
	ControllerAddress      string        `desc:"ObjectFS Controller address"`
	ClientCertDir          string        `desc:"Directory containing tls.key, tls.crt, and trust/*.crt for mTLS"`
	Insecure               bool          `desc:"Connect to ObjectFS controller using plaintext gRPC without TLS (dev only)"`
	CacheSizeMB            int64         `desc:"Local node in-memory cache size in MB (for dirty write buffers)"`
	DiskCacheSizeMB        int64         `desc:"Local node on-disk blob cache size in MB (default 10 GiB)"`
	CacheDir               string        `desc:"Path to node-local on-disk blob cache directory"`
	ControllerRPCTimeout   time.Duration `desc:"Timeout for RPCs to ObjectFS controller"`
	ControllerSyncTimeout  time.Duration `desc:"Timeout for sync RPCs (fsync, flush, write) to ObjectFS controller"`
	BackgroundSyncInterval time.Duration `desc:"Background sync interval for dirty volumes"`
	FuseHolderSocket       string        `desc:"Path to FUSE holder Unix domain socket"`
	FuseOnly               bool          `desc:"Disable exclusive-local OverlayFS mounts so the daemon can run unprivileged without /var/lib/kubelet mounted"`
	Debug                  bool          `desc:"Log every FUSE request (for test/CI gates)"`
}

// InitDefaults sets default values for Options.
func (o *Options) InitDefaults() {
	o.Endpoint = "unix:///tmp/csi.sock"
	o.ControllerAddress = "objectfs-controller:50051"
	o.ClientCertDir = "/etc/objectfs/certs/client"
	o.CacheSizeMB = 128
	o.DiskCacheSizeMB = 10240
	o.CacheDir = "/var/cache/objectfs"
	o.ControllerRPCTimeout = objectfuse.DefaultRPCTimeout
	o.ControllerSyncTimeout = 10 * time.Minute
	o.BackgroundSyncInterval = 30 * time.Second
}

// Validate checks that the configured options are valid.
func (o *Options) Validate() error {
	if o.NodeID == "" {
		return errors.New("--node-id must be provided")
	}
	if o.FuseHolderSocket == "" {
		return errors.New("--fuse-holder-socket must be provided")
	}
	return nil
}

func parseOptions(flagSet *flag.FlagSet, arguments []string) (Options, error) {
	klog.InitFlags(flagSet)
	var parsed Options
	if err := options.Parse(flagSet, arguments, &parsed); err != nil {
		return Options{}, err
	}
	return parsed, nil
}

const (
	spanStartup               = "objectfs.node_daemon.startup"
	spanReattach              = "objectfs.node_daemon.reattach"
	spanReadoptExclusiveLocal = "objectfs.node_daemon.readopt_exclusive_local"

	grpcGracefulStopTimeout = 2 * time.Second
	shutdownFlushTimeout    = 20 * time.Second
)

func main() {
	ctx := scoped.WithLog(context.Background(), klog.Background())
	scoped.Log(ctx).Info("process starting", "binary", "objectfs-node-daemon", "startTime", scoped.ProcessStartTime().UTC().Format(time.RFC3339Nano))

	parsed, err := parseOptions(flag.NewFlagSet(os.Args[0], flag.ExitOnError), os.Args[1:])
	if err == nil {
		err = parsed.Validate()
	}
	if err == nil {
		err = run(ctx, parsed)
	}
	if err != nil {
		scoped.Log(ctx).Error(err, "objectfs-node-daemon failed")
		klog.Flush()
		os.Exit(1)
	}
}

func startup(ctx context.Context, options Options) (listener net.Listener, server *grpc.Server, driver *objectFSDriver, err error) {
	startupCtx, span := scoped.StartStartupSpan(ctx, spanStartup)
	defer scoped.EndSpan(span, &err)

	proto, addr, err := parseEndpoint(options.Endpoint)
	if err != nil {
		return nil, nil, nil, err
	}

	server = grpc.NewServer(
		grpc.UnaryInterceptor(grpcutil.UnaryServerInterceptor()),
		grpc.StreamInterceptor(grpcutil.StreamServerInterceptor()),
	)

	driver, err = newDriver(startupCtx, options.NodeID, options.ControllerAddress, options.CacheDir, options.CacheSizeMB*1024*1024, options.DiskCacheSizeMB*1024*1024, options.ControllerRPCTimeout, options.ControllerSyncTimeout, options.BackgroundSyncInterval, options.ClientCertDir, options.Insecure, options.FuseHolderSocket)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("failed to initialize driver: %w", err)
	}
	scoped.Log(startupCtx).Info("startup step complete", "step", "driver.init", "elapsed", time.Since(scoped.ProcessStartTime()))

	driver.debug = options.Debug
	driver.fuseOnly = options.FuseOnly
	if err := driver.reattachHeldMounts(startupCtx); err != nil {
		return nil, nil, nil, fmt.Errorf("failed to re-attach held mounts: %w", err)
	}
	scoped.Log(startupCtx).Info("startup step complete", "step", "reattach", "elapsed", time.Since(scoped.ProcessStartTime()))

	if !driver.fuseOnly {
		if err := driver.readoptExclusiveLocalMounts(startupCtx); err != nil {
			return nil, nil, nil, fmt.Errorf("failed to re-adopt exclusive-local mounts: %w", err)
		}
		scoped.Log(startupCtx).Info("startup step complete", "step", "readopt_exclusive_local", "elapsed", time.Since(scoped.ProcessStartTime()))
	}

	if proto == "unix" {
		addr = filepath.FromSlash(addr)
		if err := os.Remove(addr); err != nil && !os.IsNotExist(err) {
			return nil, nil, nil, fmt.Errorf("failed to remove %s: %w", addr, err)
		}
	}

	listener, err = net.Listen(proto, addr)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("failed to listen: %w", err)
	}

	csi.RegisterIdentityServer(server, driver)
	csi.RegisterNodeServer(server, driver)

	return listener, server, driver, nil
}

func run(ctx context.Context, options Options) error {
	ctx, stopSignals := signal.NotifyContext(ctx, syscall.SIGTERM, syscall.SIGINT)
	defer stopSignals()

	healthServer, err := healthz.Start(ctx, options.HealthAddress)
	if err != nil {
		return fmt.Errorf("failed to start health server: %w", err)
	}
	defer func() {
		if closeErr := healthServer.Close(context.Background()); closeErr != nil {
			scoped.Log(ctx).Error(closeErr, "failed to close health server")
		}
	}()

	shutdownTelemetry, err := otlp.Setup(ctx, "objectfs-node-daemon")
	if err != nil {
		return fmt.Errorf("failed to initialize telemetry: %w", err)
	}
	defer func() {
		if shutdownErr := shutdownTelemetry(context.Background()); shutdownErr != nil {
			scoped.Log(ctx).Error(shutdownErr, "failed to shut down telemetry")
		}
	}()

	listener, server, driver, err := startup(ctx, options)
	if err != nil {
		return err
	}
	defer func() {
		if closeErr := driver.Close(); closeErr != nil {
			scoped.Log(ctx).Error(closeErr, "failed to close driver")
		}
	}()

	var servers lifecycle.Group
	servers.Add("csi", grpcrunnable.New(server, listener, grpcGracefulStopTimeout))
	if err := servers.Start(context.WithoutCancel(ctx)); err != nil {
		return fmt.Errorf("failed to start CSI server: %w", err)
	}

	healthServer.SetReady(true)
	scoped.Log(ctx).Info("ObjectFS CSI driver listening", "endpoint", options.Endpoint, "elapsed", time.Since(scoped.ProcessStartTime()))

	select {
	case <-ctx.Done():
		scoped.Log(ctx).Info("shutting down ObjectFS node daemon")
	case <-servers.Done():
	}

	healthServer.SetReady(false)
	servers.Stop()

	flushCtx, cancelFlush := context.WithTimeout(context.WithoutCancel(ctx), shutdownFlushTimeout)
	defer cancelFlush()
	driver.shutdown(flushCtx)

	if err := servers.Err(); err != nil {
		return fmt.Errorf("failed to serve: %w", err)
	}
	return nil
}

func parseEndpoint(endpoint string) (string, string, error) {
	parts := strings.SplitN(endpoint, "://", 2)
	if len(parts) != 2 {
		return "", "", fmt.Errorf("invalid endpoint: %s", endpoint)
	}
	scheme, addr := parts[0], parts[1]
	if scheme != "unix" && scheme != "tcp" {
		return "", "", fmt.Errorf("invalid endpoint: %s", endpoint)
	}
	return scheme, addr, nil
}

type activeMount struct {
	server      *gofuse.Server
	rawFS       *objectfuse.ObjectFS
	cancelFunc  context.CancelFunc
	syncWg      *sync.WaitGroup
	renewCancel context.CancelFunc
	renewWg     *sync.WaitGroup
	volumeID    string
	mode        string
	volumeDir   string
	mountID     string
	leaseID     string

	// consistencyMode records the published mode for tests verifying re-attach.
	consistencyMode pb.ConsistencyMode
}

type fuseHolderClient interface {
	Mount(request fuseholder.MountRequest) (int, error)
	Get(target string) (int, fuseholder.Entry, error)
	List() ([]fuseholder.Entry, error)
	SetAttributes(target string, attributes map[string]string) error
	Unmount(target string, detach bool) error
	Close() error
}

type objectFSDriver struct {
	csi.UnimplementedIdentityServer
	csi.UnimplementedNodeServer

	nodeID                 string
	controllerAddress      string
	cacheDir               string
	cacheBytes             int64
	diskCacheBytes         int64
	diskCache              *objectfuse.DiskBlobCache
	rpcTimeout             time.Duration
	syncTimeout            time.Duration
	backgroundSyncInterval time.Duration
	renewInterval          time.Duration
	clientCertDir          string
	insecure               bool
	fuseHolderSocket       string
	fuseOnly               bool
	debug                  bool

	clientConn *grpc.ClientConn
	client     pb.ObjectFSControllerClient
	dialHolder func(socketPath string) (fuseHolderClient, error)
	baseLogger logr.Logger

	mu     sync.Mutex
	mounts map[string]*activeMount
}

func (d *objectFSDriver) mountLogger(volumeID, targetPath string) logr.Logger {
	base := d.baseLogger
	if base.GetSink() == nil {
		base = scoped.Log(context.Background())
	}
	return base.WithValues("volume", volumeID, "target", targetPath)
}

func dialFuseHolder(socketPath string) (fuseHolderClient, error) {
	if socketPath == "" {
		return nil, errors.New("--fuse-holder-socket is required for FUSE mode")
	}
	client, err := fuseholder.Dial(socketPath)
	if err != nil {
		return nil, fmt.Errorf("failed to connect to fuse holder at %s: %w", socketPath, err)
	}
	return client, nil
}

func newDriver(ctx context.Context, nodeID, controllerAddress, cacheDir string, cacheBytes, diskCacheBytes int64, rpcTimeout, syncTimeout time.Duration, backgroundSyncInterval time.Duration, clientCertDir string, insecure bool, fuseHolderSocket string) (*objectFSDriver, error) {
	if rpcTimeout <= 0 {
		rpcTimeout = objectfuse.DefaultRPCTimeout
	}
	if syncTimeout <= 0 {
		syncTimeout = 10 * time.Minute
	}
	if cacheDir == "" {
		cacheDir = "/var/cache/objectfs"
	}
	if diskCacheBytes <= 0 {
		diskCacheBytes = 10 * 1024 * 1024 * 1024 // 10 GiB
	}
	diskCache, err := objectfuse.NewDiskBlobCache(ctx, cacheDir, diskCacheBytes)
	if err != nil {
		scoped.Log(ctx).Info("failed to initialize DiskBlobCache", "path", cacheDir, "err", err)
	}
	return &objectFSDriver{
		nodeID:                 nodeID,
		controllerAddress:      controllerAddress,
		cacheDir:               cacheDir,
		cacheBytes:             cacheBytes,
		diskCacheBytes:         diskCacheBytes,
		diskCache:              diskCache,
		rpcTimeout:             rpcTimeout,
		syncTimeout:            syncTimeout,
		backgroundSyncInterval: backgroundSyncInterval,
		clientCertDir:          clientCertDir,
		insecure:               insecure,
		fuseHolderSocket:       fuseHolderSocket,
		dialHolder:             dialFuseHolder,
		baseLogger:             scoped.Log(trace.ContextWithSpanContext(ctx, trace.SpanContext{})),
		mounts:                 make(map[string]*activeMount),
	}, nil
}

func (d *objectFSDriver) Close() error {
	d.mu.Lock()
	defer d.mu.Unlock()
	var closeErrors []error
	if d.diskCache != nil {
		if err := d.diskCache.Close(); err != nil {
			closeErrors = append(closeErrors, fmt.Errorf("close disk cache: %w", err))
		}
		d.diskCache = nil
	}
	// Keep clientConn open while held FUSE servers remain running until process
	// exit so in-flight FUSE requests never fail with EIO on a closing connection.
	hasActiveFUSE := false
	for _, mount := range d.mounts {
		if mount != nil && mount.server != nil {
			hasActiveFUSE = true
			break
		}
	}
	if d.clientConn != nil && !hasActiveFUSE {
		if err := d.clientConn.Close(); err != nil {
			closeErrors = append(closeErrors, fmt.Errorf("close controller connection: %w", err))
		}
		d.clientConn = nil
	}
	return errors.Join(closeErrors...)
}

// shutdown stops background goroutines for active mounts and flushes any
// promoted dirty FUSE replay buffers without unmounting held FUSE or
// exclusive-local mounts so a replacement daemon can re-attach or re-adopt
// them. Because FUSE_WRITE writes through to the controller before returning
// OK, in-flight writes either finish on the controller or are replayed by
// FUSE_NOTIFY_RESEND on re-attach without a flush-vs-write race window.
func (d *objectFSDriver) shutdown(ctx context.Context) {
	d.mu.Lock()
	mounts := maps.Clone(d.mounts)
	d.mu.Unlock()

	targets := slices.Sorted(maps.Keys(mounts))
	for _, targetPath := range targets {
		mount := mounts[targetPath]
		if mount == nil {
			continue
		}
		if mount.cancelFunc != nil {
			mount.cancelFunc()
		}
		if mount.renewCancel != nil {
			mount.renewCancel()
		}
	}
	for _, targetPath := range targets {
		mount := mounts[targetPath]
		if mount == nil || mount.rawFS == nil {
			continue
		}
		mountLog := scoped.Log(ctx).WithValues("volume", mount.volumeID, "target", targetPath)
		if err := mount.rawFS.FlushDirty(scoped.WithLog(ctx, mountLog)); err != nil {
			mountLog.Error(err, "failed to flush dirty FUSE cache on shutdown")
		}
	}
}

// unmountFUSEViaHolder unmounts the FUSE filesystem at targetPath via the FUSE holder service.
func (d *objectFSDriver) unmountFUSEViaHolder(ctx context.Context, targetPath string) error {
	holder, err := d.dialHolder(d.fuseHolderSocket)
	if err != nil {
		return fmt.Errorf("failed to get fuse holder client: %w", err)
	}
	defer func() {
		if closeErr := holder.Close(); closeErr != nil {
			scoped.Log(ctx).Info("failed to close fuse holder client", "err", closeErr)
		}
	}()

	if err := holder.Unmount(targetPath, false); err != nil && !errors.Is(err, fuseholder.ErrNotFound) {
		return fmt.Errorf("failed to unmount %s via holder: %w", targetPath, err)
	}
	return nil
}

const (
	volumeAttributeConsistency     = "consistency"
	holderAttributeFUSEInit        = "fuse_init"
	holderAttributeRequestIDPrefix = "request_id_prefix"
	defaultFUSEMaxWrite            = fuseholder.DefaultMaxRead
)

func parseRequestIDPrefixAttribute(attributes map[string]string) ([8]byte, error) {
	encoded := attributes[holderAttributeRequestIDPrefix]
	if encoded == "" {
		return [8]byte{}, nil
	}
	decoded, err := hex.DecodeString(encoded)
	if err != nil {
		return [8]byte{}, fmt.Errorf("decode %q attribute: %w", holderAttributeRequestIDPrefix, err)
	}
	if len(decoded) != 8 {
		return [8]byte{}, fmt.Errorf("invalid %q attribute length %d, want 8", holderAttributeRequestIDPrefix, len(decoded))
	}
	var prefix [8]byte
	copy(prefix[:], decoded)
	return prefix, nil
}

func reattachMaxWrite(entryMaxRead int, reattach *gofuse.ReattachConn) int {
	if reattach != nil && reattach.Out.MaxWrite > 0 {
		return int(reattach.Out.MaxWrite)
	}
	if entryMaxRead > 0 {
		return entryMaxRead
	}
	return defaultFUSEMaxWrite
}

func parseConsistencyMode(values map[string]string) (pb.ConsistencyMode, error) {
	consistencyMode, err := consistency.Parse(values[volumeAttributeConsistency])
	if err != nil {
		return pb.ConsistencyMode_CONSISTENCY_MODE_UNSPECIFIED, fmt.Errorf("invalid consistency: %w", err)
	}
	return consistencyMode, nil
}

func parseFUSEInitAttribute(attributes map[string]string) (*gofuse.ReattachConn, error) {
	encoded := attributes[holderAttributeFUSEInit]
	if encoded == "" {
		return nil, fmt.Errorf("missing %q attribute", holderAttributeFUSEInit)
	}
	var state gofuse.ReattachConn
	if err := json.Unmarshal([]byte(encoded), &state); err != nil {
		return nil, fmt.Errorf("decode %q attribute: %w", holderAttributeFUSEInit, err)
	}
	if state.In.Major == 0 || state.In.Minor == 0 || state.Out.Major == 0 || state.Out.Minor == 0 ||
		state.Out.Major != state.In.Major || state.Out.Minor > state.In.Minor {
		return nil, fmt.Errorf("invalid %q protocol version: in=%d.%d out=%d.%d", holderAttributeFUSEInit, state.In.Major, state.In.Minor, state.Out.Major, state.Out.Minor)
	}
	return &state, nil
}

func recordFUSEInit(holder fuseHolderClient, targetPath string, connection *gofuse.Conn) error {
	if connection == nil {
		return errors.New("FUSE connection not initialized")
	}
	payload, err := json.Marshal(gofuse.ReattachConn{
		In:  connection.In(),
		Out: connection.Out(),
	})
	if err != nil {
		return fmt.Errorf("marshal %q attribute: %w", holderAttributeFUSEInit, err)
	}
	if err := holder.SetAttributes(targetPath, map[string]string{
		holderAttributeFUSEInit: string(payload),
	}); err != nil {
		return fmt.Errorf("persist %q attribute: %w", holderAttributeFUSEInit, err)
	}
	return nil
}

// reattachHeldMounts queries the FUSE holder for active mounts and re-serves them.
func (d *objectFSDriver) reattachHeldMounts(ctx context.Context) (err error) {
	if d.fuseHolderSocket == "" {
		return nil
	}
	ctx, span := scoped.StartSpan(ctx, spanReattach)
	defer scoped.EndSpan(span, &err)

	holder, err := d.dialHolder(d.fuseHolderSocket)
	if err != nil {
		return fmt.Errorf("failed to connect to fuse holder: %w", err)
	}
	defer func() {
		if closeErr := holder.Close(); closeErr != nil {
			scoped.Log(ctx).Info("failed to close fuse holder client", "err", closeErr)
		}
	}()

	entries, err := holder.List()
	if err != nil {
		return fmt.Errorf("failed to list held mounts: %w", err)
	}

	for _, entry := range entries {
		if entry.Mode != volumemode.String(pb.VolumeMode_FUSE) {
			continue
		}
		mountLogger := scoped.Log(ctx).WithValues("volume", entry.VolumeID, "target", entry.Target)
		if entry.Attributes == nil {
			mountLogger.Info("skipping held mount: missing attributes")
			continue
		}
		consistencyMode, err := parseConsistencyMode(entry.Attributes)
		if err != nil {
			mountLogger.Error(err, "skipping held mount: invalid mount modes")
			continue
		}
		reattach, err := parseFUSEInitAttribute(entry.Attributes)
		if err != nil {
			mountLogger.Error(err, "skipping held mount: invalid FUSE_INIT state")
			continue
		}
		requestIDPrefix, prefixErr := parseRequestIDPrefixAttribute(entry.Attributes)
		if prefixErr != nil {
			mountLogger.Error(prefixErr, "ignoring invalid request_id_prefix attribute; falling back to ephemeral prefix")
		}

		descriptor, _, err := holder.Get(entry.Target)
		if err != nil {
			mountLogger.Error(err, "failed to get descriptor for held mount")
			continue
		}
		maxWrite := reattachMaxWrite(entry.MaxRead, reattach)
		mountCtx := scoped.WithLog(ctx, mountLogger)
		if err := d.serveFUSE(mountCtx, holder, entry.Target, entry.VolumeID, descriptor, maxWrite, consistencyMode, objectfuse.MountExtraCapabilities, reattach, requestIDPrefix); err != nil {
			mountLogger.Error(err, "failed to serve reattached mount")
			continue
		}
		mountLogger.Info("reattached held FUSE mount")
	}
	return nil
}

func (d *objectFSDriver) newObjectFS(ctx context.Context, volumeID string, consistencyMode pb.ConsistencyMode) (pb.ObjectFSControllerClient, *objectfuse.NodeCache, *objectfuse.ObjectFS, error) {
	client, err := d.getClient(ctx)
	if err != nil {
		return nil, nil, nil, err
	}

	nodeCache := objectfuse.NewNodeCache(d.cacheBytes)
	rawFS := objectfuse.NewObjectFSWithTimeouts(client, volumeID, nodeCache, d.rpcTimeout, d.syncTimeout)
	rawFS.SetBackgroundSyncInterval(d.backgroundSyncInterval)
	rawFS.SetConsistencyMode(consistencyMode)

	if d.diskCache != nil {
		rawFS.SetDiskBlobCache(d.diskCache)
	}
	return client, nodeCache, rawFS, nil
}

// serveFUSE creates and serves a go-fuse server for the volume mounted at targetPath.
func (d *objectFSDriver) serveFUSE(ctx context.Context, holder fuseHolderClient, targetPath, volumeID string, descriptor int, maxWrite int, consistencyMode pb.ConsistencyMode, extraCapabilities uint64, reattach *gofuse.ReattachConn, requestIDPrefix [8]byte) error {
	client, nodeCache, rawFS, err := d.newObjectFS(ctx, volumeID, consistencyMode)
	if err != nil {
		if closeErr := unix.Close(descriptor); closeErr != nil {
			scoped.Log(ctx).Info("failed to close descriptor", "descriptor", descriptor, "err", closeErr)
		}
		return err
	}
	if requestIDPrefix != ([8]byte{}) {
		rawFS.SetRequestIDPrefix(requestIDPrefix)
	}

	resendDescriptor := -1
	if objectfuse.ResendNegotiated(reattach) {
		resendDescriptor, err = unix.FcntlInt(uintptr(descriptor), unix.F_DUPFD_CLOEXEC, 0)
		if err != nil {
			if closeErr := unix.Close(descriptor); closeErr != nil {
				scoped.Log(ctx).Info("failed to close descriptor", "descriptor", descriptor, "err", closeErr)
			}
			return fmt.Errorf("failed to duplicate FUSE descriptor for %s: %w", targetPath, err)
		}
		defer func() {
			if closeErr := unix.Close(resendDescriptor); closeErr != nil {
				scoped.Log(ctx).Info("failed to close resend descriptor", "descriptor", resendDescriptor, "err", closeErr)
			}
		}()
	}

	mountOptions := &gofuse.MountOptions{
		AllowOther:        true,
		FsName:            "objectfs",
		Name:              "objectfs",
		Options:           []string{"default_permissions", "allow_other"},
		MaxWrite:          maxWrite,
		Debug:             d.debug,
		ReattachConn:      reattach,
		ExtraCapabilities: extraCapabilities,
	}

	mountLogger := d.mountLogger(volumeID, targetPath)
	rawFS.SetLogger(mountLogger)

	mountPoint := fmt.Sprintf("/dev/fd/%d", descriptor)
	server, err := gofuse.NewServer(rawFS, mountPoint, mountOptions)
	if err != nil {
		return fmt.Errorf("failed to create FUSE server for %s at %s: %w", targetPath, mountPoint, err)
	}
	if reattach != nil {
		if resendDescriptor >= 0 {
			if resendErr := objectfuse.NotifyResend(resendDescriptor); resendErr != nil {
				scoped.Log(ctx).Error(resendErr, "failed to send FUSE_NOTIFY_RESEND; in-flight requests from a previous crash may not be replayed")
			}
		} else {
			scoped.Log(ctx).Info("FUSE_HAS_RESEND not negotiated; in-flight requests from a previous crash will not be replayed")
		}
	}
	go server.Serve()
	if err := server.WaitMount(); err != nil {
		// WaitMount is unreachable for /dev/fd/N mountpoints because go-fuse closes
		// ready during mount before Serve runs, but the error check is kept for
		// symmetry with the fusermount path.
		return fmt.Errorf("failed waiting for FUSE mount at %s: %w", targetPath, err)
	}
	if reattach == nil {
		if err := recordFUSEInit(holder, targetPath, rawFS.Conn()); err != nil {
			return err
		}
	}

	watchCtx, cancel := context.WithCancel(scoped.WithLog(context.Background(), mountLogger))
	objectfuse.StartWatcher(watchCtx, client, volumeID, d.nodeID, consistencyMode, nodeCache, rawFS)
	scoped.Log(watchCtx).Info("started volume watcher")
	rawFS.StartBackgroundSync(watchCtx)

	d.mu.Lock()
	if old, ok := d.mounts[targetPath]; ok {
		if old.cancelFunc != nil {
			old.cancelFunc()
		}
		if old.server != nil {
			if unmountErr := old.server.Unmount(); unmountErr != nil {
				mountLogger.Error(unmountErr, "failed to unmount previous mount")
			}
		}
	}
	d.mounts[targetPath] = &activeMount{
		server:          server,
		rawFS:           rawFS,
		cancelFunc:      cancel,
		volumeID:        volumeID,
		mode:            volumemode.String(pb.VolumeMode_FUSE),
		volumeDir:       filepath.Join(d.cacheDir, volumeID),
		consistencyMode: consistencyMode,
	}
	d.mu.Unlock()

	return nil
}

func (d *objectFSDriver) getClient(ctx context.Context) (pb.ObjectFSControllerClient, error) {
	d.mu.Lock()
	defer d.mu.Unlock()

	if d.client != nil {
		return d.client, nil
	}

	var creds credentials.TransportCredentials
	if d.insecure {
		creds = insecure.NewCredentials()
	} else {
		if !grpcutil.DirExists(d.clientCertDir) {
			return nil, fmt.Errorf("client certificate directory %s does not exist; pass --insecure for plaintext local dev", d.clientCertDir)
		}
		tlsCreds, err := grpcutil.NewClientTLSFromDir(ctx, d.clientCertDir)
		if err != nil {
			return nil, fmt.Errorf("failed to load client TLS credentials from %s: %w", d.clientCertDir, err)
		}
		creds = tlsCreds
	}

	conn, err := grpc.NewClient(d.controllerAddress,
		grpcutil.DialOptions(
			grpc.WithTransportCredentials(creds),
			grpc.WithDefaultCallOptions(grpc.WaitForReady(true)),
			grpc.WithStatsHandler(otelgrpc.NewClientHandler(otelgrpc.WithMeterProvider(metricnoop.NewMeterProvider()))),
		)...,
	)
	if err != nil {
		return nil, fmt.Errorf("failed to connect to controller at %s: %w", d.controllerAddress, err)
	}

	d.clientConn = conn
	d.client = pb.NewObjectFSControllerClient(conn)
	return d.client, nil
}

func (d *objectFSDriver) GetPluginInfo(ctx context.Context, req *csi.GetPluginInfoRequest) (*csi.GetPluginInfoResponse, error) {
	return &csi.GetPluginInfoResponse{
		Name:          "objectfs.labs.gke.io",
		VendorVersion: "0.0.1",
	}, nil
}

func (d *objectFSDriver) GetPluginCapabilities(ctx context.Context, req *csi.GetPluginCapabilitiesRequest) (*csi.GetPluginCapabilitiesResponse, error) {
	return &csi.GetPluginCapabilitiesResponse{
		Capabilities: []*csi.PluginCapability{
			{
				Type: &csi.PluginCapability_Service_{
					Service: &csi.PluginCapability_Service{
						Type: csi.PluginCapability_Service_CONTROLLER_SERVICE,
					},
				},
			},
		},
	}, nil
}

func (d *objectFSDriver) Probe(ctx context.Context, req *csi.ProbeRequest) (*csi.ProbeResponse, error) {
	return &csi.ProbeResponse{}, nil
}

func (d *objectFSDriver) NodeGetInfo(ctx context.Context, req *csi.NodeGetInfoRequest) (*csi.NodeGetInfoResponse, error) {
	return &csi.NodeGetInfoResponse{
		NodeId: d.nodeID,
	}, nil
}

func (d *objectFSDriver) NodeGetCapabilities(ctx context.Context, req *csi.NodeGetCapabilitiesRequest) (*csi.NodeGetCapabilitiesResponse, error) {
	return &csi.NodeGetCapabilitiesResponse{
		Capabilities: []*csi.NodeServiceCapability{
			{
				Type: &csi.NodeServiceCapability_Rpc{
					Rpc: &csi.NodeServiceCapability_RPC{
						Type: csi.NodeServiceCapability_RPC_GET_VOLUME_STATS,
					},
				},
			},
			{
				Type: &csi.NodeServiceCapability_Rpc{
					Rpc: &csi.NodeServiceCapability_RPC{
						Type: csi.NodeServiceCapability_RPC_SINGLE_NODE_MULTI_WRITER,
					},
				},
			},
			{
				Type: &csi.NodeServiceCapability_Rpc{
					Rpc: &csi.NodeServiceCapability_RPC{
						Type: csi.NodeServiceCapability_RPC_VOLUME_MOUNT_GROUP,
					},
				},
			},
		},
	}, nil
}

func isReadOnlyPublish(req *csi.NodePublishVolumeRequest) bool {
	if req.GetReadonly() {
		return true
	}
	accessMode := req.GetVolumeCapability().GetAccessMode().GetMode()
	return accessMode == csi.VolumeCapability_AccessMode_SINGLE_NODE_READER_ONLY ||
		accessMode == csi.VolumeCapability_AccessMode_MULTI_NODE_READER_ONLY
}

func isSingleWriterPublish(req *csi.NodePublishVolumeRequest) bool {
	if isReadOnlyPublish(req) {
		return false
	}
	accessMode := req.GetVolumeCapability().GetAccessMode().GetMode()
	return accessMode == csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER ||
		accessMode == csi.VolumeCapability_AccessMode_SINGLE_NODE_SINGLE_WRITER
}

// applyFUSEMountGroup sets the root directory of volumeID on the controller to
// groupID with the group-write and setgid permission bits set, matching
// applyMountGroup for exclusive-local volumes. Each writable publish with an
// fsGroup sets the root's group so that with differing groups the last publish
// wins (and an earlier pod may lose group access to the root); only the root is
// changed, existing files are not re-owned, and read-only publishes are skipped.
func (d *objectFSDriver) applyFUSEMountGroup(ctx context.Context, volumeID string, groupID uint32) error {
	client, err := d.getClient(ctx)
	if err != nil {
		return fmt.Errorf("failed to get ObjectFS client: %w", err)
	}

	rpcCtx, cancel := context.WithTimeout(ctx, d.rpcTimeout)
	defer cancel()

	getAttrRequest := &pb.GetAttrRequest{
		VolumeId: volumeID,
		Inode:    1,
	}
	getAttrResponse, err := grpcutil.Retry(rpcCtx, func(ctx context.Context) (*pb.GetAttrResponse, error) {
		return client.GetAttr(ctx, getAttrRequest)
	})
	if err != nil {
		return fmt.Errorf("failed to get root attributes for volume %s: %w", volumeID, err)
	}
	if getAttrResponse.GetError() != 0 {
		return fmt.Errorf("GetAttr on root of volume %s returned error: %d", volumeID, getAttrResponse.GetError())
	}
	inode := getAttrResponse.GetAttr().GetInode()
	if inode == nil {
		return fmt.Errorf("GetAttr on root of volume %s returned empty inode", volumeID)
	}

	currentMode := inode.GetMode() & 07777
	desiredMode := currentMode | 0020 | 02000
	if inode.GetGid() == groupID && currentMode == desiredMode {
		return nil
	}

	setAttrRequest := &pb.SetAttrRequest{
		VolumeId: volumeID,
		Inode:    1,
		Gid:      proto.Uint32(groupID),
		Mode:     proto.Uint32(desiredMode),
	}
	setAttrResponse, err := grpcutil.Retry(rpcCtx, func(ctx context.Context) (*pb.SetAttrResponse, error) {
		return client.SetAttr(ctx, setAttrRequest)
	})
	if err != nil {
		return fmt.Errorf("failed to apply mount group %d to root of volume %s: %w", groupID, volumeID, err)
	}
	if setAttrResponse.GetError() != 0 {
		return fmt.Errorf("SetAttr on root of volume %s returned error: %d", volumeID, setAttrResponse.GetError())
	}
	return nil
}

func (d *objectFSDriver) NodePublishVolume(ctx context.Context, req *csi.NodePublishVolumeRequest) (*csi.NodePublishVolumeResponse, error) {
	targetPath := req.GetTargetPath()
	volumeID := req.GetVolumeContext()["volumeID"]
	if volumeID == "" {
		volumeID = req.GetVolumeId()
	}
	if volumeID == "" {
		return nil, fmt.Errorf("volumeID is required")
	}
	log := scoped.Log(ctx).WithValues("volume", volumeID)

	mode, err := volumemode.Parse(req.GetVolumeContext()["mode"])
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	if mode == pb.VolumeMode_EXCLUSIVE_LOCAL {
		if d.fuseOnly {
			return nil, status.Error(codes.FailedPrecondition, "exclusive-local mode is disabled because node daemon is running with --fuse-only")
		}
		cap := req.GetVolumeCapability()
		if cap == nil || cap.GetAccessMode() == nil || cap.GetAccessMode().GetMode() != csi.VolumeCapability_AccessMode_SINGLE_NODE_SINGLE_WRITER {
			return nil, status.Errorf(codes.InvalidArgument, "exclusive-local mode requires SINGLE_NODE_SINGLE_WRITER access mode (ReadWriteOncePod)")
		}
		return d.publishExclusiveLocal(ctx, req, volumeID)
	}

	consistencyMode, err := parseConsistencyMode(req.GetVolumeContext())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}

	groupID, groupPresent, err := parseMountGroup(req.GetVolumeCapability())
	if err != nil {
		return nil, err
	}

	log.Info("publishing ObjectFS volume", "target", targetPath, "consistency", consistencyMode, "mountGroup", req.GetVolumeCapability().GetMount().GetVolumeMountGroup())

	d.mu.Lock()
	if active, ok := d.mounts[targetPath]; ok {
		d.mu.Unlock()
		if active.volumeID != volumeID {
			return nil, status.Errorf(codes.AlreadyExists, "target path %s is already mounted for volume %s, not %s", targetPath, active.volumeID, volumeID)
		}
		log.Info("volume is already published", "target", targetPath)
		return &csi.NodePublishVolumeResponse{}, nil
	}
	d.mu.Unlock()

	maxWrite := defaultFUSEMaxWrite
	holder, err := d.dialHolder(d.fuseHolderSocket)
	if err != nil {
		return nil, err
	}
	defer func() {
		if closeErr := holder.Close(); closeErr != nil {
			log.Info("failed to close fuse holder client", "target", targetPath, "err", closeErr)
		}
	}()

	if groupPresent && !isReadOnlyPublish(req) {
		if err := d.applyFUSEMountGroup(scoped.WithLog(ctx, log), volumeID, groupID); err != nil {
			return nil, err
		}
	}

	descriptor, heldEntry, err := holder.Get(targetPath)
	freshMount := errors.Is(err, fuseholder.ErrNotFound)
	var reattach *gofuse.ReattachConn
	var requestIDPrefix [8]byte
	if freshMount {
		if _, err = rand.Read(requestIDPrefix[:]); err != nil {
			return nil, fmt.Errorf("generate %q attribute: %w", holderAttributeRequestIDPrefix, err)
		}
		descriptor, err = holder.Mount(fuseholder.MountRequest{
			Entry: fuseholder.Entry{
				Target:   targetPath,
				VolumeID: volumeID,
				Mode:     volumemode.String(pb.VolumeMode_FUSE),
				FsName:   "objectfs",
				Name:     "objectfs",
				MaxRead:  maxWrite,
				Options:  []string{"default_permissions", "allow_other"},
				Attributes: map[string]string{
					volumeAttributeConsistency:     consistency.String(consistencyMode),
					holderAttributeRequestIDPrefix: hex.EncodeToString(requestIDPrefix[:]),
				},
			},
		})
		if err != nil {
			return nil, fmt.Errorf("failed to mount FUSE filesystem at %s via holder: %w", targetPath, err)
		}
	} else if err != nil {
		return nil, fmt.Errorf("failed to check existing mount for %s via holder: %w", targetPath, err)
	} else if heldEntry.VolumeID != "" && heldEntry.VolumeID != volumeID {
		if closeErr := unix.Close(descriptor); closeErr != nil {
			log.Info("failed to close descriptor", "descriptor", descriptor, "target", targetPath, "err", closeErr)
		}
		return nil, status.Errorf(codes.AlreadyExists, "target %s is already held for volume %s, not %s", targetPath, heldEntry.VolumeID, volumeID)
	} else {
		reattach, err = parseFUSEInitAttribute(heldEntry.Attributes)
		if err != nil {
			if closeErr := unix.Close(descriptor); closeErr != nil {
				log.Info("failed to close descriptor", "descriptor", descriptor, "target", targetPath, "err", closeErr)
			}
			log.Error(err, "refusing to reattach held mount: invalid FUSE_INIT state", "target", targetPath)
			return nil, fmt.Errorf("cannot reattach held mount for %s: %w", targetPath, err)
		}
		var prefixErr error
		requestIDPrefix, prefixErr = parseRequestIDPrefixAttribute(heldEntry.Attributes)
		if prefixErr != nil {
			log.Error(prefixErr, "ignoring invalid request_id_prefix attribute; falling back to ephemeral prefix", "target", targetPath)
		}
		maxWrite = reattachMaxWrite(heldEntry.MaxRead, reattach)
	}

	extraCapabilities := objectfuse.MountExtraCapabilities
	if isSingleWriterPublish(req) {
		extraCapabilities |= gofuse.CAP_WRITEBACK_CACHE
	}

	if err := d.serveFUSE(scoped.WithLog(ctx, log), holder, targetPath, volumeID, descriptor, maxWrite, consistencyMode, extraCapabilities, reattach, requestIDPrefix); err != nil {
		if freshMount {
			if unmountErr := holder.Unmount(targetPath, false); unmountErr != nil {
				log.Info("failed to unmount via holder after serve error", "target", targetPath, "err", unmountErr)
			}
		} else {
			log.Error(err, "refusing to reattach held mount", "target", targetPath)
		}
		return nil, fmt.Errorf("failed to serve FUSE mount for %s: %w", targetPath, err)
	}

	log.Info("successfully mounted ObjectFS FUSE volume", "target", targetPath)
	return &csi.NodePublishVolumeResponse{}, nil
}

func (d *objectFSDriver) NodeUnpublishVolume(ctx context.Context, req *csi.NodeUnpublishVolumeRequest) (*csi.NodeUnpublishVolumeResponse, error) {
	targetPath := req.GetTargetPath()
	scoped.Log(ctx).Info("unpublishing ObjectFS volume", "target", targetPath)

	d.mu.Lock()
	mountInfo, ok := d.mounts[targetPath]
	d.mu.Unlock()

	volumeID := req.GetVolumeId()
	if ok && mountInfo != nil && mountInfo.volumeID != "" {
		volumeID = mountInfo.volumeID
	}
	log := scoped.Log(ctx).WithValues("volume", volumeID)

	volumeDir := filepath.Join(d.cacheDir, volumeID)
	if !d.fuseOnly && ((ok && mountInfo != nil && mountInfo.mode == volumemode.String(pb.VolumeMode_EXCLUSIVE_LOCAL)) || isExclusiveLocalDir(scoped.WithLog(ctx, log), volumeDir)) {
		d.mu.Lock()
		delete(d.mounts, targetPath)
		d.mu.Unlock()
		return d.unpublishExclusiveLocal(ctx, req, volumeID, volumeDir, mountInfo)
	}

	if ok && mountInfo != nil {
		if mountInfo.rawFS != nil {
			flushCtx, cancel := context.WithTimeout(ctx, d.syncTimeout)
			err := mountInfo.rawFS.FlushDirty(flushCtx)
			cancel()
			if err != nil {
				log.Info("failed to flush ObjectFS volume during unpublish", "err", err)
				return nil, fmt.Errorf("failed to flush ObjectFS volume %s: %w", mountInfo.volumeID, err)
			}
		}
		if mountInfo.cancelFunc != nil {
			mountInfo.cancelFunc()
		}
	}

	if err := d.unmountFUSEViaHolder(scoped.WithLog(ctx, log), targetPath); err != nil {
		return nil, err
	}

	d.mu.Lock()
	delete(d.mounts, targetPath)
	d.mu.Unlock()

	log.Info("successfully unpublished ObjectFS volume", "target", targetPath)
	return &csi.NodeUnpublishVolumeResponse{}, nil
}

func (d *objectFSDriver) NodeGetVolumeStats(ctx context.Context, req *csi.NodeGetVolumeStatsRequest) (*csi.NodeGetVolumeStatsResponse, error) {
	volumeID := req.GetVolumeId()
	volumePath := req.GetVolumePath()

	if volumeID == "" && volumePath != "" {
		d.mu.Lock()
		if m, ok := d.mounts[volumePath]; ok {
			volumeID = m.volumeID
		}
		d.mu.Unlock()
	}

	if volumeID == "" {
		return nil, status.Error(codes.InvalidArgument, "volume_id or volume_path is required")
	}

	client, err := d.getClient(ctx)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "failed to get ObjectFS client: %v", err)
	}

	statsCtx, cancel := context.WithTimeout(ctx, d.rpcTimeout)
	defer cancel()
	request := &pb.GetVolumeStatsRequest{VolumeId: volumeID}
	resp, err := grpcutil.Retry(statsCtx, func(ctx context.Context) (*pb.GetVolumeStatsResponse, error) {
		return client.GetVolumeStats(ctx, request)
	})
	if err != nil {
		return nil, status.Errorf(codes.Internal, "GetVolumeStats failed: %v", err)
	}
	if resp.GetError() != 0 {
		return nil, status.Errorf(codes.Internal, "GetVolumeStats returned error code: %d", resp.GetError())
	}

	return &csi.NodeGetVolumeStatsResponse{
		Usage: []*csi.VolumeUsage{
			{
				Total:     resp.GetTotalBytes(),
				Used:      resp.GetUsedBytes(),
				Available: resp.GetAvailableBytes(),
				Unit:      csi.VolumeUsage_BYTES,
			},
			{
				Total:     resp.GetTotalInodes(),
				Used:      resp.GetUsedInodes(),
				Available: resp.GetFreeInodes(),
				Unit:      csi.VolumeUsage_INODES,
			},
		},
	}, nil
}
