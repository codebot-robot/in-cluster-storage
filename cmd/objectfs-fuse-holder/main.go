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
	"errors"
	"flag"
	"net"
	"os"
	"os/signal"
	"syscall"

	"github.com/gke-labs/in-cluster-storage/pkg/objectfs/fuseholder"
	"github.com/gke-labs/in-cluster-storage/pkg/options"
	"github.com/gke-labs/in-cluster-storage/pkg/scoped"
	"k8s.io/klog/v2"
)

// Options holds configuration for the FUSE holder daemon.
type Options struct {
	SocketPath string `desc:"Path to Unix domain socket"`
	SocketGID  int    `desc:"Optional group ID for the Unix socket; when >= 0 sets group ownership and mode 0660"`
}

// InitDefaults sets default values for Options.
func (o *Options) InitDefaults() {
	o.SocketPath = "/run/objectfs/fuse-holder.sock"
	o.SocketGID = -1
}

// Validate checks that the configured options are valid.
func (o *Options) Validate() error {
	if o.SocketPath == "" {
		return errors.New("--socket-path is required")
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

func main() {
	ctx := scoped.WithLog(context.Background(), klog.Background())

	parsed, err := parseOptions(flag.NewFlagSet(os.Args[0], flag.ExitOnError), os.Args[1:])
	if err == nil {
		err = parsed.Validate()
	}
	if err != nil {
		scoped.Log(ctx).Error(err, "invalid options")
		klog.Flush()
		os.Exit(1)
	}

	listener, err := fuseholder.Listen(ctx, parsed.SocketPath, parsed.SocketGID)
	if err != nil {
		scoped.Log(ctx).Error(err, "failed to listen on socket", "path", parsed.SocketPath)
		klog.Flush()
		os.Exit(1)
	}
	defer func() {
		if closeErr := listener.Close(); closeErr != nil && !errors.Is(closeErr, net.ErrClosed) {
			scoped.Log(ctx).Info("failed to close listener", "err", closeErr)
		}
	}()

	holder := fuseholder.New()
	defer func() {
		if closeErr := holder.Close(); closeErr != nil {
			scoped.Log(ctx).Info("failed to close holder", "err", closeErr)
		}
	}()

	stopSignal := make(chan os.Signal, 1)
	signal.Notify(stopSignal, os.Interrupt, syscall.SIGTERM)
	go func() {
		<-stopSignal
		if err := listener.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
			scoped.Log(ctx).Info("failed to close listener on signal", "err", err)
		}
		if err := holder.Close(); err != nil {
			scoped.Log(ctx).Info("failed to close holder on signal", "err", err)
		}
	}()

	scoped.Log(ctx).Info("FUSE holder listening", "path", parsed.SocketPath)
	if err := holder.Serve(ctx, listener); err != nil && !errors.Is(err, net.ErrClosed) {
		scoped.Log(ctx).Error(err, "holder serve error")
		klog.Flush()
		os.Exit(1)
	}
}
