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

// Package lifecycle coordinates starting and stopping named background components.
package lifecycle

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
)

// Runnable is a component whose Run method blocks until ctx is cancelled
// (returning nil) or the component fails (returning the error).
type Runnable interface {
	Run(ctx context.Context) error
}

// RunnableFunc adapts a plain function to Runnable.
type RunnableFunc func(ctx context.Context) error

// Run calls f(ctx).
func (f RunnableFunc) Run(ctx context.Context) error {
	return f(ctx)
}

type component struct {
	name     string
	runnable Runnable
	cancel   context.CancelFunc
	done     chan struct{}
}

// Group owns a sequence of named Runnables that are launched together on Start
// (or Run) and cancelled one by one in reverse order of Add on Stop.
// A zero-value Group is ready to use.
type Group struct {
	mu         sync.Mutex
	components []*component  // Guarded by mu; immutable after started or stopped.
	started    bool          // Guarded by mu.
	stopped    bool          // Guarded by mu.
	done       chan struct{} // Guarded by mu; lazily initialized, closed when any component returns.
	doneClosed bool          // Guarded by mu.
	errs       []error       // Guarded by mu; non-nil errors returned by components.
}

var _ Runnable = (*Group)(nil)

// Add registers a named component with the group in order.
// Must be called before Start, Run, or Stop.
func (g *Group) Add(name string, runnable Runnable) {
	if runnable == nil {
		panic("lifecycle: Group.Add called with nil Runnable")
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.started || g.stopped {
		panic("lifecycle: Group.Add called after Start or Stop")
	}
	g.components = append(g.components, &component{
		name:     name,
		runnable: runnable,
	})
}

// Run implements Runnable. It starts all registered components with a
// non-cancellable copy of ctx, waits until ctx is cancelled or any component
// returns, then stops remaining components in reverse order of Add and returns
// Err().
func (g *Group) Run(ctx context.Context) error {
	if err := g.Start(context.WithoutCancel(ctx)); err != nil {
		return err
	}
	select {
	case <-ctx.Done():
	case <-g.Done():
	}
	g.Stop()
	return g.Err()
}

// Start launches all registered components in their own goroutines without blocking.
// Returns an error if called more than once or after Stop.
func (g *Group) Start(ctx context.Context) error {
	g.mu.Lock()
	if g.stopped {
		g.mu.Unlock()
		return errors.New("already stopped")
	}
	if g.started {
		g.mu.Unlock()
		return errors.New("already started")
	}
	g.started = true
	components := slices.Clone(g.components)
	contexts := make([]context.Context, len(components))
	for i, item := range components {
		componentCtx, cancel := context.WithCancel(ctx)
		item.cancel = cancel
		item.done = make(chan struct{})
		contexts[i] = componentCtx
	}
	g.mu.Unlock()

	for i, item := range components {
		componentCtx := contexts[i]
		go func() {
			defer close(item.done)
			defer item.cancel()
			err := item.runnable.Run(componentCtx)
			g.recordExit(item.name, err)
		}()
	}
	return nil
}

// Stop cancels all components in reverse order of Add, waiting for each to
// return before cancelling the next. Safe to call more than once and without Start.
func (g *Group) Stop() {
	g.mu.Lock()
	g.stopped = true
	if !g.started {
		g.mu.Unlock()
		return
	}
	components := slices.Clone(g.components)
	g.mu.Unlock()

	for i := len(components) - 1; i >= 0; i-- {
		components[i].cancel()
		<-components[i].done
	}
}

// Done returns a channel that is closed when any component returns.
// Other components keep running until Stop is called.
// Call Err to retrieve any non-nil errors returned by components.
func (g *Group) Done() <-chan struct{} {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.doneLocked()
}

// Err returns the non-nil errors returned by components, if any.
func (g *Group) Err() error {
	g.mu.Lock()
	defer g.mu.Unlock()
	return errors.Join(g.errs...)
}

func (g *Group) doneLocked() chan struct{} {
	if g.done == nil {
		g.done = make(chan struct{})
	}
	return g.done
}

func (g *Group) recordExit(name string, err error) {
	g.mu.Lock()
	if err != nil {
		g.errs = append(g.errs, fmt.Errorf("%s: %w", name, err))
	}
	if !g.doneClosed {
		g.doneClosed = true
		close(g.doneLocked())
	}
	g.mu.Unlock()
}
