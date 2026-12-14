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

package lifecycle

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestGroup(t *testing.T) {
	t.Run("launch, reverse stop waits before cancelling next, and Stop twice", func(t *testing.T) {
		var group Group
		names := []string{"first", "second", "third"}

		entered := make([]chan struct{}, len(names))
		cancelled := make([]chan struct{}, len(names))
		release := make([]chan struct{}, len(names))

		var mu sync.Mutex
		var events []string
		record := func(event string) {
			mu.Lock()
			events = append(events, event)
			mu.Unlock()
		}

		for i, name := range names {
			entered[i] = make(chan struct{})
			cancelled[i] = make(chan struct{})
			release[i] = make(chan struct{})
			group.Add(name, RunnableFunc(func(ctx context.Context) error {
				close(entered[i])
				<-ctx.Done()
				record("cancelled:" + name)
				close(cancelled[i])
				<-release[i]
				record("returned:" + name)
				return nil
			}))
		}

		if err := group.Start(t.Context()); err != nil {
			t.Fatalf("Start failed: %v", err)
		}
		if err := group.Start(t.Context()); err == nil {
			t.Fatal("expected duplicate Start to return an error")
		}

		for i, ready := range entered {
			select {
			case <-ready:
			case <-time.After(5 * time.Second):
				t.Fatalf("timed out waiting for %s to launch", names[i])
			}
		}

		stopDone := make(chan struct{})
		go func() {
			group.Stop()
			close(stopDone)
		}()

		// Components must be cancelled in reverse order, and each must return
		// before the next is cancelled.
		for i := len(names) - 1; i >= 0; i-- {
			select {
			case <-cancelled[i]:
			case <-time.After(5 * time.Second):
				t.Fatalf("timed out waiting for %s to be cancelled", names[i])
			}
			for j := i - 1; j >= 0; j-- {
				select {
				case <-cancelled[j]:
					t.Fatalf("%s was cancelled before %s returned", names[j], names[i])
				default:
				}
			}
			close(release[i])
		}

		select {
		case <-stopDone:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for Stop to return")
		}

		group.Stop()
		if err := group.Start(t.Context()); err == nil {
			t.Fatal("expected Start after Stop to return an error")
		}
		if err := group.Err(); err != nil {
			t.Fatalf("Err() = %v, want nil", err)
		}

		want := []string{
			"cancelled:third", "returned:third",
			"cancelled:second", "returned:second",
			"cancelled:first", "returned:first",
		}
		if !slices.Equal(events, want) {
			t.Fatalf("events = %v, want %v", events, want)
		}
	})

	t.Run("early error is reported without cancelling other components", func(t *testing.T) {
		var group Group
		injectedError := errors.New("boom")

		firstEntered := make(chan struct{})
		firstCancelled := make(chan struct{})
		thirdEntered := make(chan struct{})
		thirdCancelled := make(chan struct{})
		failSecond := make(chan struct{})

		group.Add("first", RunnableFunc(func(ctx context.Context) error {
			close(firstEntered)
			<-ctx.Done()
			close(firstCancelled)
			return nil
		}))
		group.Add("second", RunnableFunc(func(ctx context.Context) error {
			select {
			case <-failSecond:
				return injectedError
			case <-ctx.Done():
				return nil
			}
		}))
		group.Add("third", RunnableFunc(func(ctx context.Context) error {
			close(thirdEntered)
			<-ctx.Done()
			close(thirdCancelled)
			return nil
		}))

		if err := group.Start(t.Context()); err != nil {
			t.Fatalf("Start failed: %v", err)
		}
		for _, ready := range []chan struct{}{firstEntered, thirdEntered} {
			select {
			case <-ready:
			case <-time.After(5 * time.Second):
				t.Fatal("timed out waiting for component to launch")
			}
		}

		close(failSecond)

		select {
		case <-group.Done():
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for Done after early error")
		}

		err := group.Err()
		if !errors.Is(err, injectedError) || !strings.Contains(err.Error(), "second") {
			t.Fatalf("Err() = %v, want wrapped %v naming second", err, injectedError)
		}

		for name, cancelled := range map[string]chan struct{}{"first": firstCancelled, "third": thirdCancelled} {
			select {
			case <-cancelled:
				t.Fatalf("expected %s to keep running after second returned early", name)
			default:
			}
		}

		group.Stop()
	})

	t.Run("Stop without Start", func(t *testing.T) {
		var group Group
		ran := false
		group.Add("never", RunnableFunc(func(ctx context.Context) error {
			ran = true
			return nil
		}))
		group.Stop()
		group.Stop()
		if err := group.Start(t.Context()); err == nil {
			t.Fatal("expected Start after Stop to return an error")
		}
		if ran {
			t.Fatal("expected component not to run on stopped Group")
		}
	})
}

func TestGroupRun(t *testing.T) {
	t.Run("cancellation stops all components and returns nil", func(t *testing.T) {
		var group Group
		started := make(chan struct{}, 2)
		stopped := make([]bool, 2)
		for i, name := range []string{"first", "second"} {
			group.Add(name, RunnableFunc(func(ctx context.Context) error {
				started <- struct{}{}
				<-ctx.Done()
				stopped[i] = true
				return nil
			}))
		}
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() { done <- group.Run(ctx) }()
		<-started
		<-started
		cancel()
		if err := <-done; err != nil {
			t.Fatalf("Run() = %v, want nil", err)
		}
		if !stopped[0] || !stopped[1] {
			t.Fatalf("stopped = %v, want all true", stopped)
		}
	})

	t.Run("component error stops others and is returned with name", func(t *testing.T) {
		var group Group
		injected := errors.New("boom")
		var firstStopped, thirdStopped bool
		group.Add("first", RunnableFunc(func(ctx context.Context) error { <-ctx.Done(); firstStopped = true; return nil }))
		group.Add("second", RunnableFunc(func(context.Context) error { return injected }))
		group.Add("third", RunnableFunc(func(ctx context.Context) error { <-ctx.Done(); thirdStopped = true; return nil }))
		err := group.Run(t.Context())
		if !errors.Is(err, injected) || !strings.Contains(err.Error(), "second") {
			t.Fatalf("Run() = %v, want wrapped %v naming second", err, injected)
		}
		if !firstStopped || !thirdStopped {
			t.Fatalf("stopped = (%v, %v), want both true", firstStopped, thirdStopped)
		}
	})
}
