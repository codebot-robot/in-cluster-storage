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

package controller

import (
	"context"
	"sync"

	pb "github.com/gke-labs/in-cluster-storage/pkg/api/objectfs/v1alpha1"
	"google.golang.org/grpc/metadata"
)

// ClientIDMetadataKey is the gRPC metadata header carrying the per-mount
// client ID used to suppress self-echoed mutation watch events.
const ClientIDMetadataKey = "x-objectfs-client-id"

// ClientIDFromContext extracts the per-mount client ID from incoming gRPC
// metadata on ctx, returning "" if absent or empty.
func ClientIDFromContext(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return ""
	}
	values := md.Get(ClientIDMetadataKey)
	if len(values) == 0 {
		return ""
	}
	return values[0]
}

func isSelfEchoSuppressibleEvent(eventType pb.WatchEventType) bool {
	switch eventType {
	case pb.WatchEventType_EVENT_MODIFIED,
		pb.WatchEventType_EVENT_CREATED,
		pb.WatchEventType_EVENT_DELETED,
		pb.WatchEventType_EVENT_RENAMED:
		return true
	default:
		return false
	}
}

type EventBroadcaster struct {
	mu          sync.RWMutex
	subscribers map[string]map[chan *pb.WatchVolumeResponse]string
}

func NewEventBroadcaster() *EventBroadcaster {
	return &EventBroadcaster{
		subscribers: make(map[string]map[chan *pb.WatchVolumeResponse]string),
	}
}

func (eb *EventBroadcaster) Subscribe(volumeID string) chan *pb.WatchVolumeResponse {
	return eb.SubscribeWithClientID(volumeID, "")
}

func (eb *EventBroadcaster) SubscribeWithClientID(volumeID, clientID string) chan *pb.WatchVolumeResponse {
	eb.mu.Lock()
	defer eb.mu.Unlock()

	ch := make(chan *pb.WatchVolumeResponse, 128)
	if _, ok := eb.subscribers[volumeID]; !ok {
		eb.subscribers[volumeID] = make(map[chan *pb.WatchVolumeResponse]string)
	}
	eb.subscribers[volumeID][ch] = clientID
	return ch
}

func (eb *EventBroadcaster) Unsubscribe(volumeID string, ch chan *pb.WatchVolumeResponse) {
	eb.mu.Lock()
	defer eb.mu.Unlock()

	if subs, ok := eb.subscribers[volumeID]; ok {
		if _, exists := subs[ch]; exists {
			delete(subs, ch)
			if len(subs) == 0 {
				delete(eb.subscribers, volumeID)
			}
			close(ch)
		}
	}
}

func (eb *EventBroadcaster) HasSubscribers(volumeID string) bool {
	eb.mu.RLock()
	defer eb.mu.RUnlock()
	return len(eb.subscribers[volumeID]) > 0
}

func (eb *EventBroadcaster) Broadcast(volumeID string, event *pb.WatchVolumeResponse) {
	eb.BroadcastFrom(volumeID, "", event)
}

func (eb *EventBroadcaster) BroadcastFromContext(ctx context.Context, volumeID string, event *pb.WatchVolumeResponse) {
	eb.BroadcastFrom(volumeID, ClientIDFromContext(ctx), event)
}

func (eb *EventBroadcaster) BroadcastFrom(volumeID, originClientID string, event *pb.WatchVolumeResponse) {
	suppressOrigin := originClientID != "" && event != nil && isSelfEchoSuppressibleEvent(event.GetEventType())

	eb.mu.RLock()
	subs, ok := eb.subscribers[volumeID]
	if !ok {
		eb.mu.RUnlock()
		return
	}

	var toDrop []chan *pb.WatchVolumeResponse
	for ch, subscriberClientID := range subs {
		if suppressOrigin && subscriberClientID == originClientID {
			continue
		}
		select {
		case ch <- event:
		default:
			// If receiver channel buffer is full, close and unsubscribe subscriber asynchronously
			toDrop = append(toDrop, ch)
		}
	}
	eb.mu.RUnlock()

	if len(toDrop) > 0 {
		go func() {
			for _, ch := range toDrop {
				eb.Unsubscribe(volumeID, ch)
			}
		}()
	}
}
