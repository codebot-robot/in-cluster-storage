// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package a

import "other"

type Event interface {
	isEvent()
}

type Created struct{}

func (Created) isEvent() {}

type Deleted struct{}

func (*Deleted) isEvent() {}

type Updated struct{}

func (Updated) isEvent() {}

type Open interface {
	Describe() string
}

type OpenOne struct{}

func (OpenOne) Describe() string { return "one" }

type OpenTwo struct{}

func (OpenTwo) Describe() string { return "two" }

func missingOne(event Event) {
	switch event.(type) { // want "non-exhaustive type switch on Event: missing Updated"
	case Created:
	case *Deleted:
	}
}

func missingPointerReceiver(event Event) {
	switch event.(type) { // want "non-exhaustive type switch on Event: missing Deleted"
	case Created:
	case Updated:
	}
}

func complete(event Event) {
	switch event.(type) {
	case Created:
	case *Deleted:
	case Updated:
	}
}

func completeWithNilAndGroupedCase(event Event) {
	switch typed := event.(type) {
	case nil:
	case Created, Updated:
		_ = typed
	case *Deleted:
	}
}

func defaultDoesNotExcuseMissing(event Event) {
	switch event.(type) { // want "non-exhaustive type switch on Event: missing Updated"
	case Created:
	case *Deleted:
	default:
	}
}

func openInterfaceIgnored(open Open) {
	switch open.(type) {
	case OpenOne:
	}
}

func nonInterfaceAndAnyIgnored(value int, generic any) {
	switch value {
	case 1:
	}
	switch generic.(type) {
	case int:
	}
}

func crossPackageInterfaceIgnored(remote other.Remote) {
	switch remote.(type) {
	case other.RemoteAlpha:
	}
}
