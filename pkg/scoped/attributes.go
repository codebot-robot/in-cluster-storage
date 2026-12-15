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

package scoped

import "go.opentelemetry.io/otel/attribute"

// Well-known span attribute keys shared across packages so trace queries can
// find every span touching the same volume. Record values of these classes
// through their helper functions below rather than declaring package-local keys.
const (
	// VolumeIDKey is the span attribute key for an ObjectFS volume ID.
	VolumeIDKey = attribute.Key("objectfs.volume")
)

// VolumeID returns the well-known span attribute for an ObjectFS volume ID.
func VolumeID(volumeID string) attribute.KeyValue {
	return VolumeIDKey.String(volumeID)
}
