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

// Package options binds option structs to CLI flags, STORAGE_* environment
// variables, lowerCamelCase maps (such as Kubernetes ConfigMaps), and
// InitDefaults(). Empty environment variables are treated as unset by default
// so empty ConfigMap entries loaded via envFrom preserve defaults.
package options

import (
	"flag"
	"os"

	infraoptions "github.com/gke-labs/gke-labs-infra/options"
)

// DefaultEnvPrefix is prepended to derived environment variable names by Resolve and Parse.
const DefaultEnvPrefix = "STORAGE_"

func lookupNonEmptyEnv(key string) (string, bool) {
	if value, ok := os.LookupEnv(key); ok && value != "" {
		return value, true
	}
	return "", false
}

// Defaulter and ResolveOption re-export the upstream option types.
type (
	Defaulter     = infraoptions.Defaulter
	ResolveOption = infraoptions.ResolveOption
)

// InitDefaults walks target recursively and invokes InitDefaults on every Defaulter.
func InitDefaults(target any) error { return infraoptions.InitDefaults(target) }

// BindFlags registers CLI flags on flagSet for the exported option fields of target.
func BindFlags(flagSet *flag.FlagSet, target any) error {
	return infraoptions.BindFlags(flagSet, target)
}

// LoadEnv applies non-empty environment variables with prefix to target.
func LoadEnv(target any, prefix string) error {
	return infraoptions.LoadEnvFrom(target, prefix, lookupNonEmptyEnv)
}

// LoadEnvFrom applies environment variables with prefix using lookupEnv without filtering empty strings.
func LoadEnvFrom(target any, prefix string, lookupEnv func(string) (string, bool)) error {
	return infraoptions.LoadEnvFrom(target, prefix, lookupEnv)
}

// LoadMap applies lowerCamelCase key-value entries from data to target.
func LoadMap(target any, data map[string]string) error { return infraoptions.LoadMap(target, data) }

// UnknownMapKeys returns a sorted slice of keys in data that do not match any option field on target.
func UnknownMapKeys(target any, data map[string]string) ([]string, error) {
	return infraoptions.UnknownMapKeys(target, data)
}

// WithFlagSet supplies a parsed flag.FlagSet whose explicitly set flags take highest precedence.
func WithFlagSet(flagSet *flag.FlagSet) ResolveOption { return infraoptions.WithFlagSet(flagSet) }

// WithEnvPrefix overrides the environment variable prefix used instead of DefaultEnvPrefix.
func WithEnvPrefix(prefix string) ResolveOption { return infraoptions.WithEnvPrefix(prefix) }

// WithLookupEnv replaces the environment variable lookup function used by Resolve and Parse.
func WithLookupEnv(lookupEnv func(string) (string, bool)) ResolveOption {
	return infraoptions.WithLookupEnv(lookupEnv)
}

// WithoutEnv disables environment variable loading during Resolve and Parse.
func WithoutEnv() ResolveOption { return infraoptions.WithoutEnv() }

// WithMap supplies a lowerCamelCase key-value map applied above InitDefaults and below env vars.
func WithMap(data map[string]string) ResolveOption { return infraoptions.WithMap(data) }

func withDefaultEnv(resolveOptions []ResolveOption) []ResolveOption {
	combined := make([]ResolveOption, 0, len(resolveOptions)+2)
	combined = append(combined, infraoptions.WithEnvPrefix(DefaultEnvPrefix), infraoptions.WithLookupEnv(lookupNonEmptyEnv))
	return append(combined, resolveOptions...)
}

// Resolve populates target with precedence: explicit CLI flags > STORAGE_* env vars > map > InitDefaults().
func Resolve(target any, resolveOptions ...ResolveOption) error {
	return infraoptions.Resolve(target, withDefaultEnv(resolveOptions)...)
}

// Parse initializes defaults, binds flags on flagSet, parses arguments, and resolves target.
func Parse(flagSet *flag.FlagSet, arguments []string, target any, resolveOptions ...ResolveOption) error {
	return infraoptions.Parse(flagSet, arguments, target, withDefaultEnv(resolveOptions)...)
}
