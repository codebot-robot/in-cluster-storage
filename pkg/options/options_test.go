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

package options

import (
	"flag"
	"testing"
	"time"
)

type sampleOptions struct {
	CompactInterval time.Duration `desc:"compaction interval"`
	WALDir          string        `desc:"WAL directory"`
	Backend         string        `desc:"storage backend"`
	EnableGC        bool          `desc:"enable garbage collection"`
}

func (o *sampleOptions) InitDefaults() {
	o.CompactInterval = 5 * time.Minute
	o.WALDir = "/var/lib/wal"
	o.Backend = "memory"
	o.EnableGC = true
}

func TestParseAndResolve(t *testing.T) {
	defaults := sampleOptions{CompactInterval: 5 * time.Minute, WALDir: "/var/lib/wal", Backend: "memory", EnableGC: true}
	tests := []struct {
		name           string
		env            map[string]string
		arguments      []string
		resolveOptions []ResolveOption
		want           sampleOptions
	}{
		{
			name:           "precedence and naming",
			env:            map[string]string{"STORAGE_COMPACT_INTERVAL": "2m", "STORAGE_WAL_DIR": "/env/wal", "STORAGE_BACKEND": ""},
			arguments:      []string{"--compact-interval=1m"},
			resolveOptions: []ResolveOption{WithMap(map[string]string{"compactInterval": "10m", "walDir": "/map/wal", "backend": "s3"})},
			want:           sampleOptions{CompactInterval: time.Minute, WALDir: "/env/wal", Backend: "s3", EnableGC: true},
		},
		{
			name: "empty env preserves defaults",
			env:  map[string]string{"STORAGE_WAL_DIR": "", "STORAGE_COMPACT_INTERVAL": ""},
			want: defaults,
		},
		{
			name:      "explicit zero and default flags override env",
			env:       map[string]string{"STORAGE_COMPACT_INTERVAL": "2m", "STORAGE_WAL_DIR": "/env/wal", "STORAGE_ENABLE_GC": "true"},
			arguments: []string{"--compact-interval=0s", "--wal-dir=/var/lib/wal", "--enable-gc=false"},
			want:      sampleOptions{CompactInterval: 0, WALDir: "/var/lib/wal", Backend: "memory", EnableGC: false},
		},
		{
			name:           "custom env prefix overrides STORAGE_",
			env:            map[string]string{"STORAGE_WAL_DIR": "/storage/wal", "CUSTOM_WAL_DIR": "/custom/wal"},
			resolveOptions: []ResolveOption{WithEnvPrefix("CUSTOM_")},
			want:           sampleOptions{CompactInterval: 5 * time.Minute, WALDir: "/custom/wal", Backend: "memory", EnableGC: true},
		},
		{
			name:           "without env ignores STORAGE_ vars",
			env:            map[string]string{"STORAGE_WAL_DIR": "/storage/wal"},
			resolveOptions: []ResolveOption{WithoutEnv()},
			want:           defaults,
		},
	}
	for _, testCase := range tests {
		t.Run(testCase.name, func(t *testing.T) {
			for key, value := range testCase.env {
				t.Setenv(key, value)
			}
			var got sampleOptions
			flagSet := flag.NewFlagSet("test", flag.ContinueOnError)
			if err := Parse(flagSet, testCase.arguments, &got, testCase.resolveOptions...); err != nil || got != testCase.want {
				t.Errorf("Parse = (%+v, %v), want (%+v, nil)", got, err, testCase.want)
			}
			if len(testCase.arguments) == 0 {
				var resolved sampleOptions
				if err := Resolve(&resolved, testCase.resolveOptions...); err != nil || resolved != testCase.want {
					t.Errorf("Resolve = (%+v, %v), want (%+v, nil)", resolved, err, testCase.want)
				}
			}
		})
	}
}
