// Copyright 2026 Matrix Origin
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

package cnservice

import (
	"github.com/BurntSushi/toml"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestValidateRejectsRemovedMemoryEngines(t *testing.T) {
	for _, engineType := range []EngineType{"memory", "non-distributed-memory"} {
		t.Run(string(engineType), func(t *testing.T) {
			cfg := Config{UUID: "cn1"}
			cfg.Engine.Type = engineType
			require.ErrorContains(t, cfg.Validate(), "unsupported CN engine")
		})
	}
}

func TestCatalogSchemaCacheConfig(t *testing.T) {
	const serviceID = "catalog-schema-cache-config"
	rt := moruntime.DefaultRuntime()
	moruntime.SetupServiceBasedRuntime(serviceID, rt)
	t.Cleanup(func() { moruntime.RemoveServiceBasedRuntime(serviceID, rt) })
	for _, tc := range []struct {
		name, config string
		want         uint64
		bad          bool
	}{
		{"omitted", "", 640 << 20, false},
		{"empty section", "[cn.Engine.catalog-schema-cache]", 640 << 20, false},
		{"disabled", "[cn.Engine.catalog-schema-cache]\nmemory-budget = 0", 0, false},
		{"zero bytes", `[cn.Engine.catalog-schema-cache]
memory-budget = "0MB"`, 0, false},
		{"override", `[cn.Engine.catalog-schema-cache]
memory-budget = "512MB"`, 512 << 20, false},
		{"too small", `[cn.Engine.catalog-schema-cache]
memory-budget = "512KB"`, 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var cfg struct{ CN Config }
			meta, err := toml.Decode(tc.config, &cfg)
			require.NoError(t, err)
			require.Empty(t, meta.Undecoded())
			cfg.CN.UUID = serviceID
			defaults := cfg.CN
			defaults.SetDefaultValue()
			err = cfg.CN.Validate()
			if tc.bad {
				require.ErrorContains(t, err, "memory-budget")
				return
			}
			require.NoError(t, err)
			require.EqualValues(t, tc.want, cfg.CN.schemaCacheConfig().MemoryBudget)
			require.Equal(t, defaults.schemaCacheConfig(), cfg.CN.schemaCacheConfig())
		})
	}
}
