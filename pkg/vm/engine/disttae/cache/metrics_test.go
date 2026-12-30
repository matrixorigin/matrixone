// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package cache

import (
	"sync/atomic"
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"

	v2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
)

func TestCatalogCacheLoadMetrics(t *testing.T) {
	loads := testutil.ToFloat64(accountLoadOK)
	tables := testutil.ToFloat64(tableLoadOK)
	misses := testutil.ToFloat64(tableLoadMissing)
	durationCount := func() uint64 {
		var sample dto.Metric
		require.NoError(t, accountLoadDuration.Write(&sample))
		return sample.GetHistogram().GetSampleCount()
	}
	before := durationCount()
	m, pin, name := newPartialAccount(t)
	defer pin.Release()
	for range 2 {
		p, err := m.lazy.AcquireAccount(t.Context(), 1)
		require.NoError(t, err)
		p.Release()
		_, err = m.lazy.EnsureTable(t.Context(), pin, name, physical(1))
		require.NoError(t, err)
	}
	name.Table = "missing"
	_, err := m.lazy.EnsureTable(t.Context(), pin, name, physical(1))
	require.NoError(t, err)
	require.Equal(t, loads+1, testutil.ToFloat64(accountLoadOK))
	require.Equal(t, before+1, durationCount())
	require.Equal(t, tables+1, testutil.ToFloat64(tableLoadOK))
	require.Equal(t, misses+1, testutil.ToFloat64(tableLoadMissing))
}

func TestCatalogCacheBytesFollowReconnect(t *testing.T) {
	read := func() map[string]float64 {
		families, err := v2.GetPrometheusGatherer().Gather()
		require.NoError(t, err)
		got := make(map[string]float64)
		for _, f := range families {
			if f.GetName() == "mo_catalog_cache_bytes" {
				for _, m := range f.Metric {
					require.Len(t, m.Label, 1)
					require.Equal(t, "kind", m.Label[0].GetName())
					got[m.Label[0].GetValue()] = m.GetGauge().GetValue()
				}
			}
		}
		return got
	}
	m, pin, _ := newPartialAccount(t)
	defer pin.Release()
	var slot atomic.Pointer[CatalogCache]
	slot.Store(m.lazy)
	stop := TrackCatalogCache(&slot)
	t.Cleanup(stop)
	require.Equal(t, float64(m.lazy.AccountCacheStats().Bytes), read()["account"])

	cc, _, _ := newSchemaTestCatalog(t)
	var second atomic.Pointer[CatalogCache]
	second.Store(cc)
	stopSecond := TrackCatalogCache(&second)
	t.Cleanup(stopSecond)
	require.Equal(t, map[string]float64{
		"account": float64(m.lazy.AccountCacheStats().Bytes),
		"decoded": float64(cc.SchemaCacheStats().ResidentBytes),
		"encoded": 0,
	}, read())
	stopSecond()
	slot.Store(cc)
	require.Equal(t, float64(cc.SchemaCacheStats().ResidentBytes), read()["decoded"])
	forceCold(t, cc)
	require.Equal(t, map[string]float64{
		"account": 0, "decoded": 0, "encoded": float64(cc.SchemaCacheStats().EncodedBytes),
	}, read())
	stop()
	require.Equal(t, map[string]float64{"account": 0, "decoded": 0, "encoded": 0}, read())
}
