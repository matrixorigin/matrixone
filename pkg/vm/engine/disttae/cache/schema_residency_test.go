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

package cache

import (
	"fmt"
	"runtime"
	"testing"

	"github.com/stretchr/testify/require"
)

func checkSchemaImage(t *testing.T, item *TableItem) {
	t.Helper()
	img, err := checkedSchemaImage(item, item.schema)
	require.NoError(t, err)
	header := *item
	header.schema = nil
	header.schema, err = img.decode(&header)
	require.NoError(t, err)
	// The reader owns the decoded object independently of the encoded bytes.
	clear(img.data)
	require.Equal(t, item.ReadPlanTableDef(), header.ReadPlanTableDef())
	require.Equal(t, item.ConstraintBytes(), header.ConstraintBytes())
	for _, primary := range []bool{false, true} {
		require.Equal(t, item.SchemaSource().Columns(primary), header.SchemaSource().Columns(primary))
	}
	expected, err := item.BuildEngineDefs()
	require.NoError(t, err)
	actual, err := header.BuildEngineDefs()
	require.NoError(t, err)
	require.Equal(t, expected, actual)
}

func TestSchemaImage(t *testing.T) {
	_, item, _ := columnUpdateFixture(t, 64)
	checkSchemaImage(t, item)
	item.schema.planner.Cols[0].Default.XXX_unrecognized = []byte{}
	_, err := checkedSchemaImage(item, item.schema)
	require.ErrorContains(t, err, "lossy")
	require.NotNil(t, item.schema)
}

func BenchmarkSchemaImage(b *testing.B) {
	for _, n := range []int{6, 32, 256} {
		b.Run(fmt.Sprintf("cols=%d", n), func(b *testing.B) {
			_, item, _ := columnUpdateFixture(b, n)
			img, err := checkedSchemaImage(item, item.schema)
			require.NoError(b, err)
			b.Run("encode", func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					if _, err := encodeSchemaImage(item.schema); err != nil {
						b.Fatal(err)
					}
				}
				b.ReportMetric(float64(len(img.data)), "wire-B")
			})
			b.Run("verifyBeforeEviction", func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					if _, err := checkedSchemaImage(item, item.schema); err != nil {
						b.Fatal(err)
					}
				}
			})
			b.Run("decode", func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					if _, err := img.decode(item); err != nil {
						b.Fatal(err)
					}
				}
			})
		})
	}
}

// Compare the same lookup mix and MVCC indexes.
func BenchmarkCatalogSchemaResidency(b *testing.B) {
	const tables, hot, budget = 20000, 2000, 24 << 20
	_, _, cols := columnUpdateFixture(b, 6)
	heap := func() int64 {
		runtime.GC()
		runtime.GC()
		var stats runtime.MemStats
		runtime.ReadMemStats(&stats)
		return int64(stats.HeapAlloc)
	}
	for _, mode := range []string{"decoded", "binary"} {
		b.Run(mode, func(b *testing.B) {
			base := heap()
			cfg := SchemaCacheConfig{}
			if mode == "binary" {
				cfg.MemoryBudget = budget
			}
			cc := NewCatalogWithSchemaCache(cfg)
			defer cc.CloseSchemaCache()
			keys := make([]TableItem, 0, hot)
			for i := range tables {
				key := schemaLookup(100)
				key.AccountId = uint32(1 + i/100)
				key.Name = fmt.Sprintf("t%d", i)
				key.Id = uint64(i + 100)
				if i%10 == 0 {
					keys = append(keys, key)
				}
				item := key
				item.CPKey = []byte(key.Name)
				InitTableItemWithColumns(&item, cols)
				if cc.residency != nil {
					cc.residency.publish(&item, cols)
				}
				cc.setTableItem(&item, true)
			}
			cc.CompleteReplay()
			wait := func() {
				if m := cc.residency; m != nil {
					m.mu.Lock()
					high := m.high
					m.high = m.low + 1
					m.scheduleLocked()
					m.high = high
					done := m.trimming
					m.mu.Unlock()
					if done != nil {
						<-done
					}
				}
			}
			wait()
			ctx := b.Context()
			open := func(q TableItem) {
				id := q.Id
				ok, err := cc.GetTableWithSchema(ctx, &q)
				if err != nil || !ok || !q.SchemaSource().Valid() || q.ReadPlanTableDef().TblId != id {
					b.Fatalf("resolve table %d: found=%t err=%v", id, ok, err)
				}
			}
			for _, q := range keys {
				open(q)
			}
			wait()
			for _, q := range keys {
				open(q)
			}
			live := heap() - base
			before := cc.SchemaCacheStats()
			b.ReportAllocs()
			i := 0
			for b.Loop() {
				open(keys[i%hot])
				i++
			}
			after := cc.SchemaCacheStats()
			b.ReportMetric(float64(live)/tables, "live-B/table")
			b.ReportMetric(float64(after.EncodedBytes)/tables, "binary-B/table")
			b.ReportMetric(float64(after.Decodes-before.Decodes), "reloads")
			require.Zero(b, after.DecodeErrors)
		})
	}
}
