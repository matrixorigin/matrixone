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

package readutil_test

import (
	"context"
	"fmt"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/util/toml"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/readutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/blockio"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/containers"
	"github.com/stretchr/testify/require"
)

const searchChainRows = 8192

// BenchmarkStorageSearchChain measures a persisted-block read with a PK
// filter end to end: the storage search, the tombstone pass, and the gather
// of the selected rows of the output columns. The block has a sorted int64
// PK (pk = 2*row) and int64 and varchar payloads. tombEvery > 0 deletes the
// rows that are multiples of it; the deletion runs through ApplyTombstones,
// the same entry point the disttae data source uses.
func BenchmarkStorageSearchChain(b *testing.B) {
	fixture := newSearchChainFixture(b)
	vecMP := mpool.MustNewZero()
	b.Cleanup(func() { mpool.DeleteMPool(vecMP) })
	enc := func(v int64) []byte { return types.EncodeInt64(&v) }
	inVec := func(n, stride int) *vector.Vector {
		vec := vector.NewVec(types.T_int64.ToType(), vecMP)
		for i := 0; i < n; i++ {
			require.NoError(b, vector.AppendFixed(vec, int64(2*(i*stride)), false, vecMP))
		}
		b.Cleanup(func() { vec.Free(vecMP) })
		return vec
	}
	rangeOf := func(lo, hi int) readutil.BasePKFilter {
		return readutil.BasePKFilter{Valid: true, Oid: types.T_int64, Op: function.BETWEEN,
			LB: enc(int64(2 * lo)), UB: enc(int64(2 * hi))}
	}
	cases := []struct {
		name string
		base readutil.BasePKFilter
		want int // rows before tombstones
	}{
		{"eq", readutil.BasePKFilter{Valid: true, Oid: types.T_int64, Op: function.EQUAL, LB: enc(2 * 4001)}, 1},
		{"in16", readutil.BasePKFilter{Valid: true, Oid: types.T_int64, Op: function.IN, Vec: inVec(16, 509)}, 16},
		{"in256", readutil.BasePKFilter{Valid: true, Oid: types.T_int64, Op: function.IN, Vec: inVec(256, 31)}, 256},
		{"range1pct", rangeOf(1000, 1081), 82},
		{"range50pct", rangeOf(1000, 5095), 4096},
		{"gt50pct", readutil.BasePKFilter{Valid: true, Oid: types.T_int64, Op: function.GREAT_EQUAL, LB: enc(2 * 4096)}, 4096},
		{"or2ranges", readutil.BasePKFilter{Valid: true, Oid: types.T_int64,
			Disjuncts: []readutil.BasePKFilter{rangeOf(100, 899), rangeOf(5000, 5799)}}, 1600},
	}
	for _, c := range cases {
		for _, tombEvery := range []int{0, 7} {
			for _, sorted := range []bool{true, false} {
				name := fmt.Sprintf("%s/tomb_%d/sorted_%v", c.name, tombEvery, sorted)
				b.Run(name, func(b *testing.B) {
					filter, err := readutil.ConstructBlockPKFilter(false, c.base, nil)
					require.NoError(b, err)
					require.True(b, filter.Valid)
					if filter.Cleanup != nil {
						b.Cleanup(filter.Cleanup)
					}
					// HasFakePK selects the unsorted (linear) search on the same block.
					filter.HasFakePK = !sorted
					mp := mpool.MustNewZero()
					b.Cleanup(func() { mpool.DeleteMPool(mp) })
					output := batch.NewWithSize(len(fixture.columns))
					for i, typ := range fixture.types {
						output.Vecs[i] = vector.NewVec(typ, mp)
					}
					b.Cleanup(func() { output.Clean(mp) })
					cacheVectors := containers.NewVectors(len(fixture.columns) + 1)
					b.Cleanup(func() { cacheVectors.Free(mp) })
					ds := newSearchChainSource(tombEvery)
					read := func() error {
						output.CleanOnlyData()
						return blockio.BlockDataRead(
							fixture.ctx, &fixture.info, ds, fixture.columns, fixture.types, -1,
							timestamp.Timestamp{}, []uint16{0}, fixture.types[:1], filter, nil,
							fileservice.Policy(0), "search-chain-benchmark", output, cacheVectors, mp, fixture.fs,
						)
					}
					want := c.want
					if tombEvery > 0 {
						want = expectedAfterTombstones(b, fixture, filter, tombEvery)
					}
					require.NoError(b, read())
					require.Equal(b, want, output.RowCount(), name)
					b.ReportAllocs()
					b.ResetTimer()
					for i := 0; i < b.N; i++ {
						if err := read(); err != nil {
							b.Fatal(err)
						}
					}
				})
			}
		}
	}
}

// expectedAfterTombstones reads with no tombstones and drops the deleted rows
// by their PK, independently of the tombstone path under test.
func expectedAfterTombstones(b *testing.B, f *searchChainFixture, filter objectio.BlockReadFilter, tombEvery int) int {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	output := batch.NewWithSize(len(f.columns))
	for i, typ := range f.types {
		output.Vecs[i] = vector.NewVec(typ, mp)
	}
	defer output.Clean(mp)
	cacheVectors := containers.NewVectors(len(f.columns) + 1)
	defer cacheVectors.Free(mp)
	require.NoError(b, blockio.BlockDataRead(
		f.ctx, &f.info, newSearchChainSource(0), f.columns, f.types, -1,
		timestamp.Timestamp{}, []uint16{0}, f.types[:1], filter, nil,
		fileservice.Policy(0), "search-chain-benchmark", output, cacheVectors, mp, f.fs,
	))
	n := 0
	for _, pk := range vector.MustFixedColNoTypeCheck[int64](output.Vecs[0]) {
		if (pk/2)%int64(tombEvery) != 0 {
			n++
		}
	}
	return n
}

type searchChainFixture struct {
	ctx     context.Context
	fs      fileservice.FileService
	info    objectio.BlockInfo
	columns []uint16
	types   []types.Type
}

func newSearchChainFixture(b *testing.B) *searchChainFixture {
	b.Helper()
	ctx := context.Background()
	capacity := toml.ByteSize(64 << 20)
	fs, err := fileservice.NewLocalFS2(ctx, defines.SharedFileServiceName, b.TempDir(),
		fileservice.CacheConfig{MemoryCapacity: &capacity}, nil)
	require.NoError(b, err)
	b.Cleanup(func() { fs.Close(ctx) })
	fs.SetAsyncUpdate(false)
	mp := mpool.MustNewZero()
	b.Cleanup(func() { mpool.DeleteMPool(mp) })
	colTypes := []types.Type{types.T_int64.ToType(), types.T_int64.ToType(), types.T_varchar.ToType()}
	input := batch.NewWithSize(len(colTypes))
	defer input.Clean(mp)
	for i, typ := range colTypes {
		input.Vecs[i] = vector.NewVec(typ, mp)
	}
	for row := 0; row < searchChainRows; row++ {
		require.NoError(b, vector.AppendFixed(input.Vecs[0], int64(2*row), false, mp))
		require.NoError(b, vector.AppendFixed(input.Vecs[1], int64(row*31), false, mp))
		require.NoError(b, vector.AppendBytes(input.Vecs[2], []byte(fmt.Sprintf("payload-%08d", row)), false, mp))
	}
	input.SetRowCount(searchChainRows)
	writer := ioutil.ConstructWriter(0, []uint16{0, 1, 2}, 0, true, false, fs)
	_, err = writer.WriteBatch(input)
	require.NoError(b, err)
	_, _, err = writer.Sync(ctx)
	require.NoError(b, err)
	stats := writer.GetObjectStats()
	info := stats.ConstructBlockInfo(0)
	// The PK column is written ascending; mark the block sorted so the sorted
	// (binary-search) path is reachable.
	info.ObjectFlags |= objectio.ObjectFlag_Sorted
	return &searchChainFixture{
		ctx: ctx, fs: fs, info: info, columns: []uint16{0, 1, 2}, types: colTypes,
	}
}
