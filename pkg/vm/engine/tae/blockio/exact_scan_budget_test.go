// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package blockio

import (
	"context"
	"fmt"
	"strings"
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
	"github.com/matrixorigin/matrixone/pkg/util/toml"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/stretchr/testify/require"
)

// budgetBlock is one persisted block: its rows hold 0..budgetRows-1 in the
// filter column and strings of the given sizes, one per string column, of
// which the first keep rows pass the filter. Every nulls-th string is NULL.
type budgetBlock struct {
	sizes   []int
	keep    int
	nulls   int
	deleted []uint64
}

const budgetRows = 8192

// budgetFilter is how a scan's filter reaches the reader.
type budgetFilter int

const (
	ordinaryFilter budgetFilter = iota // the callback only
	oneBetween                         // the exact program, for whole blocks
	moreConditions                     // the exact program, for every block
)

// TestExactWholeBlocksFitTheOrdinaryBudget: a scan reuses its output from
// block to block. Whatever the blocks' strings and kept rows, the exact read
// of whole blocks runs with the memory the ordinary read of them needs, and
// returns the same rows.
func TestExactWholeBlocksFitTheOrdinaryBudget(t *testing.T) {
	ctx := context.Background()
	capacity := toml.ByteSize(64 << 20)
	fs, err := fileservice.NewLocalFS2(ctx, defines.SharedFileServiceName, t.TempDir(),
		fileservice.CacheConfig{MemoryCapacity: &capacity}, nil)
	require.NoError(t, err)
	t.Cleanup(func() { fs.Close(ctx) })

	const half = budgetRows / 2
	for _, tc := range []struct {
		name   string
		blocks []budgetBlock
	}{
		{"longer strings", []budgetBlock{{sizes: []int{64, 40}, keep: half}, {sizes: []int{80, 60}, keep: half}}},
		{"shorter strings", []budgetBlock{{sizes: []int{80, 60}, keep: half}, {sizes: []int{64, 40}, keep: half}}},
		{"one longer, one shorter", []budgetBlock{{sizes: []int{120, 30}, keep: half}, {sizes: []int{30, 120}, keep: half}}},
		{"one more row", []budgetBlock{{sizes: []int{80, 80}, keep: 7168}, {sizes: []int{80, 80}, keep: 7169}}},
		{"few rows, then most", []budgetBlock{{sizes: []int{80, 40}, keep: 8}, {sizes: []int{80, 40}, keep: 7000}, {sizes: []int{80, 40}, keep: 8}}},
		{"every row, then half", []budgetBlock{{sizes: []int{80, 40}, keep: budgetRows}, {sizes: []int{90, 40}, keep: half}}},
		{"half, then every row", []budgetBlock{{sizes: []int{80, 40}, keep: half}, {sizes: []int{80, 40}, keep: budgetRows}}},
		{"inline, then longer", []budgetBlock{{sizes: []int{12, 12}, keep: half}, {sizes: []int{12, 80}, keep: half}}},
		{"long strings, more rows", []budgetBlock{{sizes: []int{12, 24}, keep: 5969}, {sizes: []int{40, 200}, keep: 6182}, {sizes: []int{30, 200}, keep: 6794}}},
		{"NULLs", []budgetBlock{{sizes: []int{64, 40}, keep: half, nulls: 3}, {sizes: []int{80, 60}, keep: half}, {sizes: []int{90, 60}, keep: half, nulls: 2}}},
		{"eight string columns", []budgetBlock{
			{sizes: []int{80, 80, 80, 80, 80, 80, 80, 80}, keep: 7168}, {sizes: []int{80, 80, 80, 80, 80, 80, 80, 80}, keep: 7169},
			{sizes: []int{30, 90, 30, 90, 30, 90, 30, 90}, keep: half}, {sizes: []int{90, 30, 90, 30, 90, 30, 90, 30}, keep: half}}},
		{"a deleted row between", []budgetBlock{{sizes: []int{64, 40}, keep: half}, {sizes: []int{70, 50}, keep: half, deleted: []uint64{3}}, {sizes: []int{80, 60}, keep: half}}},
	} {
		infos := make([]objectio.BlockInfo, len(tc.blocks))
		for i, block := range tc.blocks {
			infos[i] = writeBudgetBlock(t, fs, i, block)
		}
		for _, publish := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, publish %t", tc.name, publish), func(t *testing.T) {
				peak := readBudgetBlocks(t, fs, infos, tc.blocks, publish, ordinaryFilter, 64<<20)
				readBudgetBlocks(t, fs, infos, tc.blocks, publish, oneBetween, peak)
			})
		}
	}
}

// TestExactFilterWithMoreConditionsReadsStrings: what the exact read leaves to
// the ordinary one for a single BETWEEN, blocks with a deleted row and strings
// of a scan that publishes, it still reads for any other filter.
func TestExactFilterWithMoreConditionsReadsStrings(t *testing.T) {
	ctx := context.Background()
	fs, err := fileservice.NewLocalFS2(ctx, defines.SharedFileServiceName, t.TempDir(), fileservice.DisabledCacheConfig, nil)
	require.NoError(t, err)
	t.Cleanup(func() { fs.Close(ctx) })

	blocks := []budgetBlock{{sizes: []int{64, 40}, keep: 4096}, {sizes: []int{80, 60}, keep: 5000, deleted: []uint64{3}}, {sizes: []int{80, 60}, keep: 8}}
	infos := make([]objectio.BlockInfo, len(blocks))
	for i, block := range blocks {
		infos[i] = writeBudgetBlock(t, fs, i, block)
	}
	for _, publish := range []bool{false, true} {
		readBudgetBlocks(t, fs, infos, blocks, publish, moreConditions, 64<<20)
	}
}

func budgetValue(block, col, row, size int) string {
	s := fmt.Sprintf("%d%d%05d", block, col, row)
	return s + strings.Repeat("x", size-len(s))
}

// budgetTypes is the filter column, a number, and the string columns.
func budgetTypes(block budgetBlock) []types.Type {
	typs := make([]types.Type, 0, 2+len(block.sizes))
	typs = append(typs, types.T_int32.ToType(), types.T_int64.ToType())
	for range block.sizes {
		typs = append(typs, types.New(types.T_varchar, 200, 0))
	}
	return typs
}

// budgetSchedule lists every column, as seqnums and as positions.
func budgetSchedule(typs []types.Type) (seqnums []uint16, positions []int) {
	seqnums, positions = make([]uint16, len(typs)), make([]int, len(typs))
	for i := range typs {
		seqnums[i], positions[i] = uint16(i), i
	}
	return seqnums, positions
}

func writeBudgetBlock(t *testing.T, fs fileservice.FileService, at int, block budgetBlock) objectio.BlockInfo {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	typs := budgetTypes(block)
	input := batch.NewWithTypes(typs, mp)
	defer input.Clean(mp)
	for row := range budgetRows {
		require.NoError(t, vector.AppendFixed(input.Vecs[0], int32(row), false, mp))
		require.NoError(t, vector.AppendFixed(input.Vecs[1], int64(at*budgetRows+row), false, mp))
		for col, size := range block.sizes {
			null := block.nulls > 0 && row%block.nulls == 0
			require.NoError(t, vector.AppendBytes(input.Vecs[2+col], []byte(budgetValue(at, col, row, size)), null, mp))
		}
	}
	input.SetRowCount(budgetRows)
	seqnums, _ := budgetSchedule(typs)
	writer := ioutil.ConstructWriter(0, seqnums, -1, false, false, fs)
	_, err := writer.WriteBatch(input)
	require.NoError(t, err)
	_, _, err = writer.Sync(context.Background())
	require.NoError(t, err)
	stats := writer.GetObjectStats()
	return stats.ConstructBlockInfo(0)
}

// readBudgetBlocks reads the blocks one after the other into one output batch
// that may use limit bytes, checks the rows, and returns the peak.
func readBudgetBlocks(t *testing.T, fs fileservice.FileService, infos []objectio.BlockInfo, blocks []budgetBlock,
	publish bool, filter budgetFilter, limit uint64) uint64 {
	colTypes := budgetTypes(blocks[0])
	seqnums, positions := budgetSchedule(colTypes)
	queryMP := mpool.MustNewZero()
	defer mpool.DeleteMPool(queryMP)
	registry, err := mpool.NewAllocationAccountRegistry(1, 256)
	require.NoError(t, err)
	account, err := registry.Open(limit)
	require.NoError(t, err)
	budget, err := queryMP.WithAccount(account, mpool.AllocationOwnerSelection, 1, mpool.AllocationCapacityClassDefault)
	require.NoError(t, err)
	output := batch.NewWithTypes(colTypes, budget)
	cacheBat := batch.NewWithVectors(len(colTypes) + 2)
	// The table scan borrows its columns when its consumer reads selections,
	// and owns them otherwise.
	use := engine.ReaderColumnOwned
	if publish {
		use = engine.ReaderColumnRetain
	}
	uses := make([]engine.ReaderColumnUse, len(colTypes))
	for i := range uses {
		uses[i] = use
	}
	for i := range blocks {
		keep := blocks[i].keep
		state := objectio.NewExactScanState(objectio.NewExactScanFilter([]objectio.ExactScanPredicate{
			{Column: 0, Type: colTypes[0], Op: objectio.ExactScanLT, Value: uint64(keep)}}))
		selected := false
		request := &engine.ReaderFilterRequest{
			OutputAllocation: budget,
			ColumnUses:       uses,
			PublishSelection: publish,
			ExactWholeBlocks: filter == oneBetween,
			Apply: func(*batch.Batch, []int) (engine.ReaderFilterResult, error) {
				t.Fatal("a selecting read must not call Apply")
				return engine.ReaderFilterResult{}, nil
			},
			Select: func(bat *batch.Batch, _ []int) (engine.ReaderFilterResult, error) {
				selected = true
				var res engine.ReaderFilterResult
				for row, v := range vector.MustFixedColNoTypeCheck[int32](bat.Vecs[0]) {
					if int(v) < keep {
						res.Sels = append(res.Sels, int64(row))
					}
				}
				if len(res.Sels) == bat.RowCount() {
					res = engine.ReaderFilterResult{All: true}
				}
				return res, nil
			},
		}
		if filter != ordinaryFilter {
			request.Exact = state
		}
		output.CleanOnlyData()
		_, err = BlockDataReadWithFilter(context.Background(), &infos[i], &blockReadTestDataSource{deleted: blocks[i].deleted},
			seqnums, colTypes, -1, timestamp.Timestamp{}, nil, nil, objectio.BlockReadFilter{}, nil,
			fileservice.Policy(0), "exact-budget", output, cacheBat, queryMP, fs, positions, request)
		require.NoError(t, err, "block %d", i)
		ordinary := filter == ordinaryFilter || filter == oneBetween && (publish || blocks[i].deleted != nil)
		require.Equal(t, ordinary, selected, "block %d: only the ordinary read runs the callback", i)
		checkBudgetRows(t, output, i, blocks[i])
		output.CleanOnlyData()
		request.ReleasePins()
		state.Close()
	}
	peak := account.Snapshot().Peak
	freeTestBatchWithOwnPools(output)
	cacheBat.FreeColumns(queryMP)
	require.Zero(t, account.Snapshot().Used)
	_, _, err = registry.CompleteTerminal(account)
	require.NoError(t, err)
	return peak
}

func checkBudgetRows(t *testing.T, output *batch.Batch, at int, block budgetBlock) {
	var rows []int
	for row := range output.PhysicalRowCount() {
		if !output.HasSelection() || output.Selection().Contains(uint64(row)) {
			rows = append(rows, row)
		}
	}
	require.Len(t, rows, block.keep-len(block.deleted))
	want := 0
	for _, row := range rows {
		if len(block.deleted) > 0 && uint64(want) == block.deleted[0] {
			want++
		}
		if int32(want) != vector.GetFixedAtNoTypeCheck[int32](output.Vecs[0], row) ||
			int64(at*budgetRows+want) != vector.GetFixedAtNoTypeCheck[int64](output.Vecs[1], row) {
			t.Fatalf("block %d: wrong numbers in row %d", at, want)
		}
		for col, size := range block.sizes {
			vec := output.Vecs[2+col]
			if block.nulls > 0 && want%block.nulls == 0 {
				require.True(t, vec.IsNull(uint64(row)), "block %d: string %d of row %d is NULL", at, col, want)
			} else if vec.IsNull(uint64(row)) || budgetValue(at, col, want, size) != string(vec.GetBytesAt(row)) {
				t.Fatalf("block %d: wrong string %d in row %d", at, col, want)
			}
		}
		want++
	}
}
