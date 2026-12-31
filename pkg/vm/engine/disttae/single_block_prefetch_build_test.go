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

package disttae

import (
	"context"
	"strconv"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae/logtailreplay"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/readutil"
	"github.com/stretchr/testify/require"
)

type prefetchBuildFixture struct {
	fs       *columnPrefetchFS
	txn      *Transaction
	tbl      *txnTable
	pState   *logtailreplay.PartitionState
	tableDef *plan.TableDef
	objects  []objectio.ObjectStats
	blocks   [][]objectio.BlockInfo
}

func newPrefetchBuildFixture(t *testing.T, objectCount, blocksPerObject int) *prefetchBuildFixture {
	t.Helper()
	ctx := context.Background()
	mp := mpool.MustNewZero()
	t.Cleanup(func() { mpool.DeleteMPool(mp) })

	mem, err := fileservice.NewMemoryFS(defines.SharedFileServiceName, fileservice.DisabledCacheConfig, nil)
	require.NoError(t, err)
	fs := &columnPrefetchFS{FileService: mem}

	pState := logtailreplay.NewPartitionState("", true, issue26796TblID, false)
	pState.UpdateDuration(types.BuildTS(0, 0), types.MaxTs())

	var objects []objectio.ObjectStats
	var allBlocks [][]objectio.BlockInfo
	for objIdx := 0; objIdx < objectCount; objIdx++ {
		id := objectio.NewObjectid()
		name := objectio.BuildObjectNameWithObjectID(&id)
		writer, err := objectio.NewObjectWriter(name, mem, 0, []uint16{0, 1}, nil)
		require.NoError(t, err)
		const rows = 16
		for blk := 0; blk < blocksPerObject; blk++ {
			bat := batch.NewWithSize(2)
			bat.Vecs[0] = vector.NewVec(types.T_int32.ToType(), mp)
			bat.Vecs[1] = vector.NewVec(types.T_int32.ToType(), mp)
			for row := 0; row < rows; row++ {
				val := int32(objIdx*1000 + blk*rows + row)
				require.NoError(t, vector.AppendFixed(bat.Vecs[0], val, false, mp))
				require.NoError(t, vector.AppendFixed(bat.Vecs[1], val+1, false, mp))
			}
			bat.SetRowCount(rows)
			_, err := writer.Write(bat)
			require.NoError(t, err)
			bat.Clean(mp)
		}
		writer.WriteObjectMeta(ctx, uint32(blocksPerObject*rows), []objectio.ColumnMeta{
			objectio.BuildObjectColumnMeta(),
			objectio.BuildObjectColumnMeta(),
		})
		written, err := writer.WriteEnd(ctx)
		require.NoError(t, err)
		stats := writer.GetObjectStats()
		require.NoError(t, pState.HandleObjectEntry(ctx, nil, objectio.ObjectEntry{
			ObjectStats: stats,
			CreateTime:  types.BuildTS(1, 0),
		}, false))
		objects = append(objects, stats)

		blks := make([]objectio.BlockInfo, 0, len(written))
		for i, b := range written {
			loc := objectio.BuildLocation(name, b.GetExtent(), rows, uint16(i))
			blks = append(blks, objectio.BlockInfo{
				BlockID: *objectio.BuildObjectBlockid(name, uint16(i)),
				MetaLoc: objectio.ObjectLocation(loc),
			})
		}
		allBlocks = append(allBlocks, blks)
	}

	snapshot := timestamp.Timestamp{PhysicalTime: 42}
	txn, _ := newIssue26796TxnAt(t, snapshot)
	txn.engine.fs = fs
	txn.engine.partitions = make(map[[2]uint64]*logtailreplay.Partition)
	proc := testutil.NewProcess(t)
	tbl := txn.tableOps.existAndActive(genTableKey(1, issue26796Table, issue26796DBID, issue26796DB))
	require.NotNil(t, tbl)
	tbl.eng = txn.engine
	tbl.remoteWorkspace = true
	tbl.createdInTxn = true
	tbl.proc.Store(proc)
	tableDef := &plan.TableDef{
		Name: issue26796Table,
		Pkey: &plan.PrimaryKeyDef{PkeyColName: "k"},
		Cols: []*plan.ColDef{
			{Name: "k", ColId: 0, Seqnum: 0, Typ: types.T_int32.ToType().PlanType()},
			{Name: "v", ColId: 1, Seqnum: 1, Typ: types.T_int32.ToType().PlanType()},
		},
		Name2ColIndex: map[string]int32{"k": 0, "v": 1},
	}
	tbl.tableDef = tableDef
	op := txn.op.(*mock_frontend.MockTxnOperator)
	op.EXPECT().IsSnapOp().Return(false).AnyTimes()
	require.Equal(t, snapshot, tbl.db.op.SnapshotTS())

	return &prefetchBuildFixture{
		fs: fs, txn: txn, tbl: tbl, pState: pState,
		tableDef: tableDef, objects: objects, blocks: allBlocks,
	}
}

func drainColumnReadersCheckingPrefetch(
	t *testing.T,
	ctx context.Context,
	readers []engine.Reader,
	mp *mpool.MPool,
	fs *columnPrefetchFS,
	expectPrefetchesPerBlock int,
) int {
	t.Helper()
	totalRows := 0
	blocksRead := 0
	for _, r := range readers {
		bat := batch.NewWithSize(1)
		bat.Vecs[0] = vector.NewVec(types.T_int32.ToType(), mp)
		for {
			done, err := r.Read(ctx, []string{"k"}, nil, mp, bat)
			require.NoError(t, err)
			if done {
				break
			}
			rows := bat.RowCount()
			if rows > 0 {
				totalRows += rows
				blocksRead++
				if expectPrefetchesPerBlock == 0 {
					// Check synchronously while r is still open (before engine.End calls
					// r.Close and cancels any mistakenly submitted aheadWorker).
					initialized, supported := readutil.ReaderPrefetchInitializedForTest(r)
					require.True(t, supported, "reader type must be observable by prefetch test helper")
					require.False(t, initialized, "single-block scan must not initialize ScanPrefetch")
					require.Empty(t, fs.requests(), "confirmed single-block scan must issue zero column prefetches")
				} else {
					initialized, supported := readutil.ReaderPrefetchInitializedForTest(r)
					require.True(t, supported, "reader type must be observable by prefetch test helper")
					require.True(t, initialized, "multi-block or partial scan must initialize ScanPrefetch")
					want := blocksRead * expectPrefetchesPerBlock
					// Wait while r is still open so the next Read's engine.End->Close
					// cannot cancel the in-flight async aheadWorker before PrefetchObject runs.
					require.Eventually(t, func() bool {
						return len(fs.requests()) == want
					}, 10*time.Second, time.Millisecond, "expected %d prefetch requests after block %d, got %d", want, blocksRead, len(fs.requests()))
				}
			}
			bat.CleanOnlyData()
		}
		bat.Clean(mp)
	}
	return totalRows
}

func TestBuildReadersSingleBlockContraction(t *testing.T) {
	// Mirror production Scope.buildReaders -> TableScan.Call timing: readers are
	// built with a plain context carrying no FileServicePolicy, and ColumnPrefetch
	// is attached only on the Read context.
	buildCtx := context.Background()
	policyCtx := fileservice.WithFileServicePolicy(buildCtx, fileservice.SkipFullFilePreloads|fileservice.ColumnPrefetch)

	t.Run("single_persisted_block_with_mem_and_two_readers_skips_prefetch", func(t *testing.T) {
		for _, reverseOrder := range []bool{false, true} {
			name := "reader0_first_steals_block"
			if reverseOrder {
				name = "reader1_first_owns_block"
			}
			t.Run(name, func(t *testing.T) {
				fx := newPrefetchBuildFixture(t, 1, 3)
				proc := fx.tbl.proc.Load()
				data := readutil.NewBlockListRelationData(1, readutil.WithPartitionState(fx.pState))
				data.AppendBlockInfo(&fx.blocks[0][0])

				readers, err := fx.tbl.BuildReaders(buildCtx, proc, nil, data, 2, 0, false, engine.Policy_CheckAll, engine.FilterHint{})
				require.NoError(t, err)
				require.Len(t, readers, 2)
				defer closeReaders(readers)

				order := readers
				if reverseOrder {
					order = []engine.Reader{readers[1], readers[0]}
				}
				rows := drainColumnReadersCheckingPrefetch(t, policyCtx, order, proc.Mp(), fx.fs, 0)
				require.Equal(t, 16, rows)
				require.Empty(t, fx.fs.requests())
			})
		}
	})

	t.Run("direct_local_constructor_and_sharding_fail_closed", func(t *testing.T) {
		t.Run("NewLocalDataSource_without_setter_prefetches", func(t *testing.T) {
			fx := newPrefetchBuildFixture(t, 1, 3)
			single := readutil.NewBlockListRelationData(0, readutil.WithPartitionState(fx.pState))
			single.AppendBlockInfo(&fx.blocks[0][0])

			ds, err := NewLocalDataSource(buildCtx, fx.tbl, 0, fx.pState, single.GetBlockInfoSlice(), nil, true, engine.Policy_CheckAll, engine.GeneralLocalDataSource)
			require.NoError(t, err)
			defer ds.Close()

			// Do not call ds.SetSingleBlockScan: constructor default must fail closed.
			ds.batchPrefetch(policyCtx, []uint16{0})
			blk, state, err := ds.Next(policyCtx, []string{"k"}, nil, []uint16{0}, 0, &readutil.MemPKFilter{}, nil, nil)
			require.NoError(t, err)
			require.Equal(t, engine.Persisted, state)
			require.NotNil(t, blk)
			require.True(t, ds.PrefetchInitializedForTest())
			require.Eventually(t, func() bool { return len(fx.fs.requests()) == 2 }, 10*time.Second, time.Millisecond)
		})

		t.Run("ShardingLocalDataSource_builder_fails_closed", func(t *testing.T) {
			fx := newPrefetchBuildFixture(t, 1, 3)
			single := readutil.NewBlockListRelationData(0, readutil.WithPartitionState(fx.pState))
			single.AppendBlockInfo(&fx.blocks[0][0])

			// Mirrors txnTableDelegate.BuildShardingReaders, which calls buildLocalDataSource
			// directly with a sliced local shard without whole-scan cardinality proof.
			ds, err := fx.tbl.buildLocalDataSource(buildCtx, 0, single, engine.Policy_CheckAll|engine.Policy_SkipCommittedInMemory|engine.Policy_SkipCommittedS3, engine.ShardingLocalDataSource)
			require.NoError(t, err)
			lds, ok := ds.(*LocalDisttaeDataSource)
			require.True(t, ok)
			defer lds.Close()

			lds.batchPrefetch(policyCtx, []uint16{0})
			blk, state, err := lds.Next(policyCtx, []string{"k"}, nil, []uint16{0}, 0, &readutil.MemPKFilter{}, nil, nil)
			require.NoError(t, err)
			require.Equal(t, engine.Persisted, state)
			require.NotNil(t, blk)
			require.True(t, lds.PrefetchInitializedForTest())
			require.Eventually(t, func() bool { return len(fx.fs.requests()) == 2 }, 10*time.Second, time.Millisecond)
		})
	})

	t.Run("two_blocks_split_across_two_readers_retains_column_prefetch", func(t *testing.T) {
		fx := newPrefetchBuildFixture(t, 2, 3)
		proc := fx.tbl.proc.Load()
		data := readutil.NewBlockListRelationData(0, readutil.WithPartitionState(fx.pState))
		data.AppendBlockInfo(&fx.blocks[0][0])
		data.AppendBlockInfo(&fx.blocks[1][0])

		readers, err := fx.tbl.BuildReaders(buildCtx, proc, nil, data, 2, 0, false, engine.Policy_CheckAll, engine.FilterHint{})
		require.NoError(t, err)
		require.Len(t, readers, 2)
		defer closeReaders(readers)

		// Each of the two 1-block shards must issue both ahead and reach prefetches (2 per object = 4 total).
		rows := drainColumnReadersCheckingPrefetch(t, policyCtx, readers, proc.Mp(), fx.fs, 2)
		require.Equal(t, 32, rows)
		byObj := make(map[string]int)
		for _, req := range fx.fs.requests() {
			require.Len(t, req.Ranges, 1)
			byObj[req.FilePath]++
		}
		require.Equal(t, 2, byObj[fx.objects[0].ObjectName().String()])
		require.Equal(t, 2, byObj[fx.objects[1].ObjectName().String()])
	})

	t.Run("multi_cn_partial_scope_preserves_column_prefetch", func(t *testing.T) {
		fx := newPrefetchBuildFixture(t, 1, 3)
		proc := fx.tbl.proc.Load()
		data := readutil.NewBlockListRelationData(1, readutil.WithPartitionState(fx.pState))
		data.AppendBlockInfo(&fx.blocks[0][0])

		partialBuildCtx := readutil.WithPartialScanScope(buildCtx)
		readers, err := fx.tbl.BuildReaders(partialBuildCtx, proc, nil, data, 1, 0, false, engine.Policy_CheckAll, engine.FilterHint{})
		require.NoError(t, err)
		defer closeReaders(readers)

		require.Equal(t, 16, drainColumnReadersCheckingPrefetch(t, policyCtx, readers, proc.Mp(), fx.fs, 2))
	})

	t.Run("multi_cn_objlist_single_block_preserves_column_prefetch", func(t *testing.T) {
		fx := newPrefetchBuildFixture(t, 1, 1)
		proc := fx.tbl.proc.Load()
		objData := &readutil.ObjListRelData{
			PState: fx.pState,
			Rsp:    &engine.RangesShuffleParam{CNCNT: 2},
		}
		objData.AppendObj(&fx.objects[0])

		readers, err := fx.tbl.BuildReaders(buildCtx, proc, nil, objData, 1, 0, false, engine.Policy_CheckAll, engine.FilterHint{})
		require.NoError(t, err)
		defer closeReaders(readers)

		require.Equal(t, 16, drainColumnReadersCheckingPrefetch(t, policyCtx, readers, proc.Mp(), fx.fs, 2))
	})

	t.Run("force_build_remote_ds_preserves_multi_block_and_skips_single_block", func(t *testing.T) {
		fx := newPrefetchBuildFixture(t, 2, 3)
		proc := fx.tbl.proc.Load()
		engine.SetForceBuildRemoteDS(true, []string{strconv.FormatUint(fx.tbl.tableId, 10)})
		t.Cleanup(func() { engine.SetForceBuildRemoteDS(false, nil) })

		// Single persisted block (no leading mem block so forceBuildRemoteDS engages).
		single := readutil.NewBlockListRelationData(0, readutil.WithPartitionState(fx.pState))
		single.AppendBlockInfo(&fx.blocks[0][0])
		dsCheck, err := fx.tbl.buildLocalDataSource(buildCtx, 0, single, engine.Policy_CheckAll, engine.GeneralLocalDataSource)
		require.NoError(t, err)
		require.IsType(t, (*readutil.RemoteDataSource)(nil), dsCheck, "forceBuildRemoteDS must route to RemoteDataSource")
		dsCheck.Close()

		readers, err := fx.tbl.BuildReaders(buildCtx, proc, nil, single, 1, 0, false, engine.Policy_CheckAll, engine.FilterHint{})
		require.NoError(t, err)
		require.Equal(t, 16, drainColumnReadersCheckingPrefetch(t, policyCtx, readers, proc.Mp(), fx.fs, 0))
		require.Empty(t, fx.fs.requests())
		closeReaders(readers)

		// Two blocks across two readers via forceBuildRemoteDS must keep column prefetch.
		multi := readutil.NewBlockListRelationData(0, readutil.WithPartitionState(fx.pState))
		multi.AppendBlockInfo(&fx.blocks[0][0])
		multi.AppendBlockInfo(&fx.blocks[1][0])
		readers, err = fx.tbl.BuildReaders(buildCtx, proc, nil, multi, 2, 0, false, engine.Policy_CheckAll, engine.FilterHint{})
		require.NoError(t, err)
		defer closeReaders(readers)
		require.Equal(t, 32, drainColumnReadersCheckingPrefetch(t, policyCtx, readers, proc.Mp(), fx.fs, 2))
	})
}

func TestBuildBlockReadersSingleBlockAndPartitions(t *testing.T) {
	buildCtx := context.Background()
	policyCtx := fileservice.WithFileServicePolicy(buildCtx, fileservice.SkipFullFilePreloads|fileservice.ColumnPrefetch)

	t.Run("single_block_skips_and_two_block_sharded_retains", func(t *testing.T) {
		fx := newPrefetchBuildFixture(t, 2, 3)
		proc := fx.tbl.proc.Load()

		single := readutil.NewBlockListRelationData(0)
		single.AppendBlockInfo(&fx.blocks[0][0])
		readers, err := fx.txn.engine.BuildBlockReaders(buildCtx, proc, timestamp.Timestamp{PhysicalTime: 42}, nil, fx.tableDef, single, 1)
		require.NoError(t, err)
		require.Equal(t, 16, drainColumnReadersCheckingPrefetch(t, policyCtx, readers, proc.Mp(), fx.fs, 0))
		require.Empty(t, fx.fs.requests())
		closeReaders(readers)

		multi := readutil.NewBlockListRelationData(0)
		multi.AppendBlockInfo(&fx.blocks[0][0])
		multi.AppendBlockInfo(&fx.blocks[1][0])
		readers, err = fx.txn.engine.BuildBlockReaders(buildCtx, proc, timestamp.Timestamp{PhysicalTime: 42}, nil, fx.tableDef, multi, 2)
		require.NoError(t, err)
		defer closeReaders(readers)
		require.Equal(t, 32, drainColumnReadersCheckingPrefetch(t, policyCtx, readers, proc.Mp(), fx.fs, 2))
	})

	t.Run("combined_two_single_block_partitions_retains_column_prefetch", func(t *testing.T) {
		fx := newPrefetchBuildFixture(t, 2, 3)
		proc := fx.tbl.proc.Load()
		p0 := readutil.NewBlockListRelationData(0)
		p0.AppendBlockInfo(&fx.blocks[0][0])
		p1 := readutil.NewBlockListRelationData(0)
		p1.AppendBlockInfo(&fx.blocks[1][0])
		combined := &CombinedRelData{tables: []engine.RelData{p0, p1}, cnt: 2}

		readers, err := fx.txn.engine.BuildBlockReaders(buildCtx, proc, timestamp.Timestamp{PhysicalTime: 42}, nil, fx.tableDef, combined, 1)
		require.NoError(t, err)
		defer closeReaders(readers)

		require.Equal(t, 32, drainColumnReadersCheckingPrefetch(t, policyCtx, readers, proc.Mp(), fx.fs, 2))
	})

	t.Run("combined_one_single_block_partition_skips_column_prefetch", func(t *testing.T) {
		fx := newPrefetchBuildFixture(t, 1, 3)
		proc := fx.tbl.proc.Load()
		p0 := readutil.NewBlockListRelationData(0)
		p0.AppendBlockInfo(&fx.blocks[0][0])
		combined := &CombinedRelData{tables: []engine.RelData{p0}, cnt: 1}

		readers, err := fx.txn.engine.BuildBlockReaders(buildCtx, proc, timestamp.Timestamp{PhysicalTime: 42}, nil, fx.tableDef, combined, 1)
		require.NoError(t, err)
		defer closeReaders(readers)

		require.Equal(t, 16, drainColumnReadersCheckingPrefetch(t, policyCtx, readers, proc.Mp(), fx.fs, 0))
		require.Empty(t, fx.fs.requests())
	})

	t.Run("combined_empty_and_single_block_partitions_skip_column_prefetch", func(t *testing.T) {
		for _, emptyFirst := range []bool{true, false} {
			name := "empty_then_single"
			if !emptyFirst {
				name = "single_then_empty"
			}
			t.Run(name, func(t *testing.T) {
				fx := newPrefetchBuildFixture(t, 1, 3)
				proc := fx.tbl.proc.Load()
				empty := readutil.NewBlockListRelationData(0)
				single := readutil.NewBlockListRelationData(0)
				single.AppendBlockInfo(&fx.blocks[0][0])
				tables := []engine.RelData{empty, single}
				if !emptyFirst {
					tables = []engine.RelData{single, empty}
				}
				combined := &CombinedRelData{tables: tables, cnt: 1}

				readers, err := fx.txn.engine.BuildBlockReaders(buildCtx, proc, timestamp.Timestamp{PhysicalTime: 42}, nil, fx.tableDef, combined, 1)
				require.NoError(t, err)
				defer closeReaders(readers)

				require.Equal(t, 16, drainColumnReadersCheckingPrefetch(t, policyCtx, readers, proc.Mp(), fx.fs, 0))
				require.Empty(t, fx.fs.requests())
			})
		}
	})

	t.Run("combined_txn_table_two_single_block_partitions_retains_prefetch", func(t *testing.T) {
		fx := newPrefetchBuildFixture(t, 2, 3)
		proc := fx.tbl.proc.Load()
		p0 := readutil.NewBlockListRelationData(1, readutil.WithPartitionState(fx.pState))
		p0.AppendBlockInfo(&fx.blocks[0][0])
		p1 := readutil.NewBlockListRelationData(1, readutil.WithPartitionState(fx.pState))
		p1.AppendBlockInfo(&fx.blocks[1][0])
		combined := &CombinedRelData{
			tables:    []engine.RelData{p0, p1},
			relations: []engine.Relation{fx.tbl, fx.tbl},
			cnt:       4,
		}
		ctbl := &combinedTxnTable{primary: fx.tbl}
		readers, err := ctbl.BuildReaders(buildCtx, proc, nil, combined, 1, 0, false, engine.Policy_CheckAll, engine.FilterHint{})
		require.NoError(t, err)
		defer closeReaders(readers)

		require.Equal(t, 32, drainColumnReadersCheckingPrefetch(t, policyCtx, readers, proc.Mp(), fx.fs, 2))
	})

	t.Run("combined_txn_table_one_single_block_partition_skips_prefetch", func(t *testing.T) {
		fx := newPrefetchBuildFixture(t, 1, 3)
		proc := fx.tbl.proc.Load()
		p0 := readutil.NewBlockListRelationData(1, readutil.WithPartitionState(fx.pState))
		p0.AppendBlockInfo(&fx.blocks[0][0])
		combined := &CombinedRelData{
			tables:    []engine.RelData{p0},
			relations: []engine.Relation{fx.tbl},
			cnt:       2,
		}
		ctbl := &combinedTxnTable{primary: fx.tbl}
		readers, err := ctbl.BuildReaders(buildCtx, proc, nil, combined, 1, 0, false, engine.Policy_CheckAll, engine.FilterHint{})
		require.NoError(t, err)
		defer closeReaders(readers)

		require.Equal(t, 16, drainColumnReadersCheckingPrefetch(t, policyCtx, readers, proc.Mp(), fx.fs, 0))
		require.Empty(t, fx.fs.requests())
	})

	t.Run("combined_txn_table_mem_only_and_single_block_partitions_skip_prefetch", func(t *testing.T) {
		fx := newPrefetchBuildFixture(t, 1, 3)
		proc := fx.tbl.proc.Load()
		pMem := readutil.NewBlockListRelationData(1, readutil.WithPartitionState(fx.pState))
		pSingle := readutil.NewBlockListRelationData(1, readutil.WithPartitionState(fx.pState))
		pSingle.AppendBlockInfo(&fx.blocks[0][0])
		combined := &CombinedRelData{
			tables:    []engine.RelData{pMem, pSingle},
			relations: []engine.Relation{fx.tbl, fx.tbl},
			cnt:       3,
		}
		ctbl := &combinedTxnTable{primary: fx.tbl}
		readers, err := ctbl.BuildReaders(buildCtx, proc, nil, combined, 1, 0, false, engine.Policy_CheckAll, engine.FilterHint{})
		require.NoError(t, err)
		defer closeReaders(readers)

		require.Equal(t, 16, drainColumnReadersCheckingPrefetch(t, policyCtx, readers, proc.Mp(), fx.fs, 0))
		require.Empty(t, fx.fs.requests())
	})
}

func TestSharedBlocksWorkStealingPreservesColumnPrefetch(t *testing.T) {
	ls0, fs, stats := newColumnPrefetchSource(t, true)
	defer ls0.Close()
	// Reader 0 has an empty local queue; Reader 1 owns 2 blocks of the same object.
	all := ls0.rangeSlice
	ls0.rangeSlice = all.Slice(0, 0)
	ls0.table = &txnTable{db: &txnDatabase{}}
	ls0.SetSingleBlockScan(false)

	ls1 := &LocalDisttaeDataSource{
		fs:           fs,
		pState:       ls0.pState,
		rangeSlice:   all.Slice(0, 2),
		iteratePhase: engine.Persisted,
		table:        &txnTable{db: &txnDatabase{}},
	}
	defer ls1.Close()
	ls1.SetSingleBlockScan(false)

	shared := newSharedBlocks(2)
	shared.attach(0, ls0)
	shared.attach(1, ls1)

	ctx := fileservice.WithFileServicePolicy(context.Background(), fileservice.SkipFullFilePreloads|fileservice.ColumnPrefetch)
	blk, state, err := ls0.Next(ctx, []string{"key"}, nil, []uint16{0}, 0, &readutil.MemPKFilter{}, nil, nil)
	require.NoError(t, err)
	require.Equal(t, engine.Persisted, state)
	require.NotNil(t, blk)
	// Reader 0 stole the tail block from Reader 1's queue and must prefetch its column range.
	require.Equal(t, all.Get(1).BlockID, blk.BlockID)
	require.Eventually(t, func() bool { return len(fs.requests()) == 2 }, 10*time.Second, time.Millisecond)
	for _, req := range fs.requests() {
		require.Equal(t, stats.ObjectName().String(), req.FilePath)
		require.Len(t, req.Ranges, 1)
	}
}

func TestSingleBlockReaderPropagatesBoundedColumnPrefetchAndBounds(t *testing.T) {
	ctx := context.Background()
	policyCtx := fileservice.WithFileServicePolicy(ctx, fileservice.SkipFullFilePreloads|fileservice.ColumnPrefetch)

	t.Run("single_block_scan_sets_bounded_policy_and_column_bounds", func(t *testing.T) {
		fx := newPrefetchBuildFixture(t, 1, 3)
		proc := fx.tbl.proc.Load()
		relData := readutil.NewBlockListRelationData(1, readutil.WithPartitionState(fx.pState))
		relData.AppendBlockInfo(&fx.blocks[0][1])

		readers, err := fx.tbl.BuildReaders(ctx, proc, nil, relData, 1, 0, false, engine.Policy_CheckAll, engine.FilterHint{})
		require.NoError(t, err)
		defer closeReaders(readers)

		require.Equal(t, 16, drainColumnReadersCheckingPrefetch(t, policyCtx, readers, proc.Mp(), fx.fs, 0))
		require.Empty(t, fx.fs.requests())

		var sawBoundedDataRead bool
		for _, vec := range fx.fs.recordedReads() {
			if vec.Policy.Any(fileservice.BoundedColumnPrefetch) {
				require.True(t, vec.Policy.Any(fileservice.ColumnPrefetch))
				require.False(t, vec.Policy.Any(fileservice.ExactRead))
				require.NotEmpty(t, vec.Entries)
				for _, e := range vec.Entries {
					require.Greater(t, e.PrefetchBounds.Size, int64(0))
					require.LessOrEqual(t, e.PrefetchBounds.Offset, e.Offset)
					require.GreaterOrEqual(t, e.PrefetchBounds.Offset+e.PrefetchBounds.Size, e.Offset+e.Size)
				}
				sawBoundedDataRead = true
			}
		}
		require.True(t, sawBoundedDataRead, "confirmed single-block scan must pass BoundedColumnPrefetch and column bounds to fs.Read")
	})

	t.Run("multi_block_ordered_and_exact_reads_never_set_bounded_policy", func(t *testing.T) {
		// 1. Multi-block scan
		fxMulti := newPrefetchBuildFixture(t, 1, 3)
		procMulti := fxMulti.tbl.proc.Load()
		multiData := readutil.NewBlockListRelationData(1, readutil.WithPartitionState(fxMulti.pState))
		multiData.AppendBlockInfo(&fxMulti.blocks[0][0])
		multiData.AppendBlockInfo(&fxMulti.blocks[0][1])
		readersMulti, err := fxMulti.tbl.BuildReaders(ctx, procMulti, nil, multiData, 1, 0, false, engine.Policy_CheckAll, engine.FilterHint{})
		require.NoError(t, err)
		defer closeReaders(readersMulti)
		totalMultiRows := 0
		for _, r := range readersMulti {
			bat := batch.NewWithSize(1)
			bat.Vecs[0] = vector.NewVec(types.T_int32.ToType(), procMulti.Mp())
			for {
				done, err := r.Read(policyCtx, []string{"k"}, nil, procMulti.Mp(), bat)
				require.NoError(t, err)
				if done {
					break
				}
				totalMultiRows += bat.RowCount()
				bat.CleanOnlyData()
			}
			bat.Clean(procMulti.Mp())
		}
		require.Equal(t, 32, totalMultiRows)
		for _, vec := range fxMulti.fs.recordedReads() {
			require.False(t, vec.Policy.Any(fileservice.BoundedColumnPrefetch))
			for _, e := range vec.Entries {
				require.Zero(t, e.PrefetchBounds)
			}
		}

		// 2. Single-block scan with ExactRead in ctx must not set BoundedColumnPrefetch
		fxExact := newPrefetchBuildFixture(t, 1, 3)
		procExact := fxExact.tbl.proc.Load()
		exactData := readutil.NewBlockListRelationData(1, readutil.WithPartitionState(fxExact.pState))
		exactData.AppendBlockInfo(&fxExact.blocks[0][0])
		readersExact, err := fxExact.tbl.BuildReaders(ctx, procExact, nil, exactData, 1, 0, false, engine.Policy_CheckAll, engine.FilterHint{})
		require.NoError(t, err)
		defer closeReaders(readersExact)
		exactCtx := fileservice.WithFileServicePolicy(ctx, fileservice.SkipFullFilePreloads|fileservice.ColumnPrefetch|fileservice.ExactRead)
		require.Equal(t, 16, drainColumnReadersCheckingPrefetch(t, exactCtx, readersExact, procExact.Mp(), fxExact.fs, 0))
		for _, vec := range fxExact.fs.recordedReads() {
			require.False(t, vec.Policy.Any(fileservice.BoundedColumnPrefetch))
			for _, e := range vec.Entries {
				require.Zero(t, e.PrefetchBounds)
			}
		}

		// 3. Single-block scan with OrderBy must not set BoundedColumnPrefetch
		fxOrd := newPrefetchBuildFixture(t, 1, 3)
		procOrd := fxOrd.tbl.proc.Load()
		ordData := readutil.NewBlockListRelationData(1, readutil.WithPartitionState(fxOrd.pState))
		ordData.AppendBlockInfo(&fxOrd.blocks[0][0])
		readersOrd, err := fxOrd.tbl.BuildReaders(ctx, procOrd, nil, ordData, 1, 0, true, engine.Policy_CheckAll, engine.FilterHint{})
		require.NoError(t, err)
		defer closeReaders(readersOrd)
		readersOrd[0].SetOrderBy([]*plan.OrderBySpec{{
			Expr: &plan.Expr{
				Typ:  plan.Type{Id: int32(types.T_int32), NotNullable: true},
				Expr: &plan.Expr_Col{Col: &plan.ColRef{Name: "k"}},
			},
		}})
		require.Equal(t, 16, drainColumnReadersCheckingPrefetch(t, policyCtx, readersOrd, procOrd.Mp(), fxOrd.fs, 0))
		for _, vec := range fxOrd.fs.recordedReads() {
			require.False(t, vec.Policy.Any(fileservice.BoundedColumnPrefetch))
			for _, e := range vec.Entries {
				require.Zero(t, e.PrefetchBounds)
			}
		}
	})
}
