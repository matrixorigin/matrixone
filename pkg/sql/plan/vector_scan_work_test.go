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

package plan

import (
	"context"
	"errors"
	"math"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/statsinfo"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/util/toml"
	"github.com/stretchr/testify/require"
)

func workTestEntries(oid types.T, dimension int32) *plan.TableDef {
	return &plan.TableDef{Name: "entries", Cols: []*plan.ColDef{{
		Name: catalog.SystemSI_IVFFLAT_TblCol_Entries_entry,
		Typ:  plan.Type{Id: int32(oid), Width: dimension},
	}}}
}

func TestIvfScanWorkUsesStoredEntries(t *testing.T) {
	for _, tc := range []struct {
		name      string
		oid       types.T
		dimension int32
		bytes     float64
	}{
		{"f32", types.T_array_float32, 768, 3072},
		{"f64", types.T_array_float64, 768, 6144},
		{"f16", types.T_array_float16, 768, 1536},
		{"bf16", types.T_array_bf16, 768, 1536},
		{"int8", types.T_array_int8, 768, 768},
		{"uint8", types.T_array_uint8, 768, 768},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stats := &statsinfo.StatsInfo{TableCnt: 10_000_000, BlockNumber: 1221, AccurateObjectNumber: 20}
			work := ivfScanWorkFromStats(workTestEntries(tc.oid, tc.dimension), stats, 3162, 5)
			require.NotNil(t, work)
			require.Equal(t, int32(2), work.Blocks)
			require.Equal(t, tc.bytes, work.VectorBytesPerRow)
			require.InDelta(t, 10_000_000.0*5/3162, work.Rows, 0.00001)
			require.Equal(t, int32(20), work.Objects)
			require.Equal(t, int32(2), vectorScanDOP(16, &plan.IndexSearchScan{Index: testIvfIndex, ScanWork: work}, false))
		})
	}
	stats := &statsinfo.StatsInfo{TableCnt: 10, BlockNumber: 4, ApproxObjectNumber: 2,
		SizeMap: map[string]uint64{catalog.SystemSI_IVFFLAT_TblCol_Entries_entry: 640}}
	work := ivfScanWorkFromStats(workTestEntries(types.T_array_float32, 768), stats, 1, 5)
	require.Equal(t, float64(64), work.VectorBytesPerRow, "measured entry-column bytes take precedence")
	require.Equal(t, int32(4), work.Blocks, "probes cannot exceed the complete index")
	require.Equal(t, int32(1), vectorScanDOP(16, &plan.IndexSearchScan{Index: testIvfIndex, ScanWork: work}, false))
	work = ivfScanWorkFromStats(workTestEntries(types.T_array_float32, 768), stats, 4, 0)
	require.Equal(t, int32(1), work.Blocks, "zero probe uses the execution minimum of one")
}

func TestIvfScanWorkUnknownAndBounds(t *testing.T) {
	table := workTestEntries(types.T_array_float32, 768)
	for _, stats := range []*statsinfo.StatsInfo{
		nil, {}, {TableCnt: math.NaN(), BlockNumber: 1},
		{TableCnt: math.Inf(1), BlockNumber: 1}, {TableCnt: -1, BlockNumber: 1},
		{TableCnt: 1, BlockNumber: -1},
		{TableCnt: 1, BlockNumber: 4, AccurateObjectNumber: -1},
	} {
		require.Nil(t, ivfScanWorkFromStats(table, stats, 3162, 5))
	}
	stats := &statsinfo.StatsInfo{TableCnt: 10, BlockNumber: 4}
	require.Nil(t, ivfScanWorkFromStats(nil, stats, 1, 1))
	require.Nil(t, ivfScanWorkFromStats(&plan.TableDef{}, stats, 1, 1))
	require.Nil(t, ivfScanWorkFromStats(workTestEntries(types.T_int64, 768), stats, 1, 1))
	require.Nil(t, ivfScanWorkFromStats(workTestEntries(types.T_array_float32, 0), stats, 1, 1))
	require.Nil(t, ivfScanWorkFromStats(table, stats, 0, 5))
	stats.BlockNumber = math.MaxInt64
	stats.ApproxObjectNumber = math.MaxInt64
	work := ivfScanWorkFromStats(table, stats, 1, math.MaxInt64)
	require.Equal(t, int32(math.MaxInt32), work.Blocks)
	require.Equal(t, int32(math.MaxInt32), work.Objects)
	require.Equal(t, int32(3), vectorScanDOP(3, &plan.IndexSearchScan{Index: testIvfIndex, ScanWork: work}, false))
}

func TestVectorScanDOPPreservesWorkAndOperatorCaps(t *testing.T) {
	spec := &plan.IndexSearchScan{Index: testIvfIndex, ScanWork: &plan.IndexSearchScanWork{Rows: 100, Blocks: 40, VectorBytesPerRow: 3072, Objects: 5}}
	require.Equal(t, int32(5), vectorScanDOP(16, spec, false))
	require.Equal(t, int32(2), vectorScanDOP(2, spec, false))
	require.Equal(t, int32(1), vectorScanDOP(0, spec, false))
	spec.ScanWork.Objects = 0
	require.Equal(t, int32(16), vectorScanDOP(16, spec, true))
	spec.ScanWork.VectorBytesPerRow = 64
	require.Equal(t, int32(3), vectorScanDOP(16, spec, false))
	require.Equal(t, int32(1), vectorScanDOP(16, spec, true))
	for _, invalid := range []*plan.IndexSearchScan{
		nil, {}, {ScanWork: spec.ScanWork},
		{Index: testIvfIndex, AlgoOptions: []byte(`{"bucket_expand_step":1}`), ScanWork: spec.ScanWork},
		{Index: testIvfIndex, AlgoExprs: []*plan.Expr{makePlan2Uint64ConstExprWithType(10)}, AlgoExprNames: []string{"first_round_limit"}, ScanWork: spec.ScanWork},
		{Index: testIvfIndex, AlgoOptions: []byte(`{`), ScanWork: spec.ScanWork},
		{ScanWork: &plan.IndexSearchScanWork{Rows: math.NaN(), Blocks: 2, VectorBytesPerRow: 3072}},
		{ScanWork: &plan.IndexSearchScanWork{Rows: 10, Blocks: 2, VectorBytesPerRow: math.Inf(1)}},
		{ScanWork: &plan.IndexSearchScanWork{Rows: 10, Blocks: -2, VectorBytesPerRow: 3072}},
		{ScanWork: &plan.IndexSearchScanWork{Rows: 10, Blocks: 2, VectorBytesPerRow: 3072, Objects: -1}},
	} {
		require.Equal(t, int32(1), vectorScanDOP(16, invalid, false))
	}
	node := &plan.Node{NodeType: plan.Node_INDEX_SEARCH_SCAN, Stats: &plan.Stats{Rowsize: 16}, IndexSearchScan: spec}
	p := &plan.Plan{Plan: &plan.Plan_Query{Query: &plan.Query{Nodes: []*plan.Node{node}, Steps: []int32{0}}}}
	CalcQueryDOP(p, 16, 1, ExecTypeAP_ONECN)
	require.Equal(t, int32(3), node.Stats.Dop)
	setNodeDOP(p, 0, 16)
	require.Equal(t, int32(3), node.Stats.Dop, "ancestor cannot widen beyond scan work")
	setNodeDOP(p, 0, 1)
	require.Equal(t, int32(1), node.Stats.Dop)
	CalcQueryDOP(p, 16, 1, ExecTypeTP)
	require.Equal(t, int32(1), node.Stats.Dop)
	require.Equal(t, float64(16), node.Stats.Rowsize)
}

type scanWorkCompilerContext struct {
	CompilerContext
	t          *testing.T
	table      *plan.TableDef
	stats      *statsinfo.StatsInfo
	source     *plan.ObjectRef
	snapshot   *plan.Snapshot
	resolveErr error
	statsErr   error
	calls      int
	ctx        context.Context
	statsCache *StatsCache
}

func (c *scanWorkCompilerContext) GetStatsCache() *StatsCache {
	if c.statsCache != nil {
		return c.statsCache
	}
	return c.CompilerContext.GetStatsCache()
}

func (c *scanWorkCompilerContext) GetContext() context.Context {
	if c.ctx != nil {
		return c.ctx
	}
	return c.CompilerContext.GetContext()
}

func (c *scanWorkCompilerContext) ResolveIndexTableByRef(source *plan.ObjectRef, name string, snapshot *plan.Snapshot, borrowOutput *TableResolution) (*plan.ObjectRef, *plan.TableDef, error) {
	borrowOutput.Reset()
	if name != "entries" {
		return c.CompilerContext.ResolveIndexTableByRef(source, name, snapshot, nil)
	}
	c.calls++
	require.Equal(c.t, c.source, source)
	require.Equal(c.t, c.snapshot, snapshot)
	require.Equal(c.t, "entries", name)
	return &plan.ObjectRef{Obj: 42, PubInfo: source.PubInfo}, c.table, c.resolveErr
}

func (c *scanWorkCompilerContext) StatsWithTableDef(obj *plan.ObjectRef, table *plan.TableDef, snapshot *plan.Snapshot) (*statsinfo.StatsInfo, error) {
	require.Equal(c.t, int64(42), obj.Obj)
	require.Same(c.t, c.table, table)
	require.Equal(c.t, c.snapshot, snapshot)
	require.Equal(c.t, c.source.PubInfo, obj.PubInfo)
	return c.stats, c.statsErr
}

func TestIvfEntryCacheHintRequiresObservedRows(t *testing.T) {
	// A real 1,000-row table and the planner's fallback have the same TableCnt.
	observed := &statsinfo.StatsInfo{TableName: "t_include_modes", TableCnt: 1000, BlockNumber: 1}
	for _, tc := range []struct {
		name   string
		stats  *statsinfo.StatsInfo
		cached *statsinfo.StatsInfo
		err    error
		want   int64
	}{
		{"missing", nil, nil, nil, 0},
		{"failed refresh", nil, observed, errors.New("statistics unavailable"), 0},
		{"evicted", observed, nil, nil, 0},
		{"unpublished", observed, &statsinfo.StatsInfo{TableCnt: 1000}, nil, 0},
		{"changed", observed, &statsinfo.StatsInfo{TableName: observed.TableName, TableCnt: 999}, nil, 0},
		{"observed", observed, observed, nil, 1000 * 768 * 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			builder, _, scan, scanID, indexes := newIvfIncludeModeTestBuilder(t)
			builder.skipStats = false
			scan.TableDef.TblId, scan.ObjRef.Obj = 42, 42
			scan.TableDef.Cols[1].Typ.Width = 768
			cache := NewStatsCache()
			if tc.cached != nil {
				cache.Set(scan.TableDef.TblId, tc.cached)
			}
			builder.compCtx = &scanWorkCompilerContext{CompilerContext: builder.compCtx, t: t,
				source: scan.ObjRef, table: scan.TableDef, stats: tc.stats, statsErr: tc.err, statsCache: cache}
			scan.Stats = calcScanStats(scan, builder)
			require.Equal(t, float64(1000), scan.Stats.TableCnt)
			if tc.stats != nil {
				// A selective query still shares the cache with probes of every list.
				scan.Stats.Selectivity, scan.Stats.Outcnt = 0.01, 10
			}
			vc := newIvfIncludeModeVectorSortContext(scan, scanID, "post", 0)
			_, err := builder.applyIndicesForSortUsingIvfflat(scanID, vc, indexes, nil, nil)
			require.NoError(t, err)
			search := findIvfTableFunctionNode(builder, vc.projNode.Children[0])
			require.NotNil(t, search)
			require.Equal(t, tc.want, testIvfScanOptions(t, search.IndexSearchScan).EstimatedEntryBytes)
			if tc.want == 0 {
				require.NotContains(t, string(search.IndexSearchScan.AlgoOptions), "estimated_entry_bytes")
			}
		})
	}
}

func TestIndexOnlyIvfCacheHintOnPlanReuse(t *testing.T) {
	path := t.TempDir()
	disk, index := toml.ByteSize(4<<20), toml.ByteSize(1<<20)
	fs, err := fileservice.NewS3FS(t.Context(), fileservice.ObjectStorageArguments{
		Name: defines.SharedFileServiceName, Endpoint: "disk", Bucket: t.TempDir(),
	}, fileservice.CacheConfig{
		DiskPath: &path, DiskCapacity: &disk, IndexFileDiskCapacity: &index, IndexFileCacheEnabled: true,
	}, nil, false, false)
	require.NoError(t, err)
	defer fs.Close(t.Context())

	build := func(rows float64) (*plan.Plan, *scanWorkCompilerContext, int64) {
		builder, _, scan, scanID, indexes := newIvfIncludeModeTestBuilder(t)
		builder.skipStats = false
		scan.TableDef.TblId, scan.ObjRef.Obj = 42, 42
		scan.TableDef.Cols[1].Typ.Width = 768
		ctx := &scanWorkCompilerContext{CompilerContext: builder.compCtx, t: t,
			source: scan.ObjRef, table: scan.TableDef, statsCache: NewStatsCache()}
		if rows > 0 {
			ctx.stats = &statsinfo.StatsInfo{TableName: scan.TableDef.Name, TableCnt: rows, BlockNumber: 1}
			ctx.statsCache.Set(42, ctx.stats)
		}
		builder.compCtx = ctx
		scan.Stats = calcScanStats(scan, builder)
		vc := newIvfIncludeModeVectorSortContext(scan, scanID, "post", 0)
		_, err := builder.applyIndicesForSortUsingIvfflat(scanID, vc, indexes, nil, nil)
		require.NoError(t, err)
		search := findIvfTableFunctionNode(builder, vc.projNode.Children[0])
		require.NotNil(t, search)
		// Only the rewritten index scan survives in the reusable generation.
		ctx.table = search.IndexSearchScan.SourceTableDef
		q := &plan.Query{Nodes: []*plan.Node{search}, Steps: []int32{0}}
		return &plan.Plan{Plan: &plan.Plan_Query{Query: q}}, ctx, testIvfScanOptions(t, search.IndexSearchScan).EstimatedEntryBytes
	}
	// 1,000 rows fit a 4 MiB ordinary cache but 1,500 do not, despite
	// being below the general twofold cardinality drift threshold.
	for _, tc := range []struct {
		from, to         float64
		rebuild, useDisk bool
	}{
		{1000, 1000, false, true},
		{1000, 1500, true, false},
		{1500, 1000, true, true},
		{1000, 0, true, false},
		{0, 1000, true, true},
		{0, 0, false, false},
	} {
		p, ctx, before := build(tc.from)
		_, fresh, after := build(tc.to)
		ctx.stats, ctx.statsCache = fresh.stats, fresh.statsCache
		changed, err := CachedPlanStatsChanged(p, ctx)
		require.NoError(t, err)
		require.Equal(t, tc.rebuild, changed, "source rows %v -> %v", tc.from, tc.to)
		require.Equal(t, tc.useDisk, fileservice.PreferDiskForIndexObjects(fs, after))
		require.Equal(t, before, testIvfScanOptions(t, p.GetQuery().Nodes[0].IndexSearchScan).EstimatedEntryBytes)
	}

	p, ctx, _ := build(1000)
	ctx.statsErr = errors.New("refresh failed")
	changed, err := CachedPlanStatsChanged(p, ctx)
	require.NoError(t, err)
	require.True(t, changed, "the old observation must not mask a failed refresh")

	p, ctx, _ = build(0)
	spec := p.GetQuery().Nodes[0].IndexSearchScan
	_, fresh, _ := build(1000)
	ctx.stats, ctx.statsCache = fresh.stats, fresh.statsCache
	spec.ScanSnapshot = &plan.Snapshot{TS: &timestamp.Timestamp{PhysicalTime: 1}}
	changed, err = CachedPlanStatsChanged(p, ctx)
	require.NoError(t, err)
	require.False(t, changed, "historical reads must not acquire a current hint")
	spec.ScanSnapshot = nil
	spec.Index.IndexAlgoParams = `{"quantization":"int8"}`
	changed, err = CachedPlanStatsChanged(p, ctx)
	require.NoError(t, err)
	require.False(t, changed, "lossy entries never use the source width")
}

func TestIvfCacheHintWithExecTypeOverride(t *testing.T) {
	builder, _, scan, scanID, indexes := newIvfIncludeModeTestBuilder(t)
	builder.skipStats = false
	scan.TableDef.TblId, scan.ObjRef.Obj = 42, 42
	scan.TableDef.Cols[1].Typ.Width = 768
	ctx := &scanWorkCompilerContext{CompilerContext: builder.compCtx, t: t,
		source: scan.ObjRef, table: scan.TableDef, statsCache: NewStatsCache(),
		ctx: context.WithValue(builder.GetContext(), defines.OptimizerHints{}, "execType=2")}
	publish := func(rows float64) {
		ctx.stats = &statsinfo.StatsInfo{TableName: scan.TableDef.Name, TableCnt: rows, BlockNumber: 1}
		ctx.statsCache.Set(42, ctx.stats)
	}
	builder.compCtx = ctx
	publish(1000)
	scan.Stats = calcScanStats(scan, builder)
	// Project note, which is not covered by the index, to retain the earlier table scan.
	vc := newIvfIncludeModeVectorSortContext(scan, scanID, "post", 0, 4)
	_, err := builder.applyIndicesForSortUsingIvfflat(scanID, vc, indexes, nil, nil)
	require.NoError(t, err)
	search := findIvfTableFunctionNode(builder, vc.projNode.Children[0])
	require.NotNil(t, search)
	require.Less(t, scanID, search.NodeId)
	builder.qry.Steps = vc.projNode.Children
	builder.parseOptimizeHints()
	builder.hintQueryType()
	require.Equal(t, DefaultBigStats().TableCnt, scan.Stats.TableCnt)
	ctx.table = search.IndexSearchScan.SourceTableDef
	p := &plan.Plan{Plan: &plan.Plan_Query{Query: builder.qry}}
	changed, err := CachedPlanStatsChanged(p, ctx)
	require.NoError(t, err)
	require.False(t, changed, "ignore the synthetic table scan count")
	publish(1500)
	changed, err = CachedPlanStatsChanged(p, ctx)
	require.NoError(t, err)
	require.True(t, changed, "the override must not hide a stale IVF hint")
}

func TestIvfScanWorkLookupIdentityAndErrors(t *testing.T) {
	builder, _, scan, _, _ := newIvfIncludeModeTestBuilder(t)
	scan.ObjRef.PubInfo = &plan.PubInfo{TenantId: 7}
	snapshot := &plan.Snapshot{TS: &timestamp.Timestamp{PhysicalTime: 20}}
	c := &scanWorkCompilerContext{CompilerContext: builder.compCtx, t: t, source: scan.ObjRef, snapshot: snapshot,
		table: workTestEntries(types.T_array_float32, 768), stats: &statsinfo.StatsInfo{TableCnt: 100, BlockNumber: 4}}
	builder.compCtx = c
	work, err := builder.estimateIvfScanWork(scan.ObjRef, snapshot, "entries", 1, 1)
	require.NoError(t, err)
	require.NotNil(t, work)
	c.resolveErr = errors.New("catalog unavailable")
	work, err = builder.estimateIvfScanWork(scan.ObjRef, snapshot, "entries", 1, 1)
	require.NoError(t, err)
	require.Nil(t, work)
	c.resolveErr = nil
	c.statsErr = errors.New("statistics unavailable")
	work, err = builder.estimateIvfScanWork(scan.ObjRef, snapshot, "entries", 1, 1)
	require.NoError(t, err)
	require.Nil(t, work)
	c.statsErr = context.DeadlineExceeded
	_, err = builder.estimateIvfScanWork(scan.ObjRef, snapshot, "entries", 1, 1)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	c.statsErr = nil
	c.resolveErr = context.Canceled
	_, err = builder.estimateIvfScanWork(scan.ObjRef, snapshot, "entries", 1, 1)
	require.ErrorIs(t, err, context.Canceled)
	c.resolveErr = nil
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	c.ctx = ctx
	calls := c.calls
	_, err = builder.estimateIvfScanWork(scan.ObjRef, snapshot, "entries", 1, 1)
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, calls, c.calls)
}

func TestVectorLocalDOPHint(t *testing.T) {
	for _, tc := range []struct {
		hint    string
		enabled bool
	}{
		{"", false}, {"vectorLocalDOP=0", false}, {"vectorLocalDOP=1", true},
		{"vectorLocalDOP=2", false}, {"vectorLocalDOP=-1", false},
		{" vectorLocalDOP=1", false}, {"vectorLocalDOP=bad", false},
		{"vectorLocalDOP=1,vectorLocalDOP=0", false},
		{"vectorLocalDOP=0,vectorLocalDOP=1", true},
		{"vectorLocalDOP=1,vectorLocalDOP=bad", true},
	} {
		t.Run(tc.hint, func(t *testing.T) {
			require.Equal(t, tc.enabled, VectorLocalDOPEnabled(tc.hint))
		})
	}
}

func TestIvfRewriteEstimatesWorkWithoutLocalDOPHint(t *testing.T) {
	for _, tc := range []struct{ hint, plain bool }{{false, false}, {true, false}, {false, true}} {
		enabled := tc.hint
		builder, _, scan, scanID, indexes := newIvfIncludeModeTestBuilder(t)
		if enabled {
			handleOptimizerHints("vectorLocalDOP=1", builder)
		}
		c := &scanWorkCompilerContext{CompilerContext: builder.compCtx, t: t, source: scan.ObjRef,
			table: workTestEntries(types.T_array_float32, 768),
			stats: &statsinfo.StatsInfo{TableCnt: 100, BlockNumber: 4, AccurateObjectNumber: 2}}
		builder.compCtx = c
		for _, idx := range indexes.IndexDefs {
			idx.IndexAlgoParams = `{"op_type":"vector_l2_ops","lists":"1"}`
			idx.IncludedColumns = nil
		}
		scan.ObjRef.Obj, scan.ObjRef.Db = 10, 1
		if !tc.plain {
			scan.TableDef.Indexes = append(scan.TableDef.Indexes, &plan.IndexDef{IndexName: "idx_category", IndexAlgo: "btree", IndexTableName: "category_idx", TableExist: true, Parts: []string{"category", catalog.CreateAlias("id")}})
		}
		mock := c.CompilerContext.(*customMockCompilerContext)
		mock.tables["category_idx"] = &plan.TableDef{Name: "category_idx", Cols: []*plan.ColDef{{Name: catalog.IndexTableIndexColName, Typ: plan.Type{Id: int32(types.T_varchar)}}, {Name: catalog.IndexTablePrimaryColName, Typ: scan.TableDef.Cols[0].Typ}}, Name2ColIndex: map[string]int32{catalog.IndexTableIndexColName: 0, catalog.IndexTablePrimaryColName: 1}}
		mock.objects["category_idx"] = &plan.ObjectRef{Obj: 11, Db: 1, SchemaName: "db", ObjName: "category_idx"}
		scan.Stats = &plan.Stats{TableCnt: 100, BlockNum: 1, Rowsize: 16}
		scan.FilterList = []*plan.Expr{makeIvfHelperFnExpr("=", plan.Type{Id: int32(types.T_bool)},
			makeIvfHelperColExpr(scan.BindingTags[0], 3, scan.TableDef), MakePlan2Int32ConstExprWithType(20))}
		if tc.plain {
			scan.Stats.TableCnt, scan.Stats.BlockNum = 40000, 8
			c.statsCache = NewStatsCache()
			c.statsCache.Set(scan.TableDef.TblId, &statsinfo.StatsInfo{TableCnt: 40000, NdvMap: map[string]float64{"id": 40000}})
			builder.tag2Table[scan.BindingTags[0]] = scan.TableDef
			scan.FilterList[0].GetF().Args[0] = makeIvfHelperFnExpr("abs", scan.TableDef.Cols[3].Typ, scan.FilterList[0].GetF().Args[0])
		}
		vc := newIvfIncludeModeVectorSortContext(scan, scanID, "pre", 0, 2)
		colCounts := map[[2]int32]int{}
		for _, expr := range vc.projNode.ProjectList {
			increaseRefCnt(expr, 1, colCounts)
		}
		indexColumns := map[[2]int32]*plan.Expr{}
		_, err := builder.applyIndicesForSortUsingIvfflat(scanID, vc, indexes, colCounts, indexColumns)
		require.NoError(t, err)
		n := findIvfTableFunctionNode(builder, vc.projNode.Children[0])
		require.NotNil(t, n)
		require.True(t, n.Stats.ForceOneCN)
		require.True(t, n.RuntimeFilterProbeList[0].MustApply)
		buildRequired := false
		for _, node := range builder.qry.Nodes {
			for _, rf := range node.RuntimeFilterBuildList {
				if rf.Tag == n.RuntimeFilterProbeList[0].Tag {
					buildRequired = rf.MustApply
				}
			}
		}
		require.True(t, buildRequired)
		p := &plan.Plan{Plan: &plan.Plan_Query{Query: builder.qry}}
		CalcNodeDOP(p, n.NodeId, 16, 1)
		if enabled {
			require.NotNil(t, n.IndexSearchScan.ScanWork)
			require.Equal(t, int32(2), n.Stats.Dop)
			require.Equal(t, 1, c.calls)
			copy := DeepCopyIndexSearchScan(n.IndexSearchScan)
			require.Equal(t, n.IndexSearchScan.ScanWork, copy.ScanWork)
			require.NotSame(t, n.IndexSearchScan.ScanWork, copy.ScanWork)
			data, err := copy.Marshal()
			require.NoError(t, err)
			var decoded plan.IndexSearchScan
			require.NoError(t, decoded.Unmarshal(data))
			require.Equal(t, copy.ScanWork, decoded.ScanWork)
		} else {
			require.NotNil(t, n.IndexSearchScan.ScanWork, "distributed placement needs work without the local DOP hint")
			require.Equal(t, int32(2), n.Stats.Dop, "physical compilation still independently gates local DOP")
			require.Equal(t, 1, c.calls)
		}
		replaceColumnsForNode(vc.projNode, indexColumns)
		vc.projNode.BindingTags = []int32{builder.genNewBindTag()}
		rootID := builder.appendNode(vc.projNode, NewBindContext(builder, nil))
		builder.qry.Steps = []int32{rootID}
		builder.generateRuntimeFilters(rootID)
		builder.forceJoinOnOneCN(rootID, false)
		_, remapErr := builder.remapAllColRefs(rootID, 0, map[[2]int32]int{}, map[[2]int32]bool{}, map[[2]int32]int{})
		require.NoError(t, remapErr)
		_, _, localScans, eligible := RequiredIVFPlacement(builder.qry)
		require.True(t, eligible, "the generated regular-index PRE must remain eligible after actual column remapping")
		if !tc.plain {
			// The row fetch keeps the base scan with the candidate runtime filter; the
			// secondary index on category does not cover it, so no INDEX access is planned.
			require.Empty(t, localScans)
		} else {
			require.Empty(t, localScans)
			var outer, rowFetch *plan.Node
			for _, node := range builder.qry.Nodes {
				if node.NodeType == plan.Node_JOIN && node.JoinType == plan.Node_INNER && len(node.RuntimeFilterBuildList) == 1 {
					outer, rowFetch = node, builder.qry.Nodes[node.Children[0]]
				}
			}
			require.NotNil(t, outer, "real plain-table rewrite must generate the optional outer PK filter")
			require.Equal(t, plan.Node_TABLE_SCAN, rowFetch.NodeType)
			require.Len(t, rowFetch.RuntimeFilterProbeList, 1)
			require.Equal(t, ExecTypeAP_MULTICN, GetExecType(builder.qry, false, false))
			builds, probes := outer.RuntimeFilterBuildList, rowFetch.RuntimeFilterProbeList
			assertEligible := func(want bool) {
				_, _, _, got := RequiredIVFPlacement(builder.qry)
				require.Equal(t, want, got)
			}
			outer.RuntimeFilterBuildList, rowFetch.RuntimeFilterProbeList = nil, nil
			assertEligible(true)
			outer.RuntimeFilterBuildList = builds
			assertEligible(false)
			outer.RuntimeFilterBuildList, rowFetch.RuntimeFilterProbeList = nil, probes
			assertEligible(false)
			outer.RuntimeFilterBuildList = builds
			assertEligible(true)
		}
	}
}

var testIvfIndex = &plan.IndexDef{IndexAlgo: "ivfflat"}
