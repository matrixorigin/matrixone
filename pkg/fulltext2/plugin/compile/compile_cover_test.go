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

// Unit coverage for the fulltext2 compile hooks and their param resolvers. The stub
// CompileContext records the SQL each hook emits instead of running it.
package compile

import (
	"errors"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	compileplugin "github.com/matrixorigin/matrixone/pkg/indexplugin/compile"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/util/json"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
)

// stubCtx records every SQL the hooks emit and every CDC/idxcron registration.
type stubCtx struct {
	mp           *mpool.MPool
	isFrontend   bool
	experimental bool
	expErr       error
	runErr       error
	hasBase      bool

	sqls        []string
	dropped     int
	created     int
	registered  int
	origTable   *plan.TableDef
	qryDatabase string
	vars        map[string]any
	varErr      error
}

func newStubCtx(t *testing.T) *stubCtx {
	t.Helper()
	mp := mpool.MustNewZero()
	t.Cleanup(func() {
		defer mpool.DeleteMPool(mp)
		require.Zero(t, mp.CurrNB())
	})
	return &stubCtx{mp: mp, experimental: true, qryDatabase: "db", origTable: srcTableDef()}
}

func (s *stubCtx) Ctx() compileplugin.Context       { return nil }
func (s *stubCtx) Database() engine.Database        { return nil }
func (s *stubCtx) QryDatabase() string              { return s.qryDatabase }
func (s *stubCtx) OriginalTableDef() *plan.TableDef { return s.origTable }
func (s *stubCtx) IndexInfo() *plan.CreateTable     { return nil }
func (s *stubCtx) MainTableID() uint64              { return 0 }
func (s *stubCtx) MainExtra() *api.SchemaExtra      { return nil }
func (s *stubCtx) RunSql(sql string) error {
	s.sqls = append(s.sqls, sql)
	return s.runErr
}
func (s *stubCtx) BuildIndexTable(_ *plan.TableDef) error { return nil }
func (s *stubCtx) ResolveVariable(name string, _, _ bool) (any, error) {
	if s.varErr != nil {
		return nil, s.varErr
	}
	if v, ok := s.vars[name]; ok {
		return v, nil
	}
	return int64(0), nil
}
func (s *stubCtx) IsFrontend() bool   { return s.isFrontend }
func (s *stubCtx) IsTableClone() bool { return false }
func (s *stubCtx) IsExperimentalEnabled(_ string) (bool, error) {
	return s.experimental, s.expErr
}
func (s *stubCtx) IsCCPRTaskTransaction() bool                  { return false }
func (s *stubCtx) IsTableFromPublication(_ *plan.TableDef) bool { return false }
func (s *stubCtx) SinkerTypeFromAlgo(_ string) int8             { return 0 }
func (s *stubCtx) CreateIndexCdcTask(_, _ string, _ uint64, _ string, _ int8, _ bool, _ string, _ *plan.TableDef) error {
	s.created++
	return nil
}
func (s *stubCtx) DropIndexCdcTask(_ *plan.TableDef, _, _, _ string) error {
	s.dropped++
	return nil
}
func (s *stubCtx) RunSqlWithResult(sql string) (executor.Result, error) {
	s.sqls = append(s.sqls, sql)
	if strings.HasPrefix(sql, "SELECT 1 FROM") && !s.hasBase {
		return executor.Result{}, nil
	}
	b := batch.NewWithSize(1)
	v, err := vector.NewConstFixed(types.T_int64.ToType(), int64(43), 1, s.mp)
	if err != nil {
		return executor.Result{}, err
	}
	b.Vecs[0] = v
	b.SetRowCount(1)
	return executor.Result{Mp: s.mp, Batches: []*batch.Batch{b}}, nil
}
func (s *stubCtx) RegisterIdxcronUpdate(_ uint64, _, _, _, _ string, _ []byte) error {
	s.registered++
	return nil
}

var _ compileplugin.CompileContext = (*stubCtx)(nil)

// srcTableDef is a source table with a pk, a text column and a payload column.
func srcTableDef() *plan.TableDef {
	return &plan.TableDef{
		Name:  "src",
		TblId: 42,
		Cols: []*plan.ColDef{
			{Name: "id"},
			{Name: "body"},
			{Name: "payload"},
		},
		Name2ColIndex: map[string]int32{"id": 0, "body": 1, "payload": 2},
		Pkey:          &plan.PrimaryKeyDef{PkeyColName: "id"},
	}
}

func indexDefs(algoParams string) map[string]*plan.IndexDef {
	return map[string]*plan.IndexDef{
		catalog.FullText2Index_TblType_Storage: {
			IndexName:       "idx",
			IndexTableName:  "__mo_store",
			IndexAlgoParams: algoParams,
			Parts:           []string{"body"},
		},
		catalog.FullText2Index_TblType_Metadata: {
			IndexName:      "idx",
			IndexTableName: "__mo_meta",
		},
	}
}

// AlterCopyInitSQL must rebuild fulltext2 from source on a COPY ALTER: cloneUnaffectedIndexes
// SKIPS the storage clone (SkipWholeIndex) and the CDC consumer only appends a cdc_tail (the base
// tag=0 + metadata are written ONLY by buildFromSource), so without an explicit REINDEX the
// replacement index has no base and MATCH returns empty (#28837). It differs from RestoreInitSQL,
// whose "SELECT 1" is valid only because Restore's block clone copies the base.
func TestAlterCopyInitSQL(t *testing.T) {
	ctx := newStubCtx(t)

	startFromNow, initSQL, err := (Hooks{}).AlterCopyInitSQL(ctx, indexDefs(""))
	require.NoError(t, err)
	// startFromNow MUST be true. With a non-empty InitSQL the REINDEX FORCE_SYNC rebuilds the
	// tag=0 base from source and the tail arms from the post-copy registration watermark, so the
	// first normal CDC iteration does NOT re-collect the copied rows. Returning false here would
	// make registerJob persist an empty startTs (watermark_updater.go), so the first iteration
	// would CollectChanges from ts=0 and replay every copied row into cdc_tail on top of the
	// complete base -- a full-table tail replay that duplicates postings/cache/storage (#28837).
	require.True(t, startFromNow, "false would arm the tail from ts=0 -> full-table replay of copied rows")
	require.Equal(t, "ALTER TABLE `db`.`src` ALTER REINDEX `idx` FULLTEXT2 FORCE_SYNC", renderedInitSQL(t, initSQL))

	// Contrast: RestoreInitSQL is the clone-optimized no-op (the base is cloned there).
	_, restoreSQL, err := (Hooks{}).RestoreInitSQL(ctx, indexDefs(""))
	require.NoError(t, err)
	require.Equal(t, "SELECT 1", restoreSQL)

	// Embedded backticks in db/table/index names are escaped (doubled) via the shared
	// identifier helper, so the post-commit REINDEX is valid SQL rather than malformed (P2).
	btctx := newStubCtx(t)
	btctx.qryDatabase = "d`b"
	btctx.origTable = &plan.TableDef{Name: "s`rc", Pkey: &plan.PrimaryKeyDef{PkeyColName: "id"}}
	btdefs := map[string]*plan.IndexDef{
		catalog.FullText2Index_TblType_Metadata: {IndexName: "id`x"},
	}
	_, btSQL, err := (Hooks{}).AlterCopyInitSQL(btctx, btdefs)
	require.NoError(t, err)
	require.Equal(t, "ALTER TABLE `d``b`.`s``rc` ALTER REINDEX `id``x` FULLTEXT2 FORCE_SYNC", renderedInitSQL(t, btSQL))

	// Fail closed when no index def is available.
	_, _, err = (Hooks{}).AlterCopyInitSQL(ctx, map[string]*plan.IndexDef{})
	require.Error(t, err)
}

// --- param readers ---------------------------------------------------------

func TestParserFromParams(t *testing.T) {
	require.Equal(t, "", parserFromParams(""))
	require.Equal(t, "", parserFromParams("not json"), "malformed params fall back to the default parser")
	require.Equal(t, "", parserFromParams(`{}`))
	require.Equal(t, "ngram", parserFromParams(`{"parser":"ngram"}`))
}

// include_keys is the json word breaker's persisted shape; absence means keys on.
func TestJSONTermShapeFromParams(t *testing.T) {
	require.False(t, jsonTermShapeFromParams(""))
	require.False(t, jsonTermShapeFromParams("not json"))
	require.False(t, jsonTermShapeFromParams(`{}`))
	require.False(t, jsonTermShapeFromParams(`{"include_keys":"true"}`))
	require.True(t, jsonTermShapeFromParams(`{"include_keys":"false"}`))
}

func TestResolveFulltext2Capacity(t *testing.T) {
	for _, c := range []struct {
		name   string
		params string
		want   int64
	}{
		{"absent", "", DefaultMaxIndexCapacity},
		{"omitted option", `{"parser":"ngram"}`, DefaultMaxIndexCapacity},
		{"empty value", `{"` + catalog.IndexAlgoParamMaxIndexCapacity + `":""}`, DefaultMaxIndexCapacity},
		{"zero falls back", `{"` + catalog.IndexAlgoParamMaxIndexCapacity + `":"0"}`, DefaultMaxIndexCapacity},
		{"set", `{"` + catalog.IndexAlgoParamMaxIndexCapacity + `":"5000"}`, 5000},
	} {
		t.Run(c.name, func(t *testing.T) {
			got, err := resolveFulltext2Capacity(c.params)
			require.NoError(t, err)
			require.Equal(t, c.want, got)
		})
	}

	_, err := resolveFulltext2Capacity(`{"` + catalog.IndexAlgoParamMaxIndexCapacity + `":"abc"}`)
	require.Error(t, err, "a non-numeric cap is an error, not a silent default")
}

func TestResolveFulltext2PostingCapacity(t *testing.T) {
	for _, c := range []struct {
		name   string
		params string
		want   int64
	}{
		{"absent", "", DefaultMaxPostingsCapacity},
		{"omitted option", `{"parser":"ngram"}`, DefaultMaxPostingsCapacity},
		{"empty value", `{"` + catalog.IndexAlgoParamMaxPostingsCapacity + `":""}`, DefaultMaxPostingsCapacity},
		{"zero falls back", `{"` + catalog.IndexAlgoParamMaxPostingsCapacity + `":"0"}`, DefaultMaxPostingsCapacity},
		{"set", `{"` + catalog.IndexAlgoParamMaxPostingsCapacity + `":"77"}`, 77},
	} {
		t.Run(c.name, func(t *testing.T) {
			got, err := resolveFulltext2PostingCapacity(c.params)
			require.NoError(t, err)
			require.Equal(t, c.want, got)
		})
	}

	_, err := resolveFulltext2PostingCapacity(`{"` + catalog.IndexAlgoParamMaxPostingsCapacity + `":"abc"}`)
	require.Error(t, err)
}

func TestResolveFulltext2PositionFree(t *testing.T) {
	for _, c := range []struct {
		params string
		want   bool
	}{
		{"", false},
		{`{}`, false},
		{`{"` + catalog.IndexAlgoParamPositionFree + `":"false"}`, false},
		{`{"` + catalog.IndexAlgoParamPositionFree + `":"true"}`, true},
	} {
		got, err := resolveFulltext2PositionFree(c.params)
		require.NoError(t, err)
		require.Equal(t, c.want, got)
	}
}

// --- INCLUDE column resolution ---------------------------------------------

// The first-class field wins; algo_params is the reload-safe fallback.
func TestFulltext2IncludeColumns(t *testing.T) {
	require.Nil(t, fulltext2IncludeColumns(&plan.IndexDef{}))
	require.Equal(t, []string{"a"},
		fulltext2IncludeColumns(&plan.IndexDef{IncludedColumns: []string{"a"}}))

	raw, err := catalog.IndexParamsMapToJsonString(map[string]string{catalog.IncludedColumns: "payload"})
	require.NoError(t, err)
	require.Equal(t, []string{"payload"},
		fulltext2IncludeColumns(&plan.IndexDef{IndexAlgoParams: raw}))

	require.Nil(t, fulltext2IncludeColumns(&plan.IndexDef{IndexAlgoParams: "not json"}),
		"unreadable params degrade to no INCLUDE columns rather than erroring")
}

// --- build SQL -------------------------------------------------------------

// The build statement CROSS APPLYs fulltext2_create over the source table with the
// pk and each indexed column.
func TestGenFulltext2BuildFromSourceSQL(t *testing.T) {
	defs := indexDefs("")
	sql, err := genFulltext2BuildFromSourceSQL(
		srcTableDef(), defs[catalog.FullText2Index_TblType_Storage],
		defs[catalog.FullText2Index_TblType_Metadata], "db",
		DefaultMaxIndexCapacity, DefaultMaxPostingsCapacity, 0, nil)
	require.NoError(t, err)
	require.Contains(t, sql, "fulltext2_create(")
	require.Contains(t, sql, "CROSS APPLY")
	require.Contains(t, sql, "`db`.`src`")
	require.Contains(t, sql, "`src`.`body`")
	require.Contains(t, sql, "`src`.`id`")
}

// INCLUDE columns trail the text columns, and their types are recorded in the
// marshalled TableConfig.
func TestGenFulltext2BuildFromSourceSQL_Include(t *testing.T) {
	defs := indexDefs("")
	storeDef := defs[catalog.FullText2Index_TblType_Storage]
	storeDef.IncludedColumns = []string{"payload"}

	sql, err := genFulltext2BuildFromSourceSQL(
		srcTableDef(), storeDef, defs[catalog.FullText2Index_TblType_Metadata], "db",
		DefaultMaxIndexCapacity, DefaultMaxPostingsCapacity, 0, nil)
	require.NoError(t, err)
	require.Contains(t, sql, "`src`.`payload`")
	require.True(t, strings.Index(sql, "`src`.`body`") < strings.Index(sql, "`src`.`payload`"),
		"INCLUDE values trail the text columns")

	// The embedded TableConfig records one INCLUDE type.
	start := strings.Index(sql, `'{`)
	require.GreaterOrEqual(t, start, 0)
	end := strings.Index(sql[start:], `}'`) + start + 1
	var cfg struct {
		IncludeTypes []int32 `json:"include_types"`
	}
	require.NoError(t, json.Unmarshal([]byte(sql[start+1:end]), &cfg))
	require.Len(t, cfg.IncludeTypes, 1)
}

// An INCLUDE column absent from the source table is a build error.
func TestGenFulltext2BuildFromSourceSQL_IncludeNotOnSource(t *testing.T) {
	defs := indexDefs("")
	storeDef := defs[catalog.FullText2Index_TblType_Storage]
	storeDef.IncludedColumns = []string{"missing"}

	_, err := genFulltext2BuildFromSourceSQL(
		srcTableDef(), storeDef, defs[catalog.FullText2Index_TblType_Metadata], "db",
		DefaultMaxIndexCapacity, DefaultMaxPostingsCapacity, 0, nil)
	require.Error(t, err)
}

func TestBuildFromSource_NoIndexedColumn(t *testing.T) {
	defs := indexDefs("")
	defs[catalog.FullText2Index_TblType_Storage].Parts = nil
	err := buildFromSource(newStubCtx(t), defs[catalog.FullText2Index_TblType_Storage],
		defs[catalog.FullText2Index_TblType_Metadata], srcTableDef(), "db", nil)
	require.Error(t, err)
}

// A malformed capacity errors out of buildFromSource.
func TestBuildFromSource_BadCapacity(t *testing.T) {
	defs := indexDefs(`{"` + catalog.IndexAlgoParamMaxIndexCapacity + `":"abc"}`)
	err := buildFromSource(newStubCtx(t), defs[catalog.FullText2Index_TblType_Storage],
		defs[catalog.FullText2Index_TblType_Metadata], srcTableDef(), "db", nil)
	require.Error(t, err)
}

// --- HandleCreateIndex -----------------------------------------------------

// A frontend CREATE builds the base, re-registers the CDC task and registers the
// scheduled compaction.
func TestHandleCreateIndex_OK(t *testing.T) {
	ctx := newStubCtx(t)
	ctx.isFrontend = true
	require.NoError(t, Hooks{}.HandleCreateIndex(ctx, indexDefs("")))
	require.Len(t, ctx.sqls, 1, "one build statement")
	require.Contains(t, ctx.sqls[0], "fulltext2_create(")
	require.Equal(t, 1, ctx.dropped, "the prior CDC task is dropped before recreating")
	require.Equal(t, 1, ctx.created)
	require.Equal(t, 1, ctx.registered)
}

// The experimental gate is frontend-only; a background re-entry skips it.
func TestHandleCreateIndex_ExperimentalGate(t *testing.T) {
	off := newStubCtx(t)
	off.isFrontend = true
	off.experimental = false
	require.Error(t, Hooks{}.HandleCreateIndex(off, indexDefs("")))

	bg := newStubCtx(t)
	bg.isFrontend = false
	bg.experimental = false
	require.NoError(t, Hooks{}.HandleCreateIndex(bg, indexDefs("")))
}

func TestHandleCreateIndex_MissingDefs(t *testing.T) {
	for _, missing := range []string{
		catalog.FullText2Index_TblType_Storage,
		catalog.FullText2Index_TblType_Metadata,
	} {
		defs := indexDefs("")
		delete(defs, missing)
		require.Error(t, Hooks{}.HandleCreateIndex(newStubCtx(t), defs))
	}
}

// --- HandleReindex ---------------------------------------------------------

// REBUILD (merge=false) clears the tail and the prior bases, then rebuilds.
func TestHandleReindex_Rebuild(t *testing.T) {
	for _, hasBase := range []bool{false, true} {
		ctx := newStubCtx(t)
		ctx.hasBase = hasBase
		require.NoError(t, Hooks{}.HandleReindex(ctx, indexDefs(""), false, false))
		require.GreaterOrEqual(t, len(ctx.sqls), 8)
		require.Contains(t, ctx.sqls[0], "GREATEST")
		require.Contains(t, ctx.sqls[1], "DELETE FROM")
		require.Contains(t, ctx.sqls[5], "fulltext2_create(")
		require.Contains(t, ctx.sqls[6], "SELECT 1 FROM `db`.`__mo_meta`")
		if !hasBase {
			require.Len(t, ctx.sqls, 9)
			require.Contains(t, ctx.sqls[7], "'cdc_tail', 43")
			require.Contains(t, ctx.sqls[8], "'cdc_tail:43'")
		} else {
			require.Len(t, ctx.sqls, 8, "the new bases carry recency without a tail")
			require.Contains(t, ctx.sqls[7], "UPDATE `db`.`__mo_meta` SET recency = 43")
		}
		require.Equal(t, 1, ctx.created)
	}
}

// MERGE folds the tail into the base via fulltext2_compact and leaves the CDC task.
func TestHandleReindex_Merge(t *testing.T) {
	ctx := newStubCtx(t)
	require.NoError(t, Hooks{}.HandleReindex(ctx, indexDefs(""), false, true))
	require.Len(t, ctx.sqls, 1)
	require.Contains(t, ctx.sqls[0], "fulltext2_compact(")
	require.Equal(t, 0, ctx.created, "a merge does not touch the CDC task")
}

// A merge over an index whose persisted capacity is unreadable errors.
func TestHandleReindex_MergeBadCapacity(t *testing.T) {
	defs := indexDefs(`{"` + catalog.IndexAlgoParamMaxIndexCapacity + `":"abc"}`)
	require.Error(t, Hooks{}.HandleReindex(newStubCtx(t), defs, false, true))
}

func TestHandleReindex_MissingDefs(t *testing.T) {
	for _, missing := range []string{
		catalog.FullText2Index_TblType_Storage,
		catalog.FullText2Index_TblType_Metadata,
	} {
		defs := indexDefs("")
		delete(defs, missing)
		require.Error(t, Hooks{}.HandleReindex(newStubCtx(t), defs, false, true))
	}
}

// --- the small hooks -------------------------------------------------------

func TestRestoreInitSQL(t *testing.T) {
	ok, sql, err := Hooks{}.RestoreInitSQL(newStubCtx(t), nil)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, "SELECT 1", sql)
}

func TestHandleDropIndex(t *testing.T) {
	require.NoError(t, Hooks{}.HandleDropIndex(newStubCtx(t), nil))
}

// Every hidden-table type drops at priority 0.
func TestHiddenTableDropPriority(t *testing.T) {
	require.Equal(t, 0, Hooks{}.HiddenTableDropPriority(catalog.FullText2Index_TblType_Storage))
	require.Equal(t, 0, Hooks{}.HiddenTableDropPriority(catalog.FullText2Index_TblType_Metadata))
}

// A background re-entry returns a nil blob; a frontend capture returns a non-nil one.
func TestIdxcronMetadata(t *testing.T) {
	bg := newStubCtx(t)
	bg.isFrontend = false
	blob, err := Hooks{}.IdxcronMetadata(bg)
	require.NoError(t, err)
	require.Nil(t, blob)

	fe := newStubCtx(t)
	fe.isFrontend = true
	blob, err = Hooks{}.IdxcronMetadata(fe)
	require.NoError(t, err)
	require.NotEmpty(t, blob, "a frontend capture always registers a non-nil blob")
}

func TestResolveFulltext2ThreadsBuild(t *testing.T) {
	for _, c := range []struct {
		name string
		val  any
		err  error
		want int64
	}{
		{name: "explicit", val: int64(6), want: 6},
		{name: "default", val: int64(0), want: 0},
		{name: "negative", val: int64(-1), want: 0},
		{name: "wrong type", val: "6", want: 0},
		{name: "unresolvable", err: errors.New("no session"), want: 0},
	} {
		t.Run(c.name, func(t *testing.T) {
			ctx := newStubCtx(t)
			ctx.vars = map[string]any{"fulltext2_threads_build": c.val}
			ctx.varErr = c.err
			require.Equal(t, c.want, resolveFulltext2ThreadsBuild(ctx))
		})
	}
}

func TestBuildFromSourceCarriesThreadsBuild(t *testing.T) {
	defs := indexDefs("")
	ctx := newStubCtx(t)
	ctx.vars = map[string]any{"fulltext2_threads_build": int64(6)}
	require.NoError(t, buildFromSource(ctx, defs[catalog.FullText2Index_TblType_Storage],
		defs[catalog.FullText2Index_TblType_Metadata], srcTableDef(), "db", nil))
	require.Len(t, ctx.sqls, 1)
	require.Contains(t, ctx.sqls[0], `"threads_build":6`)

	sql, err := genFulltext2BuildFromSourceSQL(
		srcTableDef(), defs[catalog.FullText2Index_TblType_Storage], defs[catalog.FullText2Index_TblType_Metadata], "db",
		DefaultMaxIndexCapacity, DefaultMaxPostingsCapacity, 0, nil)
	require.NoError(t, err)
	require.NotContains(t, sql, "threads_build")
}

func (s *stubCtx) RunIndexMaintenanceSQL(sql, _ string, _ string) error {
	return s.RunSql(sql)
}

func renderedInitSQL(t *testing.T, payload string) string {
	stmts, err := compileplugin.RenderInitSQL(payload)
	require.NoError(t, err)
	require.Len(t, stmts, 1)
	return stmts[0]
}
