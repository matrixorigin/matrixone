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

package compile

import (
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fulltext2"
	compileplugin "github.com/matrixorigin/matrixone/pkg/indexplugin/compile"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/stretchr/testify/require"
)

func ignoredDef(maxBadRecords string) *plan.IndexDef {
	return &plan.IndexDef{IndexName: "idx", IndexTableName: "__mo_ign", Parts: []string{"body"},
		IndexAlgoTableType: catalog.IndexIgnored_TblType,
		IndexAlgoParams:    `{"parser":"json","max_bad_records":"` + maxBadRecords + `"}`}
}

// The build is given the ignored table and its limit; a REBUILD starts the ignored rows over.
func TestFulltext2BuildRecordsIgnoredRows(t *testing.T) {
	defs := indexDefs(`{"parser":"json"}`)
	defs[catalog.IndexIgnored_TblType] = ignoredDef("4")
	ctx := newStubCtx()
	require.NoError(t, Hooks{}.HandleReindex(ctx, defs, false, false))
	joined := strings.Join(ctx.sqls, ";")
	require.Contains(t, joined, "DELETE FROM `db`.`__mo_ign` WHERE TRUE")
	require.Contains(t, joined, `"ignored":"__mo_ign"`)
	require.Contains(t, joined, `"max_bad_records":4`)

	sql, err := genFulltext2BuildFromSourceSQL(srcTableDef(), defs[catalog.FullText2Index_TblType_Storage],
		defs[catalog.FullText2Index_TblType_Metadata], "db", DefaultMaxIndexCapacity, DefaultMaxPostingsCapacity, 0, nil)
	require.NoError(t, err)
	require.NotContains(t, sql, `"ignored"`, "an index without an ignored table builds as before")

	_, err = genFulltext2BuildFromSourceSQL(srcTableDef(), defs[catalog.FullText2Index_TblType_Storage],
		defs[catalog.FullText2Index_TblType_Metadata], "db", DefaultMaxIndexCapacity, DefaultMaxPostingsCapacity, 0, ignoredDef("x"))
	require.Error(t, err)
}

type noRescanCtx struct {
	*stubCtx
	t *testing.T
}

func (ctx *noRescanCtx) RunSqlWithResult(sql string) (executor.Result, error) {
	cfg := fulltext2.TableConfig{DbName: "db", IndexTable: "__mo_store", MetadataTable: "__mo_meta"}
	probe, _ := fulltext2.RebuildRecencySqls(cfg, 43)
	require.Contains(ctx.t, []string{fulltext2.NextTailChunkIdSql(cfg), probe}, sql)
	return ctx.stubCtx.RunSqlWithResult(sql)
}

// CREATE and REBUILD validate ignored-row bounds inside the single-instance fulltext2_create
// TVF and must never rescan the source table with COUNT(*) WHERE ... IS NOT NULL.
func TestFulltext2CreateAndRebuildDoNotRescanSource(t *testing.T) {
	for _, tc := range []struct {
		name    string
		limit   string
		rebuild bool
	}{
		{"create default limit 0", "0", false},
		{"create positive limit", "5", false},
		{"rebuild default limit 0", "0", true},
		{"rebuild positive limit", "5", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := &noRescanCtx{stubCtx: newStubCtx(), t: t}
			defs := indexDefs(`{"parser":"ngram"}`)
			defs[catalog.IndexIgnored_TblType] = ignoredDef(tc.limit)
			var err error
			if tc.rebuild {
				err = Hooks{}.HandleReindex(ctx, defs, false, false)
			} else {
				err = Hooks{}.HandleCreateIndex(ctx, defs)
			}
			require.NoError(t, err)
			for _, sql := range ctx.sqls {
				require.NotContains(t, strings.ToUpper(sql), "SELECT COUNT(*)", "unexpected rescan SQL: %s", sql)
			}
		})
	}
}

const countIgnoredSQL = "SELECT COUNT(*) FROM `db`.`__mo_ign`"
const sampleIgnoredSQL = "SELECT CAST(`__mo_index_pk` AS VARCHAR), `__mo_index_code`, `__mo_index_reason` FROM `db`.`__mo_ign` LIMIT 1"
const sampleCompositeIgnoredSQL = "SELECT CONCAT('X''', HEX(`__mo_index_pk`), ''''), `__mo_index_code`, `__mo_index_reason` FROM `db`.`__mo_ign` LIMIT 1"

type mergeIgnoredCtx struct {
	*stubCtx
	t        *testing.T
	wantSQL  string
	samplePK string
}

func (ctx *mergeIgnoredCtx) RunSqlWithResult(sql string) (executor.Result, error) {
	ctx.sqls = append(ctx.sqls, sql)
	mp := mpool.MustNewZero()
	var bat *batch.Batch
	if sql == countIgnoredSQL {
		bat = batch.NewWithSize(1)
		bat.Vecs[0] = vector.NewVec(types.T_int64.ToType(), mp)
		require.NoError(ctx.t, vector.AppendFixed(bat.Vecs[0], int64(1), false, mp))
	} else {
		wantSQL := ctx.wantSQL
		if wantSQL == "" {
			wantSQL = sampleIgnoredSQL
		}
		samplePK := ctx.samplePK
		if samplePK == "" {
			samplePK = "2"
		}
		require.Equal(ctx.t, wantSQL, sql)
		bat = batch.NewWithSize(3)
		bat.Vecs[0] = vector.NewVec(types.T_varchar.ToType(), mp)
		bat.Vecs[1] = vector.NewVec(types.T_int32.ToType(), mp)
		bat.Vecs[2] = vector.NewVec(types.T_varchar.ToType(), mp)
		require.NoError(ctx.t, vector.AppendBytes(bat.Vecs[0], []byte(samplePK), false, mp))
		require.NoError(ctx.t, vector.AppendFixed(bat.Vecs[1], int32(moerr.ErrIndexInvalidJSON), false, mp))
		require.NoError(ctx.t, vector.AppendBytes(bat.Vecs[2], []byte("invalid JSON"), false, mp))
	}
	bat.SetRowCount(1)
	return executor.Result{Mp: mp, Batches: []*batch.Batch{bat}}, nil
}

func TestFulltext2MergeChecksIgnoredRowLimit(t *testing.T) {
	for _, tc := range []struct {
		name  string
		limit string
	}{
		{"over the limit", "0"},
		{"at the limit", "1"},
		{"below the limit", "2"},
		{"legacy index without ignored table", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := &mergeIgnoredCtx{stubCtx: newStubCtx(), t: t}
			defs := indexDefs(`{"parser":"json_value"}`)
			if tc.limit != "" {
				defs[catalog.IndexIgnored_TblType] = ignoredDef(tc.limit)
			}
			err := Hooks{}.HandleReindex(ctx, defs, false, true)
			if tc.limit == "0" {
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrIndexTooManyBadRecords), "%v", err)
				require.Equal(t, []string{countIgnoredSQL, sampleIgnoredSQL}, ctx.sqls)
				return
			}
			require.NoError(t, err)
			if tc.limit == "" {
				require.Len(t, ctx.sqls, 1)
			} else {
				require.Len(t, ctx.sqls, 2)
				require.Equal(t, countIgnoredSQL, ctx.sqls[0])
			}
			require.True(t, strings.HasPrefix(ctx.sqls[len(ctx.sqls)-1], "SELECT * FROM fulltext2_compact("), "%v", ctx.sqls)
		})
	}

	t.Run("over the limit with composite primary key", func(t *testing.T) {
		stub := newStubCtx()
		stub.origTable = &plan.TableDef{
			Name: "tc",
			Pkey: &plan.PrimaryKeyDef{
				PkeyColName: catalog.CPrimaryKeyColName,
				Names:       []string{"a", "b"},
			},
		}
		ctx := &mergeIgnoredCtx{
			stubCtx:  stub,
			t:        t,
			wantSQL:  sampleCompositeIgnoredSQL,
			samplePK: "X'3A1502460162616400'",
		}
		defs := indexDefs(`{"parser":"json_value"}`)
		defs[catalog.IndexIgnored_TblType] = ignoredDef("0")
		err := Hooks{}.HandleReindex(ctx, defs, false, true)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrIndexTooManyBadRecords), "%v", err)
		require.EqualError(t, err, "the index cannot store more than max_bad_records = 0 rows; row X'3A1502460162616400': invalid JSON")
		require.Equal(t, []string{countIgnoredSQL, sampleCompositeIgnoredSQL}, ctx.sqls)
	})
}

func TestValidateReindexParams_MaxBadRecords(t *testing.T) {
	old := map[string]string{"parser": "ngram"}
	merged, err := Hooks{}.ValidateReindexParams(old, compileplugin.ReindexParamUpdate{Params: map[string]string{catalog.IndexAlgoParamMaxBadRecords: "7"}})
	require.NoError(t, err)
	require.Equal(t, "7", merged[catalog.IndexAlgoParamMaxBadRecords])
	require.Equal(t, "ngram", merged["parser"])
	require.Empty(t, old[catalog.IndexAlgoParamMaxBadRecords], "the old params are not changed")
}
