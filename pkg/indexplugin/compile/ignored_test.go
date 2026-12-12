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
	"errors"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/stretchr/testify/require"
)

// ignoredCtx answers the count of the ignored table with n and its sample row with pk, code and
// reason ("" is NULL).
type ignoredCtx struct {
	CompileContext
	t        *testing.T
	tableDef *plan.TableDef
	n        int64
	pk       string
	reason   string
	err      error
	rowErr   error
	sqls     []string
}

func (c *ignoredCtx) OriginalTableDef() *plan.TableDef { return c.tableDef }

func (c *ignoredCtx) RunSqlWithResult(sql string) (executor.Result, error) {
	c.sqls = append(c.sqls, sql)
	if c.err != nil {
		return executor.Result{}, c.err
	}
	mp := mpool.MustNewZero()
	if strings.HasPrefix(sql, "SELECT COUNT(*)") {
		bat := batch.NewWithSize(1)
		bat.Vecs[0] = vector.NewVec(types.T_int64.ToType(), mp)
		require.NoError(c.t, vector.AppendFixed(bat.Vecs[0], c.n, false, mp))
		bat.SetRowCount(1)
		return executor.Result{Mp: mp, Batches: []*batch.Batch{bat}}, nil
	}
	if c.rowErr != nil {
		return executor.Result{}, c.rowErr
	}
	pk := c.pk
	if pk == "" {
		pk = "7"
	}
	bat := batch.NewWithSize(3)
	bat.Vecs[0] = vector.NewVec(types.T_varchar.ToType(), mp)
	bat.Vecs[1] = vector.NewVec(types.T_int32.ToType(), mp)
	bat.Vecs[2] = vector.NewVec(types.T_varchar.ToType(), mp)
	require.NoError(c.t, vector.AppendBytes(bat.Vecs[0], []byte(pk), false, mp))
	require.NoError(c.t, vector.AppendFixed(bat.Vecs[1], int32(moerr.ErrIndexDatalink), false, mp))
	require.NoError(c.t, vector.AppendBytes(bat.Vecs[2], []byte(c.reason), c.reason == "", mp))
	bat.SetRowCount(1)
	return executor.Result{Mp: mp, Batches: []*batch.Batch{bat}}, nil
}

func TestCheckIgnoredRows(t *testing.T) {
	def := &plan.IndexDef{IndexTableName: "ign", IndexAlgoParams: `{"max_bad_records":"2"}`}

	ctx := &ignoredCtx{t: t, n: 0}
	require.NoError(t, CheckIgnoredRows(ctx, def, "db", 5))
	require.Len(t, ctx.sqls, 1, "no ignored row: no sample read")

	ctx = &ignoredCtx{t: t, n: 2}
	require.NoError(t, CheckIgnoredRows(ctx, def, "db", 5), "within the limit")

	ctx = &ignoredCtx{t: t, n: 3, reason: "stage://s/a.pdf: file not found"}
	err := CheckIgnoredRows(ctx, def, "db", 5)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrIndexTooManyBadRecords), "%v", err)
	require.Contains(t, err.Error(), "row 7: stage://s/a.pdf: file not found")

	ctx = &ignoredCtx{t: t, n: 2}
	err = CheckIgnoredRows(ctx, def, "db", 2)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrIndexAllRowsBad), "%v", err)
	require.Contains(t, err.Error(), moerr.MessageOf(moerr.ErrIndexDatalink), "the message of the code without a reason")

	ctx = &ignoredCtx{t: t, err: moerr.NewInternalErrorNoCtx("boom")}
	require.ErrorContains(t, CheckIgnoredRows(ctx, def, "db", 2), "boom")

	require.Error(t, CheckIgnoredRows(&ignoredCtx{t: t}, &plan.IndexDef{IndexAlgoParams: `{"max_bad_records":"x"}`}, "db", 1))
}

func TestCheckIgnoredRowLimit(t *testing.T) {
	def := &plan.IndexDef{IndexTableName: "ign", IndexAlgoParams: `{"max_bad_records":"2"}`}

	for _, tc := range []struct {
		name string
		n    int64
	}{
		{"no ignored rows", 0},
		{"below the limit", 1},
		{"at the limit", 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := &ignoredCtx{t: t, n: tc.n}
			require.NoError(t, CheckIgnoredRowLimit(ctx, def, "db"))
			require.Equal(t, []string{"SELECT COUNT(*) FROM `db`.`ign`"}, ctx.sqls)
		})
	}

	for _, tc := range []struct {
		name   string
		reason string
		detail string
	}{
		{"stored reason", "stage://s/a.pdf: file not found", "stage://s/a.pdf: file not found"},
		{"message from code", "", moerr.MessageOf(moerr.ErrIndexDatalink)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := &ignoredCtx{t: t, n: 3, reason: tc.reason}
			err := CheckIgnoredRowLimit(ctx, def, "db")
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrIndexTooManyBadRecords), "%v", err)
			require.EqualError(t, err, "the index cannot store more than max_bad_records = 2 rows; row 7: "+tc.detail)
			require.Len(t, ctx.sqls, 2)
		})
	}

	t.Run("invalid limit", func(t *testing.T) {
		ctx := &ignoredCtx{t: t}
		def := &plan.IndexDef{IndexTableName: "ign", IndexAlgoParams: `{"max_bad_records":"x"}`}
		require.ErrorContains(t, CheckIgnoredRowLimit(ctx, def, "db"), `invalid max_bad_records: "x"`)
		require.Empty(t, ctx.sqls)
	})

	t.Run("SQL errors", func(t *testing.T) {
		countErr := errors.New("count query failed")
		ctx := &ignoredCtx{t: t, err: countErr}
		require.Same(t, countErr, CheckIgnoredRowLimit(ctx, def, "db"))
		require.Len(t, ctx.sqls, 1)

		rowErr := errors.New("sample query failed")
		ctx = &ignoredCtx{t: t, n: 3, rowErr: rowErr}
		require.Same(t, rowErr, CheckIgnoredRowLimit(ctx, def, "db"))
		require.Len(t, ctx.sqls, 2)
	})

	t.Run("composite primary key uses X'...' hex literal matching SHOW INDEX IGNORED", func(t *testing.T) {
		cpkDef := &plan.TableDef{
			Pkey: &plan.PrimaryKeyDef{
				PkeyColName: catalog.CPrimaryKeyColName,
				Names:       []string{"a", "b"},
			},
		}
		ctx := &ignoredCtx{
			t:        t,
			tableDef: cpkDef,
			n:        3,
			pk:       "X'3A1502460162616400'",
			reason:   "invalid JSON",
		}
		err := CheckIgnoredRowLimit(ctx, def, "db")
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrIndexTooManyBadRecords), "%v", err)
		require.EqualError(t, err, "the index cannot store more than max_bad_records = 2 rows; row X'3A1502460162616400': invalid JSON")
		require.Equal(t, []string{
			"SELECT COUNT(*) FROM `db`.`ign`",
			"SELECT CONCAT('X''', HEX(`__mo_index_pk`), ''''), `__mo_index_code`, `__mo_index_reason` FROM `db`.`ign` LIMIT 1",
		}, ctx.sqls)

		ctxAllBad := &ignoredCtx{
			t:        t,
			tableDef: cpkDef,
			n:        2,
			pk:       "X'3A1502460162616400'",
		}
		err = CheckIgnoredRows(ctxAllBad, def, "db", 2)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrIndexAllRowsBad), "%v", err)
		require.Contains(t, err.Error(), "row X'3A1502460162616400': ")
		require.Equal(t,
			"SELECT CONCAT('X''', HEX(`__mo_index_pk`), ''''), `__mo_index_code`, `__mo_index_reason` FROM `db`.`ign` LIMIT 1",
			ctxAllBad.sqls[1],
		)
	})
}
