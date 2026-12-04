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

package compile

import (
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

// countCtx answers every RunSqlWithResult with result, or with err.
type countCtx struct {
	stubCtx
	result executor.Result
	err    error
	query  string
}

func (c *countCtx) RunSqlWithResult(sql string) (executor.Result, error) {
	c.query = sql
	return c.result, c.err
}

func oneRowResult(t *testing.T) executor.Result {
	t.Helper()
	mp := mpool.MustNewZero()
	vec := vector.NewVec(types.T_int64.ToType(), mp)
	require.NoError(t, vector.AppendFixed(vec, int64(1), false, mp))
	bat := batch.NewWithSize(1)
	bat.Vecs[0] = vec
	bat.SetRowCount(1)
	return executor.Result{Batches: []*batch.Batch{bat}, Mp: mp}
}

// A COPY ALTER keeps the cloned model when the source index was trained, and rebuilds
// the index when it cloned no centroids: an ASYNC index whose training was pending
// (#33280).
func TestAlterCopyInitSQL(t *testing.T) {
	defs := map[string]*plan.IndexDef{
		catalog.SystemSI_IVFFLAT_TblType_Metadata:  {IndexName: "idx", IndexTableName: "__mo_index_meta"},
		catalog.SystemSI_IVFFLAT_TblType_Centroids: {IndexName: "idx", IndexTableName: "__mo_index_centroids"},
		catalog.SystemSI_IVFFLAT_TblType_Entries:   {IndexName: "idx", IndexTableName: "__mo_index_entries"},
	}
	reindex := "ALTER TABLE `db`.`t` ALTER REINDEX `idx` ivfflat FORCE_SYNC"
	for _, tc := range []struct {
		name         string
		result       executor.Result
		startFromNow bool
		initSQL      string
	}{
		{name: "trained", result: oneRowResult(t)},
		{name: "pending", result: executor.Result{}, startFromNow: true, initSQL: reindex},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := &countCtx{stubCtx: stubCtx{qryDatabase: "db", originalTableDef: &plan.TableDef{Name: "t"}}, result: tc.result}
			startFromNow, initSQL, err := (Hooks{}).AlterCopyInitSQL(ctx, defs)
			require.NoError(t, err)
			require.Equal(t, "SELECT 1 FROM `db`.`__mo_index_centroids` LIMIT 1", ctx.query)
			require.Equal(t, tc.startFromNow, startFromNow)
			if tc.initSQL == "" {
				require.Empty(t, initSQL)
			} else {
				require.Equal(t, tc.initSQL, renderedInitSQL(t, initSQL))
			}
		})
	}

	t.Run("count fails", func(t *testing.T) {
		ctx := &countCtx{stubCtx: stubCtx{qryDatabase: "db"}, err: moerr.NewInternalErrorNoCtx("count failed")}
		_, _, err := (Hooks{}).AlterCopyInitSQL(ctx, defs)
		require.ErrorContains(t, err, "count failed")
	})

	t.Run("no centroids definition", func(t *testing.T) {
		_, _, err := (Hooks{}).AlterCopyInitSQL(&countCtx{}, map[string]*plan.IndexDef{})
		require.Error(t, err)
	})
}
