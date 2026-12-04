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
	"context"
	"encoding/base64"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	compileplugin "github.com/matrixorigin/matrixone/pkg/indexplugin/compile"
	"github.com/matrixorigin/matrixone/pkg/iscp"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/stretchr/testify/require"
)

// fakeAlterCopyHooks embeds the compile Hooks interface (nil) so it satisfies it while
// overriding only AlterCopyInitSQL; the helper never calls the other methods. It records
// the idxDefs it was handed so the name-filter branch can be asserted.
type fakeAlterCopyHooks struct {
	compileplugin.Hooks
	startFromNow bool
	initSQL      string
	err          error
	gotDefs      map[string]*plan.IndexDef
}

func (f *fakeAlterCopyHooks) AlterCopyInitSQL(_ compileplugin.CompileContext, defs map[string]*plan.IndexDef) (bool, string, error) {
	f.gotDefs = defs
	return f.startFromNow, f.initSQL, f.err
}

var _ compileplugin.Hooks = (*fakeAlterCopyHooks)(nil)

func TestAlterCopyCdcSeed(t *testing.T) {
	indexes := []*plan.IndexDef{
		{IndexName: "ftidx", IndexAlgoTableType: "metadata"},
		{IndexName: "ftidx", IndexAlgoTableType: "ftv2_index"},
		{IndexName: "other", IndexAlgoTableType: "metadata"},
	}

	// A rebuild seed passes through unchanged.
	t.Run("rebuild passthrough", func(t *testing.T) {
		h := &fakeAlterCopyHooks{startFromNow: true, initSQL: "ALTER ... REINDEX ... FORCE_SYNC"}
		sfn, sql, err := alterCopyCdcSeed(h, nil, "ftidx", indexes)
		require.NoError(t, err)
		require.True(t, sfn)
		require.Equal(t, "ALTER ... REINDEX ... FORCE_SYNC", sql)
		// only the named index's hidden-table defs are collected, not "other".
		require.Len(t, h.gotDefs, 2)
		for _, d := range h.gotDefs {
			require.Equal(t, "ftidx", d.IndexName)
		}
	})

	// No InitSQL must force startFromNow=false so the CDC replays from ts=0 rather than
	// arming the tail from now and dropping pre-existing rows.
	t.Run("empty initSQL forces ts=0 replay", func(t *testing.T) {
		h := &fakeAlterCopyHooks{startFromNow: true, initSQL: ""}
		sfn, sql, err := alterCopyCdcSeed(h, nil, "ftidx", indexes)
		require.NoError(t, err)
		require.False(t, sfn, "empty InitSQL must not start from now")
		require.Empty(t, sql)
	})

	// The common (false,"") plugin: no rebuild, consume the full log.
	t.Run("false empty algo", func(t *testing.T) {
		sfn, sql, err := alterCopyCdcSeed(&fakeAlterCopyHooks{}, nil, "ftidx", indexes)
		require.NoError(t, err)
		require.False(t, sfn)
		require.Empty(t, sql)
	})

	// A plugin error propagates and clears the returns.
	t.Run("error propagates", func(t *testing.T) {
		h := &fakeAlterCopyHooks{startFromNow: true, initSQL: "x", err: moerr.NewInternalErrorNoCtx("boom")}
		sfn, sql, err := alterCopyCdcSeed(h, nil, "ftidx", indexes)
		require.Error(t, err)
		require.False(t, sfn)
		require.Empty(t, sql)
	})
}

// A rename changes only the names in a pending job's InitSQL: a COPY ALTER rebuild stays a
// rebuild, an IVF restore stays a restore, a restore without a rebuild keeps its InitSQL,
// and an IVF CREATE INDEX build keeps its build with the renamed table and column.
func TestReseedRenamedPendingInitSQL(t *testing.T) {
	oldExec := iscp.ExecWithResult
	t.Cleanup(func() { iscp.ExecWithResult = oldExec })
	proc := testutil.NewProcess(t)
	proc.Ctx = context.WithValue(proc.Ctx, defines.TenantIDKey{}, uint32(0))
	c := &Compile{proc: proc}
	encodeJSON := func(text string) []byte {
		byteJSON, err := types.ParseStringToByteJson(text)
		require.NoError(t, err)
		encoded, err := types.EncodeJson(byteJSON)
		require.NoError(t, err)
		return encoded
	}
	var index, pendingSQL string
	pendingJob := func() executor.Result {
		spec, err := iscp.MarshalJobSpec(&iscp.JobSpec{ConsumerInfo: iscp.ConsumerInfo{
			IndexName: index, InitSQL: base64.StdEncoding.EncodeToString([]byte(pendingSQL)),
		}})
		require.NoError(t, err)
		status, err := iscp.MarshalJobStatus(&iscp.JobStatus{Stage: iscp.JobStage_Init})
		require.NoError(t, err)
		rows := executor.NewMemResult([]types.Type{
			types.T_varchar.ToType(), types.T_uint64.ToType(), types.T_json.ToType(), types.T_json.ToType(),
		}, proc.Mp())
		rows.NewBatchWithRowCount(1)
		require.NoError(t, executor.AppendStringRows(rows, 0, []string{"index_" + index}))
		require.NoError(t, executor.AppendFixedRows(rows, 1, []uint64{1}))
		require.NoError(t, executor.AppendBytesRows(rows, 2, [][]byte{encodeJSON(spec)}))
		require.NoError(t, executor.AppendBytesRows(rows, 3, [][]byte{encodeJSON(status)}))
		return rows.GetResult()
	}
	var sqls []string
	iscp.ExecWithResult = func(_ context.Context, sql string, _ string, _ client.TxnOperator, _ ...executor.StatementOption) (executor.Result, error) {
		sqls = append(sqls, sql)
		if strings.HasPrefix(sql, "SELECT") {
			return pendingJob(), nil
		}
		return executor.Result{}, nil
	}
	ft := catalog.MoIndexFullText2Algo.ToString()
	ivf := catalog.MoIndexIvfFlatAlgo.ToString()
	def := &plan.TableDef{Name: "t", Indexes: []*plan.IndexDef{
		{IndexName: "ft", IndexAlgo: ft, IndexAlgoTableType: catalog.FullText2Index_TblType_Metadata},
		{IndexName: "ft", IndexAlgo: ft, IndexAlgoTableType: catalog.FullText2Index_TblType_Storage},
		{IndexName: "ivf", IndexAlgo: ivf, IndexAlgoTableType: catalog.SystemSI_IVFFLAT_TblType_Metadata},
		{IndexName: "ivf", IndexAlgo: ivf, IndexAlgoTableType: catalog.SystemSI_IVFFLAT_TblType_Centroids},
		{IndexName: "ivf", IndexAlgo: ivf, IndexAlgoTableType: catalog.SystemSI_IVFFLAT_TblType_Entries},
	}}
	renameTable := api.NewRenameTableReq(1, 2, "t", "t_new")
	renameCol := api.NewRenameColumnReq(1, 2, "v", "v2", 1)
	ivfBuild := func(cfg string) string {
		return "SELECT * FROM ivf_create('{\"lists\":\"1\"}', '" + cfg + "') AS f;"
	}
	for _, tc := range []struct {
		name, index, pending string
		reqs                 []*api.AlterTableReq
		initSQL              string
	}{
		{name: "copy alter rebuild, rename table", index: "ft", reqs: []*api.AlterTableReq{renameTable},
			pending: "ALTER TABLE `db`.`t` ALTER REINDEX `ft` FULLTEXT2 FORCE_SYNC",
			initSQL: "ALTER TABLE `db`.`t_new` ALTER REINDEX `ft` FULLTEXT2 FORCE_SYNC"},
		{name: "copy alter rebuild, rename column", index: "ft", reqs: []*api.AlterTableReq{renameCol},
			pending: "ALTER TABLE `db`.`t` ALTER REINDEX `ft` FULLTEXT2 FORCE_SYNC"},
		{name: "ivf restore, rename table", index: "ivf", reqs: []*api.AlterTableReq{renameTable},
			pending: "ALTER TABLE `db`.`t` ALTER REINDEX `ivf` ivfflat FORCE_SYNC",
			initSQL: "ALTER TABLE `db`.`t_new` ALTER REINDEX `ivf` ivfflat FORCE_SYNC"},
		{name: "restore without rebuild, rename table", index: "ft", reqs: []*api.AlterTableReq{renameTable}, pending: "SELECT 1"},
		{name: "ivf create, rename table and column", index: "ivf", reqs: []*api.AlterTableReq{renameCol, renameTable},
			pending: ivfBuild(`{"db":"db","src":"t","pkey":"src.id","part":"v"}`),
			initSQL: ivfBuild(`{"db":"db","part":"v2","pkey":"src.id","src":"t_new"}`)},
		{name: "no rename", index: "ft", reqs: []*api.AlterTableReq{api.NewRemoveColumnReq(1, 2, 1, 1)},
			pending: "ALTER TABLE `db`.`t` ALTER REINDEX `ft` FULLTEXT2 FORCE_SYNC"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sqls, index, pendingSQL = nil, tc.index, tc.pending
			err := (&Scope{}).reseedRenamedPendingInitSQL(c, tc.reqs, def.Indexes, "db", "t", 2)
			require.NoError(t, err)
			if tc.initSQL == "" {
				require.LessOrEqual(t, len(sqls), 1)
				return
			}
			require.Len(t, sqls, 2)
			require.Contains(t, sqls[1], base64.StdEncoding.EncodeToString([]byte(tc.initSQL)))
		})
	}
}

// Renames apply in order: a chain ends at its last name and a swap through a temporary
// name swaps.
func TestInitSQLRenameOf(t *testing.T) {
	col := func(from, to string) *api.AlterTableReq { return api.NewRenameColumnReq(1, 2, from, to, 1) }
	r, renamed := initSQLRenameOf([]*api.AlterTableReq{
		col("a", "tmp"), col("b", "a"), col("tmp", "b"), col("c", "d"), col("d", "e"), col("f", "g"), col("g", "f"),
		api.NewRenameTableReq(1, 2, "t", "t2"),
	}, "db", "t")
	require.True(t, renamed)
	require.Equal(t, compileplugin.InitSQLRename{DbName: "db", OldTable: "t", NewTable: "t2",
		Columns: map[string]string{"a": "b", "b": "a", "c": "e"}}, r)
	_, renamed = initSQLRenameOf([]*api.AlterTableReq{api.NewRemoveColumnReq(1, 2, 1, 1)}, "db", "t")
	require.False(t, renamed)
}
