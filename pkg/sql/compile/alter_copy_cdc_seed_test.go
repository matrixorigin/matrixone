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

// An ALTER that renames the table or its columns changes the vars of a pending job's
// InitSQL template; the statements stay as they are, and other ALTERs and InitSQLs that
// are not templates are unchanged.
func TestRenamePendingInitSQL(t *testing.T) {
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
	var pendingSQL string
	pendingJob := func() executor.Result {
		spec, err := iscp.MarshalJobSpec(&iscp.JobSpec{ConsumerInfo: iscp.ConsumerInfo{
			IndexName: "ix", InitSQL: base64.StdEncoding.EncodeToString([]byte(pendingSQL)),
		}})
		require.NoError(t, err)
		status, err := iscp.MarshalJobStatus(&iscp.JobStatus{Stage: iscp.JobStage_Init})
		require.NoError(t, err)
		rows := executor.NewMemResult([]types.Type{
			types.T_varchar.ToType(), types.T_uint64.ToType(), types.T_json.ToType(), types.T_json.ToType(),
		}, proc.Mp())
		rows.NewBatchWithRowCount(1)
		require.NoError(t, executor.AppendStringRows(rows, 0, []string{"index_ix"}))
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
	template := func(table, part string) string {
		tmpl := compileplugin.NewInitSQLTemplate("db", table, "ix")
		tmpl.SetColumn("pk", "id")
		tmpl.SetColumn("part", part)
		tmpl.SQL = []string{"SELECT {{ident .columns.part}} FROM {{qident .db .table}}"}
		payload, err := tmpl.Encode()
		require.NoError(t, err)
		return payload
	}
	renameTable := api.NewRenameTableReq(1, 2, "t", "t_new")
	renameCol := api.NewRenameColumnReq(1, 2, "v", "v2", 1)
	for _, tc := range []struct {
		name, pending string
		reqs          []*api.AlterTableReq
		initSQL       string
	}{
		{name: "rename table", reqs: []*api.AlterTableReq{renameTable},
			pending: template("t", "v"), initSQL: template("t_new", "v")},
		{name: "rename column", reqs: []*api.AlterTableReq{renameCol},
			pending: template("t", "v"), initSQL: template("t", "v2")},
		{name: "rename column and table", reqs: []*api.AlterTableReq{renameCol, renameTable},
			pending: template("t", "v"), initSQL: template("t_new", "v2")},
		{name: "not a template", reqs: []*api.AlterTableReq{renameTable},
			pending: "ALTER TABLE `db`.`t` ALTER REINDEX `ix` FULLTEXT2 FORCE_SYNC"},
		{name: "no rename", reqs: []*api.AlterTableReq{api.NewRemoveColumnReq(1, 2, 1, 1)},
			pending: template("t", "v")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sqls, pendingSQL = nil, tc.pending
			require.NoError(t, (&Scope{}).renamePendingInitSQL(c, tc.reqs, "db", "t", 2))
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
