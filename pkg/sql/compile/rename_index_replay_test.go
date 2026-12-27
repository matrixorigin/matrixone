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
	"context"
	"encoding/base64"
	"fmt"
	"testing"

	"github.com/golang/mock/gomock"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/iscp"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/stretchr/testify/require"
)

// The wire tests exercise the live drain. Here the runtime is absent and
// the checkpoint is deliberately inconsistent, before any job is retired.
func TestRenameIndexReplayCheckpoint(t *testing.T) {
	lookup, unregister := iscpLookupJobLogFunc, iscpUnregisterJobFunc
	defer func() { iscpLookupJobLogFunc, iscpUnregisterJobFunc = lookup, unregister }()
	iscpLookupJobLogFunc = func(_ context.Context, _ string, _ client.TxnOperator, job *iscp.JobID) (uint32, uint64, uint64, bool, bool, error) {
		return 0, 42, 7, job.JobName == "index_old", false, nil
	}
	const read = "select job_spec, job_status from mo_catalog.mo_iscp_log where account_id = 0 and table_id = 42 and job_name = 'index_old' and job_id = 7 and drop_at is null"
	encode := func(sql string) string { return base64.StdEncoding.EncodeToString([]byte(sql)) }
	for _, tc := range []struct {
		name, index, init string
	}{
		{"wrong index", "other", ""},
		{"invalid encoding", "old", "%%%"},
		{"wrong table", "old", encode("ALTER TABLE `db`.`other` ALTER REINDEX `old` hnsw FORCE_SYNC")},
		{"wrong binding", "old", encode("ALTER TABLE `db`.`t` ALTER REINDEX `other` hnsw FORCE_SYNC")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			retired := false
			iscpUnregisterJobFunc = func(context.Context, string, client.TxnOperator, *iscp.JobID) (bool, error) {
				retired = true
				return true, nil
			}
			pool := mpool.MustNewZero()
			rows := executor.NewMemResult([]types.Type{types.T_json.ToType(), types.T_json.ToType()}, pool)
			rows.NewBatchWithRowCount(1)
			spec := fmt.Sprintf(`{"IndexName":%q,"InitSQL":%q}`, tc.index, tc.init)
			for i, raw := range []string{spec, `{"Stage":0}`} {
				j, err := types.ParseStringToByteJson(raw)
				require.NoError(t, err)
				data, err := j.Marshal()
				require.NoError(t, err)
				require.NoError(t, executor.AppendBytesRows(rows, i, [][]byte{data}))
			}
			spy := &alterCopyInsertSpyExecutor{results: map[string]executor.Result{read: rows.GetResult()}}
			c := newAlterCopyPrecheckCompile(t, gomock.NewController(t), spy)
			defer c.Release()
			table := &plan.TableDef{TblId: 42, Name: "t", Indexes: []*plan.IndexDef{{IndexName: "old", IndexAlgo: "hnsw", IndexAlgoTableType: catalog.Hnsw_TblType_Metadata}}}
			err := c.renameIndexJob(table, "db", "t", "old", "new")
			require.Error(t, err)
			require.False(t, retired)
			require.Equal(t, []string{read}, spy.executedSQLs)
			require.Zero(t, pool.CurrNB())
		})
	}
}
