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

package compile

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/golang/mock/gomock"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	executortest "github.com/matrixorigin/matrixone/pkg/util/executor/test"
	"github.com/stretchr/testify/require"
)

func TestUpdatePubTableListQuotesCatalogKeys(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	c := NewCompile("test", "", "", "", "", nil, proc, nil, false, nil, time.Now())
	defer c.Release()
	c.pn = &planpb.Plan{}

	internal := executortest.NewMockSQLExecutor(gomock.NewController(t))
	rt := moruntime.ServiceRuntime(proc.GetService())
	previous, hadPrevious := rt.GetGlobalVariables(moruntime.InternalSQLExecutor)
	rt.SetGlobalVariables(moruntime.InternalSQLExecutor, internal)
	defer func() {
		if hadPrevious {
			rt.SetGlobalVariables(moruntime.InternalSQLExecutor, previous)
		} else {
			rt.CompareAndDeleteGlobalVariables(moruntime.InternalSQLExecutor, internal)
		}
	}()

	expect := func(want string, row ...string) *gomock.Call {
		return internal.EXPECT().Exec(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
			func(_ context.Context, sql string, _ executor.Options) (executor.Result, error) {
				require.Equal(t, want, strings.Join(strings.Fields(sql), " "))
				if len(row) == 0 {
					return executor.Result{}, nil
				}
				b := batch.NewWithSize(len(row))
				for i, val := range row {
					v, err := vector.NewConstBytes(types.T_varchar.ToType(), []byte(val), 1, proc.Mp())
					if err != nil {
						b.Clean(proc.Mp())
						return executor.Result{}, err
					}
					b.Vecs[i] = v
				}
				b.SetRowCount(1)
				return executor.Result{Mp: proc.Mp(), Batches: []*batch.Batch{b}}, nil
			})
	}
	gomock.InOrder(
		expect("SELECT account_name FROM mo_catalog.mo_account WHERE account_id = 29", "pub'owner"),
		expect(`SELECT pub_name, table_list FROM mo_catalog.mo_pubs WHERE account_id = 29 AND database_name = 'source\\db' `+
			`AND scope_kind = 0 AND query_definition IS NULL AND table_list <> '' AND table_list <> '*'`,
			`pv\drop`, "gone,owner's_view"),
		expect(`UPDATE mo_catalog.mo_pubs SET table_list='owner''s_view' WHERE account_id = 29 AND pub_name = 'pv\\drop'`),
		expect(`UPDATE mo_catalog.mo_subs SET pub_tables='owner''s_view' WHERE pub_account_name = 'pub''owner' AND pub_name = 'pv\\drop'`),
	)
	require.NoError(t, updatePubTableList(defines.AttachAccountId(proc.Ctx, 29), c, `source\db`, "gone"))
}
