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

package plan

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/stretchr/testify/require"
)

func TestRenameIndexPlan(t *testing.T) {
	const prefix = "alter table constraint_test.single_idx_t "
	for _, tc := range []struct {
		clause string
		code   uint16
	}{
		{"rename key missing to dst", moerr.ErrKeyDoesNotExist},
		{"rename key `PRIMARY` to dst", moerr.ErrWrongNameForIndex},
		{"rename index idx_val to `Primary`", moerr.ErrWrongNameForIndex},
		{"add index another(id), rename key idx_val to ANOTHER", moerr.ErrDuplicateKey},
		{"rename index idx_val to b, rename index idx_val to c", moerr.ErrKeyDoesNotExist},
		{"drop index idx_val, rename key idx_val to b", moerr.ErrKeyDoesNotExist},
		{"rename key idx_val to b, add index B(id)", moerr.ErrDuplicateKey},
		{"algorithm=copy, rename key missing to dst", moerr.ErrKeyDoesNotExist},
		{"rename key idx_val to b, rename index b to c, alter index C invisible, drop index c", 0},
		{"rename key idx_val to b, add index idx_val(id), rename key idx_val to c", 0},
		{"add index other_idx(id), rename key other_idx to c, algorithm=inplace, lock=none", 0},
		{"rename key idx_val to idx_val, rename index IDX_VAL to IDX_VAL", 0},
		{"rename key idx_val to `odd`` name`, rename column val to v", 0},
	} {
		t.Run(tc.clause, func(t *testing.T) {
			mock := NewMockOptimizer(false)
			src := mock.ctxt.tables["single_idx_t"]
			before := DeepCopyIndexDef(src.Indexes[0])
			p, err := buildSingleStmt(mock, t, prefix+tc.clause)
			require.Equal(t, before, src.Indexes[0])
			if tc.code != 0 {
				require.True(t, moerr.IsMoErrCode(err, tc.code), "%v", err)
				return
			}
			require.NoError(t, err)
			a := p.GetDdl().GetAlterTable()
			require.Equal(t, plan.AlterTable_INPLACE, a.AlgorithmType)
			clone := DeepCopyPlan(p).GetDdl().GetAlterTable()
			require.Equal(t, a.Actions, clone.Actions)
			for i, action := range a.Actions {
				require.NotSame(t, action, clone.Actions[i])
			}
			data, err := a.Marshal()
			require.NoError(t, err)
			var decoded plan.AlterTable
			require.NoError(t, decoded.Unmarshal(data))
			require.Equal(t, a.String(), decoded.String())
			require.Equal(t, before, a.TableDef.Indexes[0])
			if a.CopyTableDef != nil {
				require.Contains(t, a.CopyTableDef.Createsql, "`odd`` name`")
			}
		})
	}
	for _, clause := range []string{"algorithm=copy, rename index idx_val to renamed", "add column x int, rename key IDX_VAL to renamed"} {
		t.Run(clause, func(t *testing.T) {
			p, err := buildSingleStmt(NewMockOptimizer(false), t, prefix+clause)
			require.NoError(t, err)
			a := p.GetDdl().GetAlterTable()
			require.Equal(t, plan.AlterTable_COPY, a.AlgorithmType)
			require.Equal(t, "idx_val", a.TableDef.Indexes[0].IndexName)
			require.Equal(t, "renamed", a.CopyTableDef.Indexes[0].IndexName)
			require.Contains(t, a.CreateTmpTableSql, "`renamed`")
			require.False(t, a.Options.SkipIndexesCopy["renamed"])
		})
	}
}
