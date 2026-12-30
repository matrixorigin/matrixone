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

package colexec_test

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/batch"

	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

func TestProjectionSiblingRepeat(t *testing.T) {
	proc := testutil.NewProcess(t, testutil.WithFileService(nil))
	stmt, err := mysql.ParseOne(proc.Ctx, `SELECT SUM(x),SUM(y) FROM (
 SELECT LENGTH(REPEAT(CAST(g.result*0 AS CHAR),4096)) x,
 LENGTH(REPEAT(CAST(g.result*0 AS CHAR),4096)) y
 FROM generate_series(1,8192) g) q`, 1)
	require.NoError(t, err)
	defer stmt.Free()
	built, err := plan2.BuildPlan(plan2.NewMockCompilerContext(true, proc), stmt, false, nil)
	require.NoError(t, err)
	var roots []*plan.Expr
	for _, node := range built.GetQuery().Nodes {
		if len(node.ProjectList) == 2 && node.ProjectList[0].GetF().GetFunc().GetObjName() == "length" {
			require.Nil(t, roots)
			roots = node.ProjectList
		}
	}
	require.Len(t, roots, 2)
	input := batch.NewWithSize(1)
	defer input.Clean(proc.Mp())
	input.Vecs[0] = testutil.MakeInt64Vector([]int64{1}, nil, proc.Mp())
	input.SetRowCount(1)
	for n := 1; n <= 2; n++ {
		p := colexec.Projection{ProjectList: roots[:n]}
		require.NoError(t, p.PrepareProjection(proc))
		defer p.FreeProjection(proc)
		calls := colexec.CountSiblingRepeats(t, p.ProjectExecutors)
		out, err := p.EvalProjection(input, proc)
		require.NoError(t, err)
		for _, v := range out.Vecs {
			require.Equal(t, int64(4096), vector.GetFixedAtNoTypeCheck[int64](v, 0))
		}
		require.Equal(t, 1, *calls)
	}
}
