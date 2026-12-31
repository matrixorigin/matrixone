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
	"testing"

	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/stretchr/testify/require"
)

func TestAlterCopyAddConstraintsPrecheck(t *testing.T) {
	ctx := plan2.NewMockOptimizer(false).CurrentContext()
	stmts, err := mysql.Parse(t.Context(), "alter table constraint_test.t1 algorithm=copy, add column x int default 5, add index ix(x)", 1)
	require.NoError(t, err)
	defer stmts[0].Free()
	built, err := plan2.BuildPlan(ctx, stmts[0], false)
	require.NoError(t, err)
	alter := built.GetDdl().GetAlterTable()
	effective, err := alterCopyMasterOptions(t.Context(), alter.Options, alter.TableDef, alter.CopyTableDef, nil)
	require.NoError(t, err)
	require.False(t, effective.SkipIndexesCopy["ix"])
	require.False(t, effective.SkipUniqueIdxDedup["ix"])
	require.Contains(t, alter.CreateTmpTableSql, "`ix`")
	// The ordinary COPY INSERT omits a new column so its declared default
	// is evaluated before maintenance of the newly materialized index.
	require.NotContains(t, alter.InsertTmpDataSql, "`x`")
	require.Equal(t, "5", plan2.FindColumn(alter.CopyTableDef.Cols, "x").Default.GetOriginString())
}
