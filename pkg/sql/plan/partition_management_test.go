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

package plan

import (
	"fmt"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

type partitionCountingContext struct {
	CompilerContext
	calls int
}

func (c *partitionCountingContext) GetProcess() *process.Process {
	c.calls++
	return c.CompilerContext.GetProcess()
}

func TestPartitionDDLR2HistoricalBounds(t *testing.T) {
	ctx := NewMockOptimizer(false).CurrentContext()
	def := newTestTableDef(1, []string{"a"}, []types.T{types.T_int32})
	clause := &tree.AlterPartitionDropPartitionClause{PartitionNames: tree.IdentifierList{"tail"}}
	_, err := bindManualPartitionChange(ctx, def, "create table c (a int) partition by range(a) (partition p0 values less than (case when 1=1 then 10 else 9 end), partition tail values less than (maxvalue))", clause)
	require.NoError(t, err)
}

func TestPartitionDDLR2ListDrop(t *testing.T) {
	ctx := &partitionCountingContext{CompilerContext: NewMockOptimizer(false).CurrentContext()}
	def := newTestTableDef(1, []string{"a"}, []types.T{types.T_int32})
	for _, n := range []int{128, 1024, 8192} {
		var sql strings.Builder
		sql.WriteString("create table c (a int) partition by list(a) (")
		for i := 0; i < n; i++ {
			if i > 0 {
				sql.WriteString(",")
			}
			fmt.Fprintf(&sql, "partition p%d values in (%d)", i, i)
		}
		sql.WriteString(")")
		clause := &tree.AlterPartitionDropPartitionClause{PartitionNames: tree.IdentifierList{tree.Identifier(fmt.Sprintf("p%d", n-1))}}
		ctx.calls = 0
		defs, err := bindManualPartitionChange(ctx, def, sql.String(), clause)
		require.NoError(t, err)
		require.Len(t, defs, n-1)
		// Each Eval needs a process. Removing a tail cannot introduce overlaps.
		t.Logf("LIST DROP n=%d process lookups=%d", n, ctx.calls)
		require.Less(t, ctx.calls, n)
	}
}

func TestPartitionDDLR2Copy(t *testing.T) {
	opt := &plan.AlterPartitionOption{AlterType: plan.AlterPartitionType_DropPartitionTables, SourcePartitionIds: []uint64{12, 13}, PartitionDefs: []*plan.PartitionDef{{Def: &plan.Expr{Typ: plan.Type{Id: 5}}}}}
	original := &plan.Plan{Plan: &plan.Plan_Ddl{Ddl: &plan.DataDefinition{DdlType: plan.DataDefinition_ALTER_TABLE, Definition: &plan.DataDefinition_AlterTable{AlterTable: &plan.AlterTable{TableDef: &plan.TableDef{}, AlterPartition: opt}}}}}
	copied := DeepCopyPlan(original).GetDdl().GetAlterTable().GetAlterPartition()
	opt.SourcePartitionIds[0] = 99
	opt.PartitionDefs[0].Def.Typ.Id = 9
	require.Equal(t, []uint64{12, 13}, copied.GetSourcePartitionIds())
	require.EqualValues(t, 5, copied.PartitionDefs[0].Def.Typ.Id)
}
