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

	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/stretchr/testify/require"
)

func TestAlterCopyAddConstraints(t *testing.T) {
	for _, clauses := range []string{
		"add column x int, add column y int, add unique index uq(x,y), add constraint fk foreign key(x,y) references parent(a,b)",
		"add constraint fk foreign key(x,y) references parent(a,b), add unique index uq(x,y), add column x int, add column y int",
	} {
		t.Run(clauses, func(t *testing.T) {
			mock := NewMockOptimizer(false)
			registerCreateTableWithIndexesForTest(t, mock, "create table parent(a int,b int,primary key(a,b))", 8100)
			registerCreateTableWithIndexesForTest(t, mock, "create table child(id int primary key,v int,key old_v(v))", 8200)
			p, err := buildSingleStmt(mock, t, "alter table tpch.child algorithm=copy, "+clauses)
			require.NoError(t, err)
			alter := p.GetDdl().GetAlterTable()
			require.Equal(t, plan.AlterTable_COPY, alter.AlgorithmType)
			require.Len(t, alter.CopyTableDef.Fkeys, 1)
			fk := alter.CopyTableDef.Fkeys[0]
			require.NotEqual(t, fk.Cols[0], fk.Cols[1])
			require.Equal(t, uint64(8100), fk.ForeignTbl)
			require.Len(t, alter.CopyTableDef.Indexes, 2)
			require.True(t, alter.Options.SkipIndexesCopy["old_v"])
			require.False(t, alter.Options.SkipIndexesCopy["uq"])
			require.False(t, alter.Options.SkipUniqueIdxDedup["uq"])
			require.Contains(t, alter.CreateTmpTableSql, "FOREIGN KEY (`x`,`y`)")
			require.Len(t, alter.DetectSqls, 1)
			require.Len(t, alter.UpdateFkSqls, 1)
		})
	}
	t.Run("invalid definitions", func(t *testing.T) {
		mock := NewMockOptimizer(false)
		registerCreateTableWithIndexesForTest(t, mock, "create table child(id int primary key,v int,key old_v(v))", 8200)
		for _, clause := range []string{
			"add column x int, add index old_v(x)",
			"add column x int, add index ix(missing)",
			"add constraint fk foreign key(id,v) references child(id), add column x int",
			"add column x int, add index `PRIMARY`(x)",
		} {
			_, err := buildSingleStmt(mock, t, "alter table tpch.child algorithm=copy, "+clause)
			require.Error(t, err, clause)
		}
	})
	t.Run("self reference to new unique", func(t *testing.T) {
		mock := NewMockOptimizer(false)
		registerCreateTableWithIndexesForTest(t, mock, "create table child(id int primary key,v int)", 8200)
		p, err := buildSingleStmt(mock, t, "alter table tpch.child add constraint sfk foreign key(x) references child(v), add column x int, add unique index uk(v)")
		require.NoError(t, err)
		alter := p.GetDdl().GetAlterTable()
		require.Len(t, alter.CopyTableDef.Fkeys, 1)
		require.Zero(t, alter.CopyTableDef.Fkeys[0].ForeignTbl)
		require.Contains(t, alter.CreateTmpTableSql, "REFERENCES `"+alter.CopyTableDef.Name+"`")
		require.False(t, alter.Options.SkipUniqueIdxDedup["uk"])
	})

}
