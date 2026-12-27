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
	"slices"
	"testing"

	pb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/stretchr/testify/require"
)

type partitionReplayCompilerContext struct {
	CompilerContext
	indexes []*pb.IndexDef
}

func (c partitionReplayCompilerContext) PartitionIndexOrder() []*pb.IndexDef {
	return c.indexes
}

func TestPartitionDDLR8ReplayIndexOrder(t *testing.T) {
	for _, ddl := range []string{
		"create table t(id int primary key, a int, b int, body varchar(32), key `k-0`(a) comment 'regular', unique key uk(b,id), key mi using master(body))",
		"create table t(id int primary key, a int, b int, v vecf32(3), key `k-0`(a), unique key uk(b,id), key vi using ivfflat(v) lists=2 op_type 'vector_l2_ops')",
	} {
		t.Run(ddl, func(t *testing.T) {
			ctx := NewMockOptimizer(false).CurrentContext()
			build := func(ctx CompilerContext) (*pb.CreateTable, error) {
				stmt, err := mysql.ParseOne(t.Context(), ddl, 1)
				require.NoError(t, err)
				defer stmt.Free()
				pn, err := BuildPlan(ctx, stmt, false)
				if err != nil {
					return nil, err
				}
				return pn.GetDdl().GetCreateTable(), nil
			}
			original, err := build(ctx)
			require.NoError(t, err)
			// Simulate a parent whose INPLACE history produced a different
			// catalog order (including reversing a multi-table index's roles).
			order := slices.Clone(original.TableDef.Indexes)
			slices.Reverse(order)
			for _, index := range order {
				if index.IndexName == "uk" {
					index.IndexName = "UK"
				}
			}
			replay := partitionReplayCompilerContext{CompilerContext: ctx, indexes: order}
			child, err := build(replay)
			require.NoError(t, err)
			require.Len(t, child.TableDef.Indexes, len(order))
			require.Len(t, child.IndexTables, len(order))
			for i, index := range child.TableDef.Indexes {
				want := order[i]
				require.Equal(t, want.IndexName, index.IndexName)
				require.Equal(t, want.IndexAlgo, index.IndexAlgo)
				require.Equal(t, want.IndexAlgoTableType, index.IndexAlgoTableType)
				require.Equal(t, want.Unique, index.Unique)
				require.Equal(t, want.Parts, index.Parts)
				require.Equal(t, want.Comment, index.Comment)
				require.Equal(t, want.IndexAlgoParams, index.IndexAlgoParams)
				require.Equal(t, want.Visible, index.Visible)
				require.Equal(t, index.IndexTableName, child.IndexTables[i].Name)
				require.NotEqual(t, want.IndexTableName, index.IndexTableName)
			}

			// A missing required logical index must not silently consume an
			// unrelated physical backing table in its ordinal position.
			bad := slices.Clone(order)
			bad[0] = DeepCopyIndexDef(bad[0])
			bad[0].IndexName = "missing"
			_, err = build(partitionReplayCompilerContext{CompilerContext: ctx, indexes: bad})
			require.ErrorContains(t, err, "missing or incompatible partition index")
		})
	}
}
