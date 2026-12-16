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

package frontend

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	planPb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
)

func TestProtoM01ResultColumnFlagsMatrix(t *testing.T) {
	tableDef := &planPb.TableDef{
		Name: "m01_t",
		Pkey: &planPb.PrimaryKeyDef{Names: []string{"id"}},
		Cols: []*planPb.ColDef{
			{
				Name:    "id",
				Primary: true,
				Default: &planPb.Default{NullAbility: false},
				Typ:     planPb.Type{Id: int32(types.T_int32), NotNullable: true, AutoIncr: true},
			},
			{
				Name:    "uk",
				Default: &planPb.Default{NullAbility: true},
				Typ:     planPb.Type{Id: int32(types.T_int32)},
			},
			{
				Name:    "nn",
				Default: &planPb.Default{NullAbility: false},
				Typ:     planPb.Type{Id: int32(types.T_int32)},
			},
			{
				Name:    "opt",
				Default: &planPb.Default{NullAbility: true},
				Typ:     planPb.Type{Id: int32(types.T_int32)},
			},
		},
		Indexes: []*planPb.IndexDef{
			{IndexName: "uk_m01", Parts: []string{"uk"}, Unique: true},
		},
	}

	projects := make([]*planPb.Expr, len(tableDef.Cols))
	for i, col := range tableDef.Cols {
		projects[i] = &planPb.Expr{
			Typ: col.Typ,
			Expr: &planPb.Expr_Col{Col: &planPb.ColRef{
				ColPos:  int32(i),
				Name:    "m01_t." + col.Name,
				TblName: "m01_t",
			}},
		}
	}

	query := &planPb.Query{
		StmtType: planPb.Query_SELECT,
		Steps:    []int32{0},
		Nodes: []*planPb.Node{
			{NodeId: 0, NodeType: planPb.Node_TABLE_SCAN, TableDef: tableDef, ProjectList: projects},
		},
		Headings: []string{"id", "uk", "nn", "opt"},
	}
	cols := plan2.GetResultColumnsFromPlan(&planPb.Plan{Plan: &planPb.Plan_Query{Query: query}})
	require.Len(t, cols, 4)

	const flagMask = uint16(defines.NOT_NULL_FLAG | defines.PRI_KEY_FLAG | defines.UNIQUE_KEY_FLAG | defines.MULTIPLE_KEY_FLAG | defines.AUTO_INCREMENT_FLAG)
	want := []uint16{515, 4, 1, 0}
	for i, col := range cols {
		mc, err := resultMysqlColumn(context.Background(), col, query, i)
		require.NoError(t, err)
		require.Equal(t, want[i], mc.Flag()&flagMask, "col %d (%s)", i, col.Name)
	}
}

func TestColDef2MysqlColumnConstraintFlags(t *testing.T) {
	for _, tc := range []struct {
		name string
		col  *planPb.ColDef
		want uint16
	}{
		{
			name: "primary and auto increment",
			col: &planPb.ColDef{
				Name: "id",
				Typ: planPb.Type{
					Id:          int32(types.T_int32),
					NotNullable: true,
					AutoIncr:    true,
				},
				NotNull: true,
				Primary: true,
			},
			want: uint16(defines.NOT_NULL_FLAG | defines.PRI_KEY_FLAG | defines.AUTO_INCREMENT_FLAG),
		},
		{
			name: "unique",
			col: &planPb.ColDef{
				Name:    "uk",
				Typ:     planPb.Type{Id: int32(types.T_int32), NotNullable: true},
				NotNull: true,
				Unique:  true,
			},
			want: uint16(defines.NOT_NULL_FLAG | defines.UNIQUE_KEY_FLAG),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			col, err := colDef2MysqlColumn(context.Background(), tc.col)
			require.NoError(t, err)
			require.Equal(t, tc.want, col.Flag())

			protocol := &MysqlProtocolImpl{io: NewIOPackage(true)}
			packet := protocol.makeColumnDefinition41Payload(col, int(COM_QUERY))
			pos := HeaderOffset
			for range 6 {
				_, next, ok := protocol.readStringLenEnc(packet, pos)
				require.True(t, ok)
				pos = next
			}
			_, pos, ok := protocol.io.ReadUint8(packet, pos)
			require.True(t, ok)
			flagsPos := pos + 2 + 4 + 1
			packetFlags, _, ok := protocol.io.ReadUint16(packet, flagsPos)
			require.True(t, ok)
			require.Equal(t, tc.want, packetFlags)
		})
	}
}
