// Copyright 2026 Matrix Origin
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
// http://www.apache.org/licenses/LICENSE-2.0
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package plan

import (
	"testing"

	pb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/stretchr/testify/require"
)

func TestGeneratedJSONIndex(t *testing.T) {
	ctx := issue32437Context(t)
	ddl, err := issue32437Build(t, ctx, "create table fi(id int primary key, doc json, other json, uid int as (json_extract(doc,'$.user.id')), index jx(uid))")
	require.NoError(t, err)
	create := ddl.GetDdl().GetCreateTable()
	table := create.TableDef
	for _, def := range append([]*TableDef{table}, create.IndexTables...) {
		ctx.tables[def.Name] = def
		ctx.objects[def.Name] = &ObjectRef{ObjName: def.Name, SchemaName: "tpch"}
	}
	for _, tc := range []struct {
		pred string
		want bool
	}{
		{"json_extract(doc,'$.user.id')=42", true},
		{"42=doc->'$.user.id'", true},
		{"json_extract(doc,'$.user.id')<42", true},
		{"json_extract(doc,'$.user.id') < -42", true},
		{"42>=doc->'$.user.id'", true},
		{"json_extract(doc,'$.user.id')>42", false},
		{"42<=doc->'$.user.id'", false},
		{"json_extract(doc,'$.user.id')<=2147483647", false},
		{"json_extract(doc,'$.user.id')=42e0", false},
		{"json_extract(doc,'$.user.id')='42'", false},
		{"json_extract(doc,'$.user.id')=42 and rand()>0", false},
		{"json_extract(other,'$.user.id')=42", false},
		{"json_extract(doc,'$.other.id')=42", false},
		{"json_extract(doc,'$.user.id')=42.5", false},
		{"json_extract(doc,'$.user.id')=2147483648", false},
		{"doc->>'$.user.id'='42'", false},
	} {
		t.Run(tc.pred, func(t *testing.T) {
			qp, err := issue32437Build(t, ctx, "select id from fi where "+tc.pred)
			require.NoError(t, err)
			var index, residual bool
			for _, n := range qp.GetQuery().Nodes {
				if n.NodeType != pb.Node_TABLE_SCAN || n.TableDef == nil {
					continue
				}
				if n.TableDef.Name == table.Indexes[0].IndexTableName && len(n.FilterList) > 0 {
					index = true
				}
				if n.TableDef.Name == table.Name {
					for _, filter := range n.FilterList {
						residual = residual || findExprFunctionExpr(filter, "json_extract") != nil
					}
				}
			}
			require.True(t, residual, "the base row must still pass the original JSON predicate")
			require.Equal(t, tc.want, index)
		})
	}
}
