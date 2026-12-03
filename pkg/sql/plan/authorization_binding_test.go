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

package plan

import (
	"testing"

	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/util/fault"
	"github.com/stretchr/testify/require"
)

func TestBindSelectForAuthorizationPreservesSourcesWithoutOptimizing(t *testing.T) {
	previous := fault.Status()
	t.Cleanup(func() {
		if previous {
			fault.Enable()
		} else {
			fault.Disable()
		}
	})
	proc := testutil.NewProcess(t)
	defer proc.Free()
	for _, test := range []struct {
		sql     string
		sources map[string]bool
	}{
		{"select n_name from tpch.nation where cast(enable_fault_injection() as signed)=0", map[string]bool{"tpch.nation": true}},
		{"select n.n_name from tpch.nation n join tpch.region r on n.n_regionkey=r.r_regionkey where cast(enable_fault_injection() as signed)=0", map[string]bool{"tpch.nation": true, "tpch.region": true}},
		{"select n_name from tpch.nation limit 1 + 1", map[string]bool{"tpch.nation": true}},
		{"select left(n_name, cast(enable_fault_injection() as signed)) from tpch.nation", map[string]bool{"tpch.nation": true}},
		{"select o.o_orderkey, (with x as (select count(*) as c from tpch.lineitem i where i.l_orderkey=o.o_orderkey) select c+cast(enable_fault_injection() as signed) from x) from tpch.orders o", map[string]bool{"tpch.orders": true, "tpch.lineitem": true}},
	} {
		t.Run(test.sql, func(t *testing.T) {
			fault.Disable()
			stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, test.sql, 1)
			require.NoError(t, err)
			defer stmt.Free()
			compiler := NewMockCompilerContext(true, proc)
			compiler.SetContext(t.Context())
			bound, err := BindSelectForAuthorization(compiler, stmt.(*tree.Select))
			require.NoError(t, err)
			require.Same(t, t.Context(), compiler.GetContext(), "binding scope must not escape into subsequent statements")
			require.False(t, fault.Status(), "authorization binding must not execute the predicate")
			sources := make(map[string]bool)
			for _, node := range bound.GetQuery().Nodes {
				if node.NodeType == planpb.Node_TABLE_SCAN && node.ObjRef != nil {
					sources[node.ObjRef.SchemaName+"."+node.ObjRef.ObjName] = true
				}
			}
			require.Equal(t, test.sources, sources)
		})
	}
	t.Run("binding error returns no authorization input", func(t *testing.T) {
		stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, "select missing_column from tpch.nation", 1)
		require.NoError(t, err)
		defer stmt.Free()
		compiler := NewMockCompilerContext(true, proc)
		compiler.SetContext(t.Context())
		bound, err := BindSelectForAuthorization(compiler, stmt.(*tree.Select))
		require.Error(t, err)
		require.Nil(t, bound)
		require.Same(t, t.Context(), compiler.GetContext())
	})
}
