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
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

// Functional-index creation binds persisted expressions through a
// GeneratedColBinder without display opt-in, so column references stay raw
// and an explicitly authored member-list converter binds over the raw ENUM.
// The default bind path owns this binder exactly as it did before the
// display-label repair: the standalone truth recovery never runs without
// the opt-in, an explicitly authored bare converter stays visible for the
// volatility gate, and the truth-consumer forms keep the pre-existing
// default binding upstream already produced - the original name-based
// display recovery of the default path resolves them to the stored
// reference at bind time, so the gate outcome is unchanged, while the
// functional-index expression screening keeps rejecting those expression
// shapes with its own not-supported diagnostic at the owning consumer.
// The construction mirrors functional_index.go exactly (no
// enableDisplayMySQLSpecialTypes) followed by checkExprForVolatileFunc.
func TestFunctionalIndexDefaultPathKeepsLegacyConverterContract(t *testing.T) {
	proc := testutil.NewProcess(t)
	enumT := planpb.Type{Id: int32(types.T_enum), Enumvalues: "a,b"}
	names := []string{"e"}
	colTypes := []planpb.Type{enumT}

	bindNoOptIn := func(t *testing.T, sql string) *planpb.Expr {
		t.Helper()
		stmt, err := parsers.ParseOne(proc.Ctx, dialect.MYSQL, sql, 1)
		require.NoError(t, err)
		defer stmt.Free()
		ast := stmt.(*tree.Select).Select.(*tree.SelectClause).Exprs[0].Expr
		binder := NewGeneratedColBinder(proc.Ctx, names, colTypes)
		bound, err := binder.BindExpr(ast, 0, true)
		require.NoError(t, err, sql)
		return bound
	}

	// the bare authored converter stays visible: the legacy volatility gate
	// keeps its exact rejection and diagnostic
	bare := bindNoOptIn(t, "select cast_index_to_value('a,b', e)")
	require.ErrorContains(t, checkExprForVolatileFunc(proc.Ctx, bare),
		"expression of generated column cannot refer to a non-deterministic function 'cast_index_to_value'")

	// truth-consumer forms keep the pre-existing default binding: the
	// original name-based display recovery of the default path resolves the
	// converter to the stored reference at bind time exactly as upstream did
	// before the display-label repair, so the gate outcome is unchanged
	for _, sql := range []string{
		"select not cast_index_to_value('a,b', e)",
		"select cast_index_to_value('a,b', e) and 1",
		"select case when cast_index_to_value('a,b', e) then 1 else 0 end",
	} {
		t.Run(sql, func(t *testing.T) {
			bound := bindNoOptIn(t, sql)
			require.NoError(t, checkExprForVolatileFunc(proc.Ctx, bound),
				"the default path result matches the pre-repair binding")
		})
	}

	// a reverse member-list converter nested under NOT stays visible because
	// the default recovery never rewrites its shape: the gate keeps the
	// exact legacy rejection for it
	reverseNested := bindNoOptIn(t, "select not cast_value_to_index('a,b', 'b')")
	require.ErrorContains(t, checkExprForVolatileFunc(proc.Ctx, reverseNested),
		"expression of generated column cannot refer to a non-deterministic function 'cast_value_to_index'")
}
