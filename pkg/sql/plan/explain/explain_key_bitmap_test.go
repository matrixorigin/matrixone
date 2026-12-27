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

package explain

import (
	"context"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/stretchr/testify/require"
)

func TestExplainJoinKeyBitmap(t *testing.T) {
	q := &plan.Query{Steps: []int32{0}, Nodes: []*plan.Node{{NodeType: plan.Node_TABLE_SCAN, Stats: &plan.Stats{HashmapStats: &plan.HashMapStats{}},
		ObjRef: &plan.ObjectRef{SchemaName: "db", ObjName: "t"}, ProjectList: []*plan.Expr{{Expr: &plan.Expr_Col{Col: &plan.ColRef{Name: "a"}}}}, TableDef: &plan.TableDef{Name: "t", Cols: []*plan.ColDef{{Name: "a"}, {Name: "b"}}}}},
		LocalRuntimeFilterDomains: []*plan.LocalRuntimeFilterDomain{
			{Targets: []*plan.LocalRuntimeFilterTarget{{ColumnName: "a"}}, KeyBitmap: true},
			{Targets: []*plan.LocalRuntimeFilterTarget{{ColumnName: "b"}}},
		}}
	for _, verbose := range []bool{true, false} {
		buffer := NewExplainDataBuffer()
		options := NewExplainDefaultOptions()
		options.Verbose = verbose
		require.NoError(t, NewExplainQueryImpl(q).ExplainPlan(context.Background(), buffer, options))
		text := strings.Join(buffer.Lines, "\n")
		require.Equal(t, verbose, strings.Contains(text, "Join Key Bitmap: a"), text)
		require.NotContains(t, text, "a, b")
	}
}
