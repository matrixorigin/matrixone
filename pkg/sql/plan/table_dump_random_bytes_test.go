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

	"github.com/gogo/protobuf/proto"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/stretchr/testify/require"
)

func TestTableDumpRebindsLegacyRandomBytes(t *testing.T) {
	for _, tc := range []struct{ name, declaration string }{
		{"generated", "val varbinary(16) generated always as (random_bytes(16)) stored"},
		{"check", "constraint valid_len check (length(random_bytes(id)) = id)"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			compiler := NewMockCompilerContext(false, newPlanTestProcess(t))
			stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, "create table t(id int primary key, "+tc.declaration+")", 1)
			require.NoError(t, err)
			defer stmt.Free()

			_, err = BuildPlan(compiler, stmt, false, nil)
			require.ErrorContains(t, err, "non-deterministic function")

			proc := compiler.GetProcess()
			originalCtx := proc.Ctx
			proc.Ctx = WithLegacyTableExpressionReplay(originalCtx)
			legacy, err := BuildPlan(tableDumpBindContext{
				CompilerContext: compiler,
				ctx:             WithLegacyTableExpressionReplay(compiler.GetContext()),
				increment:       4,
			}, stmt, false, nil)
			proc.Ctx = originalCtx
			require.NoError(t, err)
			def := legacy.GetDdl().GetCreateTable().GetTableDef()
			require.NotNil(t, def)
			require.ErrorContains(t, checkExprForVolatileFunc(
				WithLegacyTableExpressionReplay(t.Context()), tableDumpExpressions(def)[0].expr,
			), "non-deterministic function 'random_bytes'")
			_, err = AnalyzeTableDumpBindings(compiler, def, def)
			require.NoError(t, err)
			_, _, err = RecoverTableDumpV1Bindings(compiler, def)
			require.NoError(t, err)

			forged := proto.Clone(def).(*planpb.TableDef)
			changed := false
			require.NoError(t, planpb.VisitExprTree(tableDumpExpressions(forged)[0].expr, func(e *planpb.Expr) error {
				if ref := e.GetF().GetFunc(); ref != nil {
					if id, _ := function.DecodeOverloadID(ref.Obj); id == function.RANDOM_BYTES {
						ref.Obj = function.EncodeOverloadID(function.POW, 0)
						changed = true
					}
				}
				return nil
			}))
			require.True(t, changed)
			_, err = AnalyzeTableDumpBindings(compiler, def, forged)
			require.ErrorContains(t, err, "cannot verify bound")
		})
	}
}
