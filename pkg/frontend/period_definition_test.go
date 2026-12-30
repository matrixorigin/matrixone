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
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/stretchr/testify/require"
)

func TestPeriodR2RoutineAuthoringAndClone(t *testing.T) {
	const marker = "{mo_sql_udf_numeric_period_v1}\n"
	for _, tc := range []struct {
		sql    string
		marked bool
	}{
		{"select PeRiOd_AdD($1, 1)", true},
		{"/*! period_diff($1, 200001) */", true},
		{"other_fn(period_add($1, 1))", true},
		{"select 'period_add($1, 1)'", false},
		{"/* period_diff() */ other_fn($1)", false},
		{"select 1; select period_diff($1, 1)", false},
	} {
		raw := encodeSQLUdfDefinitionBody(tc.sql, "")
		require.Equal(t, tc.marked, strings.HasPrefix(raw, marker), tc.sql)
		body, _ := function.DecodeSQLUdfBody(raw)
		require.Equal(t, tc.sql, body)
	}
	const sql = "select period_add($1,1) + power(n,2) + cast(X'41' as decimal(6,4)) from src.t"
	for _, raw := range []string{function.EncodeSQLRadixBody(function.EncodeSQLUdfBody(sql), true), encodeSQLUdfDefinitionBody(sql, "")} {
		cloned, err := rewriteCloneSQLFunctionBody(t.Context(), raw, "", "src", "dst", 1)
		require.NoError(t, err)
		text, power, radix := function.DecodeSQLUdfBodyWithRadix(cloned)
		require.True(t, power && radix)
		require.Contains(t, text, "dst")
		require.NotContains(t, text, "src")
		require.Equal(t, strings.TrimSuffix(raw, sql), strings.TrimSuffix(cloned, text))
	}
}
