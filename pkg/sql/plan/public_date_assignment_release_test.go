// Copyright 2027 Matrix Origin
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
	"encoding/hex"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/stretchr/testify/require"
)

func TestPublicDateCastReplayReleasedAssignmentTargets(t *testing.T) {
	// Real att_default bytes from stock v4.2.9, with CAST('990101' AS DATE)
	// assigned to each listed destination. The release wrote NULL.
	for _, tc := range []struct{ typ, payload string }{
		{"datetime", "0A0A0A04083410011202080112182863617374282739393031303127206173206461746529291801"},
		{"int", "0A170A1108161001202028FFFFFFFFFFFFFFFFFF011202080112182863617374282739393031303127206173206461746529291801"},
		{"char(20)", "0A0C0A06083C100120141202080112182863617374282739393031303127206173206461746529291801"},
	} {
		t.Run(tc.typ, func(t *testing.T) {
			compiler := newTestCompiler(t, false)
			table := tableDumpDDLCreate(t, compiler, "create table t (id int primary key, d "+tc.typ+" default (cast('990101' as date)))")
			col := table.Cols[1]
			data, err := hex.DecodeString(tc.payload)
			require.NoError(t, err)
			var released plan.Default
			require.NoError(t, released.Unmarshal(data))
			require.True(t, released.NullAbility)
			require.True(t, isGeneratedExpressionDefault(&released))
			require.Equal(t, col.Typ.Id, released.Expr.Typ.Id)
			require.NotNil(t, released.Expr.GetLit())
			require.True(t, released.Expr.GetLit().Isnull)
			col.Default = &released
			requirePublicDateReplayRejection(t, compiler, table, "default for column d")
		})
	}
}
