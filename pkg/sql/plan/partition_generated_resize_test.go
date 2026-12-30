// Copyright 2021 - 2022 Matrix Origin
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

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/stretchr/testify/require"
)

func TestQuotePartitionGeneratedReferences(t *testing.T) {
	names := map[string]struct{}{"key": {}, "if": {}, "select": {}}
	require.Equal(t, "`KEY` + if(`key`, 'select', 0) /* key */ + `select` + `key`",
		quotePartitionGeneratedReferences("KEY + if(key, 'select', 0) /* key */ + select + `key`", "", names))
	require.Equal(t, "key_col + 123 + 'key' + `key`",
		quotePartitionGeneratedReferences("key_col + 123 + 'key' + `key`", "", names))
}

func TestRepairPartitionGeneratedOriginsErrors(t *testing.T) {
	typ := plan.Type{Id: int32(types.T_int32)}
	for _, tc := range []struct {
		name, origin string
		pos          int32
		want         string
	}{
		{"invalid reference", "group + 1", 5, "invalid generated column reference"},
		{"unrepairable declaration", "not_a_column +", 0, ""},
		{"candidate still malformed", "group +", 0, ""},
		{"binding failure", "group + unknown_column", 0, ""},
		{"different bound expression", "group + 1", 0, "cannot prove the saved declaration"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := newTestCompiler(t, false)
			def := &plan.TableDef{Name: "t", DbName: "db", Cols: []*plan.ColDef{
				{Name: "group", Typ: typ},
				{Name: "g", Typ: typ, GeneratedCol: &plan.GeneratedCol{
					OriginString: tc.origin, Expr: generatedColumnRefExpr(typ, tc.pos, "group"),
				}},
			}}
			err := repairPartitionGeneratedOrigins(ctx, def)
			require.Error(t, err)
			if tc.want != "" {
				require.ErrorContains(t, err, tc.want)
			}
			require.Equal(t, tc.origin, def.Cols[1].GeneratedCol.OriginString)
		})
	}
}
