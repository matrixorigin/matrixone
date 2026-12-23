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

package plan

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/stretchr/testify/require"
)

// An ENUM operand of /, DIV and ~ is its member number, whatever the other
// operand is.
func TestEnumDivisionAndTildeReadTheNumber(t *testing.T) {
	enum := planpb.Type{Id: int32(types.T_enum), Enumvalues: "1,9"}
	others := map[string]planpb.Type{
		"enum":    enum,
		"tinyint": {Id: int32(types.T_int8)}, "int": {Id: int32(types.T_int32)}, "bigint": {Id: int32(types.T_int64)},
		"utinyint": {Id: int32(types.T_uint8)}, "uint": {Id: int32(types.T_uint32)}, "ubigint": {Id: int32(types.T_uint64)},
		"decimal64":  {Id: int32(types.T_decimal64), Width: 10, Scale: 2},
		"decimal128": {Id: int32(types.T_decimal128), Width: 30, Scale: 4},
		"decimal256": {Id: int32(types.T_decimal256), Width: 60, Scale: 4},
		"float":      {Id: int32(types.T_float32)}, "double": {Id: int32(types.T_float64)},
		"varchar": {Id: int32(types.T_varchar), Width: 20}, "text": {Id: int32(types.T_text)},
		"bit": {Id: int32(types.T_bit), Width: 8}, "bool": {Id: int32(types.T_bool)}, "year": {Id: int32(types.T_year)},
		"date": {Id: int32(types.T_date)}, "json": {Id: int32(types.T_json)},
	}
	bind := func(t *testing.T, other planpb.Type, expr string) (*planpb.Expr, error) {
		mock := NewMockOptimizer(false, newPlanTestProcess(t))
		cols := mock.ctxt.tables["nation"].Cols
		cols[1].Typ, cols[3].Typ = enum, other
		pl, err := runOneExprStmt(mock, t, "select "+expr+" from nation")
		if err != nil {
			return nil, err
		}
		return pl.GetQuery().Nodes[1].ProjectList[0], nil
	}
	want := map[string]types.T{
		"n_name / n_comment": types.T_float64, "n_comment / n_name": types.T_float64,
		"n_name div n_comment": types.T_int64, "n_comment div n_name": types.T_int64,
	}
	for name, other := range others {
		for expr, oid := range want {
			if name == "bit" && expr == "n_comment div n_name" {
				oid = types.T_uint64 // BIT DIV anything is unsigned
			}
			t.Run(name+"/"+expr, func(t *testing.T) {
				got, err := bind(t, other, expr)
				require.NoError(t, err)
				require.Equal(t, oid, types.T(got.Typ.Id))
				require.False(t, containsEnumOrSetDisplayValue(got))
			})
		}
	}
	for expr, oid := range map[string]types.T{
		"~n_name": types.T_uint64, "n_name / 2": types.T_float64, "2 / n_name": types.T_float64,
		"n_name / 2.5": types.T_float64, "n_name / '2'": types.T_float64, "n_name / (n_name + 1)": types.T_float64,
		"n_name div 2": types.T_int64, "2 div n_name": types.T_int64, "n_name div 2.5": types.T_int64,
		"n_name div null": types.T_int64,
	} {
		got, err := bind(t, enum, expr)
		require.NoError(t, err, expr)
		require.Equal(t, oid, types.T(got.Typ.Id), expr)
		require.False(t, containsEnumOrSetDisplayValue(got), expr)
	}
}
