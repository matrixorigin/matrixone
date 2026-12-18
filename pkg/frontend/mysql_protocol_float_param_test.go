// Copyright 2021 Matrix Origin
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
	"encoding/binary"
	"fmt"
	"math"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	sqlplan "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

// The packet starts after the statement ID. The two parameters are non-NULL.
func binaryFloatParamPacket(typ defines.MysqlType, payload []byte, newTypes, floatFirst bool) []byte {
	packet := []byte{0, 1, 0, 0, 0, 0, 0}
	integerType := byte(defines.MYSQL_TYPE_LONG)
	floatType := byte(typ)
	if newTypes {
		packet[6] = 1
		if floatFirst {
			packet = append(packet, floatType, 0, integerType, 0)
		} else {
			packet = append(packet, integerType, 0, floatType, 0)
		}
	}
	integer := binary.LittleEndian.AppendUint32(nil, 7)
	if floatFirst {
		return append(append(packet, payload...), integer...)
	}
	return append(append(packet, integer...), payload...)
}

func binaryFloatParamPayload(typ defines.MysqlType, value float64) []byte {
	if typ == defines.MYSQL_TYPE_FLOAT {
		return binary.LittleEndian.AppendUint32(nil, math.Float32bits(float32(value)))
	}
	return binary.LittleEndian.AppendUint64(nil, math.Float64bits(value))
}

func TestBinaryExecuteSelectAcceptsNonFiniteFloatParams(t *testing.T) {
	for _, wireType := range []struct {
		name string
		typ  defines.MysqlType
	}{
		{"float", defines.MYSQL_TYPE_FLOAT},
		{"double", defines.MYSQL_TYPE_DOUBLE},
	} {
		t.Run(wireType.name, func(t *testing.T) {
			protocol, proc, stmt := newBinaryPrepareProtocolTestCase(t, "select ?, ?")
			defer stmt.Close()

			for i, tc := range []struct {
				value float64
				want  string
			}{
				{math.Inf(1), "+Inf"},
				{math.Inf(-1), "-Inf"},
				{math.NaN(), "NaN"},
				{-1.5, "-1.5"},
			} {
				payload := binaryFloatParamPayload(wireType.typ, tc.value)
				packet := binaryFloatParamPacket(wireType.typ, payload, i == 0, false)
				require.NoError(t, protocol.ParseExecuteData(t.Context(), proc, stmt, packet, 0))
				require.Equal(t, "7", stmt.params.GetStringAt(0))
				require.Equal(t, tc.want, stmt.params.GetStringAt(1))
				stmt.clearBinaryParamState(proc)
			}
		})
	}
}

func TestBinaryValuesNonFiniteFloatParams(t *testing.T) {
	ctx := t.Context()
	protocol, proc, selectStmt := newBinaryPrepareProtocolTestCase(t, "select ?, ?")
	defer selectStmt.Close()
	compiler := &preparedScalarVectorContext{
		MockCompilerContext: sqlplan.NewMockCompilerContext(true),
		tables: map[string]*plan.TableDef{"t": {
			Name: "t", TblId: 901,
			Cols: []*plan.ColDef{
				{Name: "id", Typ: plan.Type{Id: int32(types.T_int64), NotNullable: true}},
				{Name: "f", Typ: plan.Type{Id: int32(types.T_float32)}, Default: &plan.Default{NullAbility: true}},
				{Name: "d", Typ: plan.Type{Id: int32(types.T_float64)}, Default: &plan.Default{NullAbility: true}},
				{Name: "s", Typ: plan.Type{Id: int32(types.T_varchar), Width: 64}, Default: &plan.Default{NullAbility: true}},
				{Name: catalog.Row_ID, Typ: plan.Type{Id: int32(types.T_Rowid)}, Hidden: true},
			},
			Pkey:          &plan.PrimaryKeyDef{PkeyColName: "id", Names: []string{"id"}},
			Name2ColIndex: map[string]int32{"id": 0, "f": 1, "d": 2, "s": 3, catalog.Row_ID: 4},
		}},
	}
	compiler.SetContext(ctx)
	compiler.GetProcessFunc = func() *process.Process { return proc }
	for _, tc := range []struct {
		name, sql             string
		floatFirst, wantError bool
	}{
		{"insert float", "insert into t (id, f) values (?, (?))", false, true},
		{"insert double", "insert into t (id, d) values (6, 1.5), (?, ?)", false, true},
		{"replace float", "replace into t (id, f) values (?, ?)", false, true},
		{"replace double", "replace into t (d, id) values (?, ?)", true, true},
		{"insert varchar", "insert into t (id, s) values (?, ?)", false, false},
		{"replace varchar", "replace into t (id, s) values (?, ?)", false, false},
		{"select", "select ?, ?", false, false},
		{"predicate", "select id from t where id > ? and d < ?", false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stmt, err := mysql.ParseOne(ctx, tc.sql, 1)
			require.NoError(t, err)
			defer stmt.Free()
			prepare := tree.NewPrepareString("p", tc.sql)
			defer prepare.Free()
			prepared, err := sqlplan.BuildPlan(compiler, prepare, false)
			require.NoError(t, err)
			query := prepared.GetDcl().GetPrepare().GetPlan().GetQuery()
			require.NotNil(t, query)
			binaryStmt := &PrepareStmt{PreparePlan: prepared}
			defer binaryStmt.Close()
			for _, input := range []struct {
				name, text string
				value      float64
			}{
				{"positive infinity", "INF", math.Inf(1)},
				{"negative infinity", "-INF", math.Inf(-1)},
				{"nan", "NaN", math.NaN()},
				{"finite", "-1.5", -1.5},
			} {
				for _, wire := range []struct {
					name    string
					typ     defines.MysqlType
					payload []byte
				}{
					{"pdo text", defines.MYSQL_TYPE_VAR_STRING, append([]byte{byte(len(input.text))}, input.text...)},
					{"binary float", defines.MYSQL_TYPE_FLOAT, binaryFloatParamPayload(defines.MYSQL_TYPE_FLOAT, input.value)},
					{"binary double", defines.MYSQL_TYPE_DOUBLE, binaryFloatParamPayload(defines.MYSQL_TYPE_DOUBLE, input.value)},
				} {
					t.Run(wire.name+"/"+input.name, func(t *testing.T) {
						packet := binaryFloatParamPacket(wire.typ, wire.payload, true, tc.floatFirst)
						require.NoError(t, protocol.ParseExecuteData(ctx, proc, binaryStmt, packet, 0))
						defer binaryStmt.clearBinaryParamState(proc)
						err := validateNonFiniteBinaryValuesParams(ctx, stmt, query, binaryStmt.params)
						if tc.wantError && (math.IsInf(input.value, 0) || math.IsNaN(input.value)) {
							require.Error(t, err)
							code, state, _ := RewriteError(err, "")
							require.Equal(t, moerr.WARN_DATA_TRUNCATED, code)
							require.Equal(t, "01000", state)
						} else {
							require.NoError(t, err)
						}
					})
				}
			}
		})
	}

	const rowCount = 500
	for _, tc := range []struct {
		name, columns string
		values, last  []string
		wantError     bool
	}{
		{"string only", "s", []string{"INF"}, []string{"NaN"}, false},
		{"mixed finite doubles", "s, d", []string{"INF", "-1.5"}, []string{"INF", "0"}, false},
		{"mixed last double non-finite", "s, d", []string{"INF", "-1.5"}, []string{"INF", "INF"}, true},
		{"finite doubles", "d", []string{"-1.5"}, []string{"0"}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			params := vector.NewVec(types.T_text.ToType())
			defer params.Free(proc.Mp())
			rows := make([]string, rowCount)
			for i := range rows {
				values := tc.values
				if i == rowCount-1 {
					values = tc.last
				}
				rows[i] = fmt.Sprintf("(%d%s)", i+1, strings.Repeat(", ?", len(values)))
				for _, text := range values {
					require.NoError(t, vector.AppendBytes(params, []byte(text), false, proc.Mp()))
				}
			}
			sql := fmt.Sprintf("insert into t (id, %s) values %s", tc.columns, strings.Join(rows, ","))
			stmt, err := mysql.ParseOne(ctx, sql, 1)
			require.NoError(t, err)
			defer stmt.Free()
			prepare := tree.NewPrepareString("p", sql)
			defer prepare.Free()
			prepared, err := sqlplan.BuildPlan(compiler, prepare, false)
			require.NoError(t, err)
			query := prepared.GetDcl().GetPrepare().GetPlan().GetQuery()
			require.NotNil(t, query)
			if tc.columns == "s" {
				require.Nil(t, binaryValuesFloatParams(query, params.Length()))
			}
			err = validateNonFiniteBinaryValuesParams(ctx, stmt, query, params)
			if tc.wantError {
				require.Error(t, err)
				code, state, _ := RewriteError(err, "")
				require.Equal(t, moerr.WARN_DATA_TRUNCATED, code)
				require.Equal(t, "01000", state)
			} else {
				require.NoError(t, err)
			}
		})
	}
}
