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
	"math"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	sqlplan "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

func TestBinaryExecuteRejectsNonFiniteFloatParams(t *testing.T) {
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
			execute := func(value float64, newTypes bool) error {
				packet := []byte{0, 1, 0, 0, 0, 0, 0}
				if newTypes {
					packet[6] = 1
					packet = append(packet, byte(defines.MYSQL_TYPE_LONG), 0, byte(wireType.typ), 0)
				}
				packet = binary.LittleEndian.AppendUint32(packet, 3)
				if wireType.typ == defines.MYSQL_TYPE_FLOAT {
					packet = binary.LittleEndian.AppendUint32(packet, math.Float32bits(float32(value)))
				} else {
					packet = binary.LittleEndian.AppendUint64(packet, math.Float64bits(value))
				}
				return protocol.ParseExecuteData(t.Context(), proc, stmt, packet, 0)
			}

			for i, value := range []float64{math.Inf(1), math.Inf(-1), math.NaN()} {
				code, state, _ := RewriteError(execute(value, i == 0), "")
				require.Equal(t, moerr.WARN_DATA_TRUNCATED, code, "value %v", value)
				require.Equal(t, "01000", state)
				stmt.clearBinaryParamState(proc)
			}
			require.NoError(t, execute(-1.5, false))
			require.Equal(t, "3", stmt.params.GetStringAt(0))
			require.Equal(t, "-1.5", stmt.params.GetStringAt(1))
		})
	}
}

func TestBinaryInsertNonFiniteTextParams(t *testing.T) {
	ctx := t.Context()
	proc := testutil.NewProcess(t)
	params := vector.NewVec(types.T_text.ToType())
	defer params.Free(proc.Mp())
	require.NoError(t, vector.AppendBytes(params, []byte("7"), false, proc.Mp()))
	require.NoError(t, vector.AppendBytes(params, []byte("INF"), false, proc.Mp()))

	typedQuery := func(t *testing.T, target types.T) *plan.Query {
		t.Helper()
		arg := &plan.Expr{
			Typ:  plan.Type{Id: int32(types.T_text)},
			Expr: &plan.Expr_P{P: &plan.ParamRef{Pos: 1}},
		}
		expr, err := sqlplan.ForceCastExpr(ctx, arg, plan.Type{Id: int32(target)})
		require.NoError(t, err)
		return &plan.Query{Nodes: []*plan.Node{{
			NodeType: plan.Node_VALUE_SCAN,
			RowsetData: &plan.RowsetData{Cols: []*plan.ColData{{
				Data: []*plan.RowsetExpr{{Expr: expr}},
			}}},
		}}}
	}
	parseInsert := func(t *testing.T, sql string) *tree.Insert {
		t.Helper()
		stmt, err := mysql.ParseOne(ctx, sql, 1)
		require.NoError(t, err)
		t.Cleanup(stmt.Free)
		return stmt.(*tree.Insert)
	}

	for _, target := range []types.T{types.T_float32, types.T_float64} {
		t.Run(target.String(), func(t *testing.T) {
			stmt := parseInsert(t, "insert into t values (?, (?))")
			err := validateNonFiniteBinaryInsertParams(ctx, stmt, typedQuery(t, target), params)
			code, state, _ := RewriteError(err, "")
			require.Equal(t, moerr.WARN_DATA_TRUNCATED, code)
			require.Equal(t, "01000", state)
		})
	}
	t.Run("varchar destination", func(t *testing.T) {
		stmt := parseInsert(t, "insert into t values (?, ?)")
		require.NoError(t, validateNonFiniteBinaryInsertParams(ctx, stmt, typedQuery(t, types.T_varchar), params))
	})
	t.Run("explicit cast in insert", func(t *testing.T) {
		stmt := parseInsert(t, "insert into t values (?, cast(? as double))")
		require.NoError(t, validateNonFiniteBinaryInsertParams(ctx, stmt, typedQuery(t, types.T_float64), params))
	})
}
