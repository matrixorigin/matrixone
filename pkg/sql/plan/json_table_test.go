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
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/jsontable"
)

func findPlanNodes(p *Plan, nodeType plan.Node_NodeType) []*plan.Node {
	var out []*plan.Node
	for _, node := range p.GetQuery().GetNodes() {
		if node.NodeType == nodeType {
			out = append(out, node)
		}
	}
	return out
}

func TestBuildJSONTableColumns(t *testing.T) {
	mock := NewMockOptimizer(false)
	p, err := runOneStmt(mock, t, `select * from json_table('[{"a":1,"b":[2]}]', '$[*]' columns(`+
		`o for ordinality, a int path '$.a' default '0' on empty, Flag bool exists path '$.a', `+
		`nested path '$.b[*]' columns(b decimal(5,2) path '$', j json path '$'))) as jt`)
	require.NoError(t, err)
	scans := findPlanNodes(p, plan.Node_FUNCTION_SCAN)
	require.Len(t, scans, 1)
	scan := scans[0]
	require.Equal(t, JSONTableFunctionName, scan.TableDef.TblFunc.Name)
	require.True(t, scan.TableDef.TblFunc.IsSingle)

	// Output columns are the non-nested entries in source order.
	names := make([]string, 0, len(scan.TableDef.Cols))
	typs := make([]types.T, 0, len(scan.TableDef.Cols))
	for _, col := range scan.TableDef.Cols {
		names = append(names, col.Name)
		typs = append(typs, types.T(col.Typ.Id))
	}
	require.Equal(t, []string{"o", "a", "Flag", "b", "j"}, names)
	// FOR ORDINALITY is BIGINT and BOOL is TINYINT, as in MySQL.
	require.Equal(t, []types.T{types.T_int64, types.T_int32, types.T_int8, types.T_decimal64, types.T_json}, typs)

	var spec jsontable.Spec
	require.NoError(t, json.Unmarshal(scan.TableDef.TblFunc.Param, &spec))
	require.Equal(t, "$[*]", spec.RootPath)
	require.Len(t, spec.Columns, 4)
	require.Equal(t, jsontable.KindNested, spec.Columns[3].Kind)
	require.Len(t, spec.Columns[3].Children, 2)
	require.Equal(t, jsontable.Response{Action: jsontable.ActionDefault, Default: "0"}, spec.Columns[1].OnEmpty)
	require.Equal(t, jsontable.ActionNull, spec.Columns[1].OnError.Action)
}

func TestBuildJSONTableLateralJoin(t *testing.T) {
	mock := NewMockOptimizer(false)
	for sql, applyType := range map[string]plan.Node_ApplyType{
		`select n.n_nationkey, jt.v from nation n, json_table(n.n_comment, '$[*]' columns(v int path '$')) jt`:                       plan.Node_CROSSAPPLY,
		`select jt.v from nation n join json_table(n.n_comment, '$[*]' columns(v int path '$')) jt on jt.v = n.n_nationkey`:          plan.Node_CROSSAPPLY,
		`select jt.v from nation n cross join json_table(n.n_comment, '$[*]' columns(v int path '$')) jt where jt.v > 1`:             plan.Node_CROSSAPPLY,
		`select n.n_nationkey, jt.v from nation n left join json_table(n.n_comment, '$[*]' columns(v int path '$')) jt on true`:      plan.Node_OUTERAPPLY,
		`select n.n_nationkey, jt.v from nation n left join json_table(n.n_comment, '$[*]' columns(v int path '$')) as jt on (1)`:    plan.Node_OUTERAPPLY,
		`select count(*) from nation n, json_table(n.n_comment, '$[*]' columns(nested path '$.x[*]' columns(v int path '$'))) as jt`: plan.Node_CROSSAPPLY,
	} {
		p, err := runOneStmt(mock, t, sql)
		require.NoError(t, err, sql)
		applies := findPlanNodes(p, plan.Node_APPLY)
		require.Len(t, applies, 1, sql)
		require.Equal(t, applyType, applies[0].ApplyType, sql)
		// The function reads the left rows from APPLY, not from its own copy.
		for _, scan := range findPlanNodes(p, plan.Node_FUNCTION_SCAN) {
			require.Empty(t, scan.Children, sql)
		}
	}

	// A JSON_TABLE that does not read the left table is an ordinary join input.
	for _, sql := range []string{
		`select * from nation n join json_table('[1]', '$[*]' columns(v int path '$')) jt on jt.v = n.n_nationkey`,
		`select * from nation n left join json_table('[1]', '$[*]' columns(v int path '$')) jt on jt.v = n.n_nationkey`,
	} {
		p, err := runOneStmt(mock, t, sql)
		require.NoError(t, err, sql)
		require.Empty(t, findPlanNodes(p, plan.Node_APPLY), sql)
	}
}

func TestBuildJSONTableBitColumns(t *testing.T) {
	p, err := runOneStmt(NewMockOptimizer(false), t, `select * from json_table('[{}]', '$[*]' columns(
        b bit exists path '$.v', v bit(2) path '$.v' default '3' on empty, w bit(64) path '$.w')) jt`)
	require.NoError(t, err)
	scans := findPlanNodes(p, plan.Node_FUNCTION_SCAN)
	require.Len(t, scans, 1)
	cols := scans[0].TableDef.Cols
	require.Len(t, cols, 3)
	for i, width := range []int32{1, 2, 64} {
		require.Equal(t, types.T_bit, types.T(cols[i].Typ.Id))
		require.Equal(t, width, cols[i].Typ.Width)
	}
}

func TestBuildJSONTableErrors(t *testing.T) {
	mock := NewMockOptimizer(false)
	tests := []struct {
		sql  string
		code uint16
	}{
		{`select * from json_table('[1]', '$[*]' columns(a int path '$'))`, moerr.ER_TF_MUST_HAVE_ALIAS},
		{`select * from json_table('[1]', '$[*]' columns(b bit(0) path '$')) jt`, moerr.ER_INVALID_FIELD_SIZE},
		{`select * from json_table('[1]', '$[*]' columns(b bit(65) path '$')) jt`, moerr.ER_TOO_BIG_DISPLAYWIDTH},
		{`select * from json_table('[1]', '$[*]' columns(b bit(2) path '$' default '4' on error)) jt`, moerr.ER_JT_VALUE_OUT_OF_RANGE},
		{`select * from nation, json_table('[1]', '$[*]' columns(a int path '$'))`, moerr.ER_TF_MUST_HAVE_ALIAS},
		{`select * from json_table('[1]', '$[*' columns(a int path '$')) jt`, moerr.ER_INVALID_JSON_PATH},
		{`select * from json_table('[1]', '$[*]' columns(a int path 'bad')) jt`, moerr.ER_INVALID_JSON_PATH},
		{`select * from json_table('[1]', '$[*]' columns(a int path '$', A int path '$')) jt`, moerr.ER_DUP_FIELDNAME},
		{`select * from json_table('[1]', '$[*]' columns(a int path '$', nested path '$' columns(a int path '$'))) jt`, moerr.ER_DUP_FIELDNAME},
		{`select * from json_table('[1]', '$[*]' columns(a int path '$' default 'x' on empty)) jt`, moerr.ER_INVALID_JSON_TEXT_IN_PARAM},
		{`select * from json_table('[1]', '$[*]' columns(a int path '$' default '"x"' on empty)) jt`, moerr.ER_INVALID_JSON_VALUE_FOR_CAST},
		{`select * from json_table('[1]', '$[*]' columns(a tinyint path '$' default '1000' on error)) jt`, moerr.ER_JT_VALUE_OUT_OF_RANGE},
		{`select * from json_table('[1]', '$[*]' columns(a int path '$' default '[1]' on empty)) jt`, moerr.ER_INVALID_DEFAULT},
		{`select * from json_table('[1]', '$[*]' columns(j json exists path '$')) jt`, moerr.ER_INVALID_JSON_TEXT},
		{`select * from nation n right join json_table(n.n_comment, '$[*]' columns(v int path '$')) jt on true`, moerr.ER_TF_FORBIDDEN_JOIN_TYPE},
	}
	for _, test := range tests {
		_, err := runOneStmt(mock, t, test.sql)
		require.Error(t, err, test.sql)
		var moErr *moerr.Error
		require.ErrorAs(t, err, &moErr, test.sql)
		require.Equal(t, test.code, moErr.MySQLCode(), test.sql)
	}

	// Gaps that report not supported instead of a wrong result.
	for _, sql := range []string{
		`select * from json_table('[1]', '$[*]' columns(a varchar(5) character set latin1 path '$')) jt`,
		`select * from nation n left join json_table(n.n_comment, '$[*]' columns(v int path '$')) jt on jt.v > 1`,
	} {
		_, err := runOneStmt(mock, t, sql)
		require.Error(t, err, sql)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported), "%s: %v", sql, err)
	}
}
