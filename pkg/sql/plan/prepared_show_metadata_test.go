// Copyright 2021 - 2026 Matrix Origin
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

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
)

// TestPreparedResultMetadataShowCollation pins the metadata a binary-protocol
// client reads from COM_STMT_PREPARE for a literal SHOW COLLATION. The red
// constraint it closes: the queryless SHOW_COLLATION carrier advertised zero
// result columns while execution emits seven, so prepare-time clients could
// not discover the schema. The fixed contract mirrors doShowCollation's
// frontend schema: the same seven names, in order, with the integer types the
// executor emits (Id as MYSQL_TYPE_LONGLONG, Sortlen as MYSQL_TYPE_LONG) and
// the remaining text columns varchar.
func TestPreparedResultMetadataShowCollation(t *testing.T) {
	carrier := &Plan{Plan: &planpb.Plan_Ddl{Ddl: &planpb.DataDefinition{
		DdlType: planpb.DataDefinition_SHOW_COLLATION,
	}}}
	cols := GetResultColumnsFromPlan(carrier)
	require.Len(t, cols, 7)

	want := []struct {
		name string
		oid  types.T
	}{
		{"Collation", types.T_varchar},
		{"Charset", types.T_varchar},
		{"Id", types.T_int64},
		{"Default", types.T_varchar},
		{"Compiled", types.T_varchar},
		{"Sortlen", types.T_int32},
		{"Pad_attribute", types.T_varchar},
	}
	for i, w := range want {
		require.Equal(t, w.name, cols[i].Name, "column %d name", i)
		require.Equal(t, int32(w.oid), cols[i].Typ.Id, "column %d type", i)
	}
}

// TestFillValuesOfParamsInExprSelectIntoTypedBytes closes the typed []byte
// materialization defect demonstrated for SELECT '!' INTO @e: the user
// variable retains the source column's bytes, and the typed branch formatted
// the slice with %v, so a one-byte escape became "[33]" and the prepared
// predicate tripped the escape contract while the identical SET value
// succeeded. The fixed contract keeps the carried bytes verbatim, exactly as
// the plain-spelling branch already does.
func TestFillValuesOfParamsInExprSelectIntoTypedBytes(t *testing.T) {
	selectInto := ParamValue{Value: []byte("!"), HasSourceType: true,
		SourceType: types.T_varchar.ToType()}
	setControl := ParamValue{Value: "!", HasSourceType: true,
		SourceType: types.T_text.ToType()}
	const sql = "show variables where Variable_name like 'max!_allowed!_packet' escape ?"

	// The escape folded from SELECT-INTO-carried bytes is the carried byte
	// itself, not "[33]".
	bound, filled := bindShowPredicate(t, sql, []any{selectInto})
	require.NotSame(t, bound, filled)
	require.Equal(t, "!", escapeOf(t, filled).GetSval())

	// The identical SET-assigned value keeps the same result: SET and SELECT
	// INTO boundaries agree after materialization.
	_, viaSet := bindShowPredicate(t, sql, []any{setControl})
	require.Equal(t, "!", escapeOf(t, viaSet).GetSval())

	// A distinct valid rebind of the SELECT-INTO shape folds its own byte.
	_, rebound := bindShowPredicate(t, sql, []any{ParamValue{Value: []byte("/"),
		HasSourceType: true, SourceType: types.T_varchar.ToType()}})
	require.Equal(t, "/", escapeOf(t, rebound).GetSval())

	// Typed numeric bytes parse from their carried digits instead of a
	// formatted slice: the marker inside the escape expression stays a typed
	// integer literal of the slot's source type.
	_, numeric := bindShowPredicate(t,
		"show variables where Variable_name like 'max!_allowed!_packet' escape substring('!/', abs(?), 1)",
		[]any{ParamValue{Value: []byte("-1"), HasSourceType: true, SourceType: types.T_int64.ToType()}})
	require.Equal(t, int64(-1), escapeLeaf(likeArgs(t, numeric)[2].GetF().Args[1]).GetI64Val())

	// A SELECT-INTO-loaded typed NULL keeps the typed null literal; bytes
	// materialization never invents a value for a NULL slot.
	_, nullLoaded := bindShowPredicate(t, sql, []any{ParamValue{Value: nil,
		HasSourceType: true, SourceType: types.T_varchar.ToType()}})
	require.True(t, escapeOf(t, nullLoaded).GetIsnull())

	// Binary-domain boundary: an untyped binary string keeps the existing
	// plain-branch byte-preserving spelling (this slot owns no source type).
	_, viaBinary := bindShowPredicate(t, sql, []any{ParamValue{Value: []byte("!"),
		IsBinaryString: true}})
	require.Equal(t, "!", escapeOf(t, viaBinary).GetSval())
}
